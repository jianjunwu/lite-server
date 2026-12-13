use super::inference::{build_request_meta, resolve_version};
use super::*;
use crate::error::AppError;
use crate::http::state::AppState;
use crate::proto::liteserver as pb;
use crate::request_context::RequestContext;
use axum::http::HeaderMap;
use axum::response::Response;
use matching::{match_route, parse_route_tail, RouteMatch};
use response::{
    build_route_http_response, build_route_stream_http_response, first_route_reply, RouteReply,
    ROUTE_FIRST_FRAME_TIMEOUT,
};
use std::collections::HashMap;
use std::time::Instant;
use uuid::Uuid;

mod matching;
mod response;
#[cfg(test)]
mod tests;

/// Assemble the RouteCall wire request. The route body rides `RouteCall.data`
/// alone; the legacy `RequestMeta.payload` is stripped so the wire carries it
/// once (no worker reads the meta payload — see
/// `engine::worker::protocol::strip_meta_payload`).
fn build_route_call_request(
    uid: String,
    mut meta: pb::RequestMeta,
    body: bytes::Bytes,
) -> pb::Request {
    engine::worker::protocol::strip_meta_payload(&mut meta);
    pb::Request {
        uid,
        meta: Some(meta),
        payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
            data: body,
        })),
    }
}

/// Resolved model version and matched route, produced before the request body
/// is read.
#[derive(Debug)]
pub struct ResolvedCustomRoute {
    pub resolved_version: String,
    /// The declared route pattern (sent to the worker as `meta.route`).
    pub route_pattern: String,
    pub path_params: HashMap<String, String>,
}

/// Resolve the model version and match the tail against its declared
/// `@route`s — everything that must happen BEFORE the request body is read, so
/// an unmatched or oversized request gets 404/405/413 without paying for (or
/// failing on) the body read.
///
/// Per-model `policies.auth` / `policies.rate_limit` are enforced here — BEFORE
/// route matching — mirroring the inference path (auth first, then rate limit;
/// unknown-model gating applies to version resolution failures). Custom routes
/// must not be a way around a model's declared policies.
///
/// # Errors
/// Returns `AppError::Validation` for an invalid model name/version,
/// `AppError::ModelNotFound`/`ModelNotReady` when the version cannot serve,
/// `AppError::Unauthorized` when the model's auth policy rejects the
/// request, `AppError::RateLimited` when its rate limit is exceeded,
/// `AppError::RouteNotFound`/`MethodNotAllowed` when no declared route
/// matches the tail, or `AppError::CapabilityNotSupported` when the model
/// lacks the custom-routes capability.
pub async fn resolve_custom_route(
    state: &std::sync::Arc<AppState>,
    model_name: &str,
    tail: &str,
    method: &axum::http::Method,
    headers: &HeaderMap,
    client_ip: &str,
) -> Result<ResolvedCustomRoute, AppError> {
    crate::validation::model_id(model_name)?;
    let (version, route_tail) = parse_route_tail(tail);
    if let Some(ref v) = version {
        crate::validation::version_id(v)?;
    }
    let (resolved_version, _) = resolve_version(state, model_name, version, headers)
        .await
        .map_err(|e| auth_gate_for_unknown_model(state, headers, e))?;

    let mv = state
        .registry
        .get(model_name, Some(&resolved_version))
        .ok_or_else(|| {
            auth_gate_for_unknown_model(
                state,
                headers,
                AppError::ModelNotFound(format!("{} version {}", model_name, resolved_version)),
            )
        })?;
    enforce_auth(mv.policies.auth.as_ref(), headers)?;
    enforce_rate_limit(
        state,
        mv.policies.rate_limit.as_ref(),
        model_name,
        client_ip,
    )
    .await?;

    if !state.registry.is_ready(model_name, Some(&resolved_version)) {
        return Err(AppError::ModelNotReady(format!(
            "{} version {} is not ready",
            model_name, resolved_version
        )));
    }
    if let Some(capabilities) = mv.capabilities {
        use crate::application::capability_gate::{ensure_capability, RequestCapability};
        // No custom-route capability means no tail can ever match. Report the
        // route as absent (404) instead of a capability error (501): an
        // unmatched path is not a request for a capability the model lacks.
        if !capabilities.custom_routes {
            return Err(AppError::RouteNotFound);
        }
        ensure_capability(
            model_name,
            &resolved_version,
            &capabilities,
            RequestCapability::NativeProtocol,
        )?;
        ensure_capability(
            model_name,
            &resolved_version,
            &capabilities,
            RequestCapability::CustomRoutes,
        )?;
    }

    // Match against this version's declared routes.
    let routes = state
        .worker_manager
        .get_routes(model_name, &resolved_version)
        .await;
    match match_route(&routes, &route_tail, method.as_str()) {
        RouteMatch::Hit {
            pattern,
            path_params,
        } => Ok(ResolvedCustomRoute {
            resolved_version,
            route_pattern: pattern,
            path_params,
        }),
        RouteMatch::MethodNotAllowed => Err(AppError::MethodNotAllowed),
        RouteMatch::NotFound => Err(AppError::RouteNotFound),
    }
}

/// Dispatch a custom-route request for `/v2/models/<model>/<tail>` to a worker.
/// Called by the fallback handler (`http::route_fallback`) after
/// [`resolve_custom_route`] matched the path (pre-body) and the body was
/// read. Dispatches over ZMQ (bypassing the batch InferenceQueue — route
/// calls are not aggregatable). System leaves (`infer`/`events`/`stream`/...)
/// are exact-registered and matched by axum, so they never reach the fallback.
///
/// # Errors
/// Returns `AppError::ModelNotFound` when no worker is available for the
/// resolved version, or the worker round-trip error (transport failure,
/// worker-side error status) from the dispatch.
// The arguments are one HTTP request's shape (method/query/headers/body/
// context) at a single call site; grouping them would only rename the fields.
#[allow(clippy::too_many_arguments)]
pub async fn dispatch_custom_route(
    state: &AppState,
    model_name: &str,
    resolved: ResolvedCustomRoute,
    method: &axum::http::Method,
    query: HashMap<String, String>,
    headers: &HeaderMap,
    body: bytes::Bytes,
    cx: &RequestContext,
    admission_slot: crate::admission::AdmissionSlot,
) -> Result<Response, AppError> {
    let method_str = method.as_str();
    let ResolvedCustomRoute {
        resolved_version,
        route_pattern,
        path_params,
    } = resolved;

    // Select a worker (mirror open_worker_stream: skip ejected, else random).
    let mv = state
        .registry
        .get(model_name, Some(&resolved_version))
        .ok_or_else(|| {
            AppError::ModelNotFound(format!("{} version {}", model_name, resolved_version))
        })?;
    let num_workers = mv.workers.len();
    if num_workers == 0 {
        return Err(AppError::WorkerCrashed(format!(
            "{} has no workers",
            model_name
        )));
    }
    let clients = state
        .worker_manager
        .get_zmq_clients(model_name, &resolved_version)
        .await
        .ok_or_else(|| {
            AppError::WorkerCrashed(format!(
                "{} {} has no ZMQ clients",
                model_name, resolved_version
            ))
        })?;
    let outlier = state
        .worker_manager
        .outlier_state(model_name, &resolved_version)
        .await;
    let worker_id = match &outlier {
        Some(o) => crate::worker::pick_worker_skip_ejected(num_workers, o),
        None => crate::worker::pick_worker_random(num_workers),
    };
    if worker_id >= clients.len() {
        return Err(AppError::WorkerCrashed("invalid worker index".to_string()));
    }
    let client = clients[worker_id].clone();

    // Fire InferenceRequest callback — model-level callbacks cover custom
    // routes too, same as the inference paths (do_infer & co.).
    let start = Instant::now();
    let req_ctx = crate::callback::InferenceContext {
        model_name: model_name.to_string(),
        version: resolved_version.clone(),
        route: route_pattern.clone(),
        protocol: crate::callback::Protocol::Http,
        request_id: cx.request_id.to_string(),
        client_ip: cx.client_ip.clone(),
        elapsed_us: None,
    };
    crate::callback::fire_inference_request(&state.callback_runner, &req_ctx);

    // Build the request: route_call reuses the SingleRequest body type; the
    // route tag discriminates dispatch in the worker. method/query/path_params
    // ride on RequestMeta (route_pattern == meta.route). The meta carries no
    // body — the payload rides RouteCall.data alone.
    let deadline = crate::deadline::resolve_from_http(headers, state.config.server.timeout);
    // Only a client-specified deadline rides the stream meta.
    let mut meta = build_request_meta(
        headers,
        bytes::Bytes::new(),
        &route_pattern,
        cx,
        deadline.stream_meta_unix_ns(),
    );
    meta.method = method_str.to_string();
    meta.query = query;
    meta.path_params = path_params;
    // The overall deadline applies only when the client specified one; the
    // chunk-idle reclaim is always on for the route response body.
    let stream_deadline = if deadline.client_specified {
        crate::deadline::to_instant(deadline.unix_ns)
    } else {
        None
    };
    let stream_idle = crate::deadline::idle_budget(state.config.server.decoupled_idle_timeout_secs);
    // Time-to-first-chunk budget (None = disabled), armed at the stream open.
    let stream_first_chunk_timeout =
        crate::deadline::idle_budget(state.config.server.stream_first_chunk_timeout_secs);
    let first_chunk_deadline = stream_first_chunk_timeout.map(|d| std::time::Instant::now() + d);

    let uid = format!(
        "route_{}_{}-{}",
        model_name,
        resolved_version,
        Uuid::new_v4()
    );
    let stream_id = uid.clone();
    let request = build_route_call_request(uid, meta, body);

    let (resp_rx, mut chunk_rx) = client.send_route_or_stream(request).await?;

    let first = match tokio::time::timeout(
        ROUTE_FIRST_FRAME_TIMEOUT,
        first_route_reply(resp_rx, &mut chunk_rx),
    )
    .await
    {
        Ok(f) => f,
        Err(_) => {
            // The worker may still be generating the first frame — cancel it
            // rather than leave the generator running.
            let _ = client
                .send_raw(crate::streaming::build_stream_cancel(stream_id))
                .await;
            return Err(AppError::InferenceTimeout(
                "route response timeout".to_string(),
            ));
        }
    };

    match first {
        RouteReply::Unary(Some(response)) => match response.payload {
            // Decode the SingleResponse (routes reuse the inference response shape).
            Some(pb::response::Payload::Single(single)) => {
                let r = build_route_http_response(single);
                // Unary route: the response is complete when the Single reply
                // arrives — fire InferenceResponse with the full duration.
                if r.is_ok() {
                    crate::callback::fire_inference_response(
                        &state.callback_runner,
                        &req_ctx,
                        start,
                    );
                }
                r
            }
            _ => Err(AppError::WorkerCrashed(
                "unexpected response type".to_string(),
            )),
        },
        RouteReply::Unary(None) => Err(AppError::WorkerCrashed(
            "route reply channel closed".to_string(),
        )),
        RouteReply::Stream(frame) => match frame.payload {
            Some(pb::stream_response::Payload::Start(start_frame)) => {
                // The reply shape is known only now — count the in-flight
                // stream on its slot from here; the guard rides the response
                // body like the admission guard below.
                // The worker stream is already open, so a concurrency-cap
                // rejection must cancel it before returning the 429.
                let permit = match state
                    .inference_queue
                    .try_acquire_stream_permit(model_name, &resolved_version)
                {
                    Ok(p) => p,
                    Err(e) => {
                        let _ = client
                            .send_raw(crate::streaming::build_stream_cancel(stream_id.clone()))
                            .await;
                        return Err(e);
                    }
                };
                let inflight_guard = outlier.map(|o| {
                    crate::streaming::StreamInflightGuard::new(o, worker_id).with_permit(permit)
                });
                // Count the stream toward the slot's max_requests budget.
                state.inference_queue.record_stream_served(
                    model_name,
                    &resolved_version,
                    worker_id,
                );
                // Stream route: InferenceResponse fires on the terminal frame
                // inside the body (aligned with SSE/WS), not here at Start.
                build_route_stream_http_response(
                    start_frame,
                    chunk_rx,
                    stream_deadline,
                    stream_idle,
                    first_chunk_deadline,
                    state.callback_runner.clone(),
                    req_ctx.clone(),
                    start,
                    // The admission guard rides the response body — the slot is
                    // released when the stream ends.
                    admission_slot.take(),
                    client.clone(),
                    stream_id,
                    inflight_guard,
                )
            }
            _ => Err(AppError::WorkerCrashed(
                "route stream missing start frame".to_string(),
            )),
        },
    }
}
