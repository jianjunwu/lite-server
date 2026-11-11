use super::inference::{build_request_meta, resolve_version};
use super::*;
use crate::error::AppError;
use crate::http::state::AppState;
use crate::proto::liteserver as pb;
use crate::request_context::RequestContext;
use crate::worker::protocol::RouteDecl;
use axum::http::HeaderMap;
use axum::response::Response;
use serde_json::json;
use std::collections::HashMap;
use std::convert::Infallible;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

// ===== Custom Routes (phase 2) =====

/// Result of matching an incoming tail against a version's declared routes.
#[derive(Debug)]
enum RouteMatch {
    /// Pattern + HTTP method both matched; carries the declared pattern
    /// (sent back as `meta.route`) and extracted path params.
    Hit {
        pattern: String,
        path_params: HashMap<String, String>,
    },
    /// A pattern matched but its methods do not include the request method.
    MethodNotAllowed,
    /// No pattern matched the tail.
    NotFound,
}

/// If `seg` is a path-param placeholder (`{name}` or `:name`), return `name`.
fn param_name(seg: &str) -> Option<&str> {
    seg.strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .or_else(|| seg.strip_prefix(':'))
        .filter(|name| !name.is_empty())
}

/// Match `tail` against `routes` (segment-wise, supporting `{p}`/`:p` params)
/// considering the HTTP `method`. First pattern+method hit wins; if a pattern
/// matches but the method does not, returns `MethodNotAllowed` (so the caller
/// can answer 405 rather than 404).
fn match_route(routes: &[RouteDecl], tail: &str, method: &str) -> RouteMatch {
    let req: Vec<&str> = tail.split('/').filter(|s| !s.is_empty()).collect();
    let mut pattern_matched = false;
    for r in routes {
        let pat: Vec<&str> = r.route.split('/').filter(|s| !s.is_empty()).collect();
        if pat.len() != req.len() {
            continue;
        }
        let mut params: HashMap<String, String> = HashMap::new();
        let mut matched = true;
        for (p, q) in pat.iter().zip(req.iter()) {
            if let Some(name) = param_name(p) {
                params.insert(name.to_string(), (*q).to_string());
            } else if p != q {
                matched = false;
                break;
            }
        }
        if matched {
            pattern_matched = true;
            if r.methods.iter().any(|m| m.eq_ignore_ascii_case(method)) {
                return RouteMatch::Hit {
                    pattern: r.route.clone(),
                    path_params: params,
                };
            }
        }
    }
    if pattern_matched {
        RouteMatch::MethodNotAllowed
    } else {
        RouteMatch::NotFound
    }
}

/// Split the catch-all `tail` into an optional explicit version and the
/// remaining route tail: `versions/<v>/<rest...>` → `(Some(v), rest)`;
/// everything else → `(None, tail)`. Leading slashes are normalized away.
fn parse_route_tail(tail: &str) -> (Option<String>, String) {
    let trimmed = tail.trim_start_matches('/');
    if let Some(rest) = trimmed.strip_prefix("versions/") {
        let (v, r) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i + 1..]),
            None => (rest, ""),
        };
        return (Some(v.to_string()), r.trim_start_matches('/').to_string());
    }
    (None, trimmed.to_string())
}

/// Phase-1 result of custom-route dispatch: version resolved and tail
/// matched against the version's declared `@route`s.
#[derive(Debug)]
pub struct ResolvedCustomRoute {
    pub resolved_version: String,
    /// The declared route pattern (sent to the worker as `meta.route`).
    pub route_pattern: String,
    pub path_params: HashMap<String, String>,
}

/// Phase 1 of custom-route dispatch (F-06): validate model/tail, resolve the
/// version, and match the tail against the declared `@route`s — everything
/// that must happen BEFORE the request body is read, so an unmatched or
/// oversized request gets 404/405/413 without paying for (or failing on)
/// the body read.
/// G1 (leak-gap-audit-0820): per-model `policies.auth` / `policies.rate_limit`
/// are enforced here — BEFORE route matching — mirroring the inference path
/// (auth first, then rate limit; F-03 unknown-model gating applies to version
/// resolution failures). Previously custom routes bypassed both, so a model
/// declaring auth served its @routes unauthenticated.
pub async fn resolve_custom_route(
    state: &std::sync::Arc<AppState>,
    model_name: &str,
    tail: &str,
    method: &axum::http::Method,
    headers: &HeaderMap,
    client_ip: &str,
) -> Result<ResolvedCustomRoute, AppError> {
    crate::validation::validate_identifier(model_name)?;
    let (version, route_tail) = parse_route_tail(tail);
    if let Some(ref v) = version {
        crate::validation::validate_version(v)?;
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
// allow: 单调用点的 HTTP 请求分解(method/query/headers/body/cx),参数即
// 请求形状本身,无收编语义。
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
        .get_outlier_state(model_name, &resolved_version)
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
        request_id: cx.request_id.clone(),
        client_ip: cx.client_ip.clone(),
        elapsed_us: None,
    };
    crate::callback::fire_inference_request(&state.callback_runner, &req_ctx);

    // Build the request: route_call reuses the SingleRequest body type; the
    // route tag discriminates dispatch in the worker. method/query/path_params
    // ride on RequestMeta (route_pattern == meta.route).
    let deadline = crate::deadline::resolve_from_http(headers, state.config.server.timeout);
    // B1 (cluster A): only a client-specified deadline rides the stream meta.
    let mut meta = build_request_meta(
        headers,
        bytes::Bytes::from_static(b"null"),
        &route_pattern,
        cx,
        deadline.stream_meta_unix_ns(),
    );
    meta.method = method_str.to_string();
    meta.query = query;
    meta.path_params = path_params;
    // P-DEADLINE (方案 C): overall deadline client-specified only; chunk-idle
    // reclaim always on (decoupled parity) for the route response body.
    let stream_deadline = if deadline.client_specified {
        crate::deadline::to_instant(deadline.unix_ns)
    } else {
        None
    };
    let stream_idle = crate::deadline::idle_budget(state.config.server.decoupled_idle_timeout_secs);

    let uid = format!(
        "route_{}_{}-{}",
        model_name,
        resolved_version,
        Uuid::new_v4()
    );
    let stream_id = uid.clone();
    let request = pb::Request {
        uid,
        meta: Some(meta),
        payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
            data: body,
        })),
    };

    let (resp_rx, mut chunk_rx) = client.send_route_or_stream(request).await?;

    let first = match tokio::time::timeout(
        ROUTE_FIRST_FRAME_TIMEOUT,
        first_route_reply(resp_rx, &mut chunk_rx),
    )
    .await
    {
        Ok(f) => f,
        Err(_) => {
            // B1: the worker may still be generating the first frame —
            // cancel it rather than leave the generator running.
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
                // G1/G3: the reply shape is known only now — count the
                // in-flight stream on its slot from here; the guard rides
                // the response body like the admission guard below.
                // G4: stream concurrency cap. The worker stream is already
                // open (the reply shape is known only at the first frame), so
                // a rejection must cancel it before returning the 429.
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
                // G3: count the stream toward the slot's max_requests budget.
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
                    state.callback_runner.clone(),
                    req_ctx.clone(),
                    start,
                    // RN-13 (D9-A): the admission guard rides the response
                    // body — the slot is released when the stream ends.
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

/// Bound on waiting for a route call's first reply frame (unary or stream
/// start). Mirrors the transport's unary response timeout.
const ROUTE_FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(60);

/// The handler picks the reply shape: a plain/Response result answers with
/// one SingleResponse; a StreamingResponse result answers with a
/// start→chunks→done frame sequence. Await the first arrival, bounded by
/// the caller like a unary send so a dead worker can't hang the request.
enum RouteReply {
    Unary(Option<pb::Response>),
    Stream(pb::StreamResponse),
}

/// Race the first arrival of the unary reply vs. the first stream frame.
///
/// `biased` polls the chunk channel FIRST: when the whole frame sequence
/// (start→…→done) lands before this task is scheduled, the actor has
/// already dropped the unary sender (freed on stream done), making both
/// arms ready — an unbiased select! would flip a coin and return
/// Unary(None) → spurious WorkerCrashed 500. With biased, buffered frames
/// always win; the unary arm only fires when no frame ever arrived (the
/// unary reply path, where delivering it frees the unused stream route and
/// closes the chunk channel with nothing sent).
async fn first_route_reply(
    resp_rx: tokio::sync::oneshot::Receiver<pb::Response>,
    chunk_rx: &mut mpsc::Receiver<pb::StreamResponse>,
) -> RouteReply {
    let mut resp_rx = resp_rx;
    tokio::select! {
        biased;
        frame = chunk_rx.recv() => match frame {
            Some(f) => RouteReply::Stream(f),
            None => RouteReply::Unary((&mut resp_rx).await.ok()),
        },
        unary = &mut resp_rx => RouteReply::Unary(unary.ok()),
    }
}

/// Build the HTTP response for a streaming route reply. The `start` frame
/// carries the handler-chosen status/headers/media_type; subsequent `chunk`
/// frames form the body. For `text/event-stream` each chunk is framed as one
/// SSE event; other media types pass chunk bytes through verbatim. A
/// mid-stream `error` frame ends the body (as a final SSE event in SSE
/// mode), since the status line is already on the wire.
#[allow(clippy::too_many_arguments)] // RN-13: admission guard rides the body; same precedent as dispatch_custom_route
fn build_route_stream_http_response(
    start: pb::StreamStart,
    chunk_rx: mpsc::Receiver<pb::StreamResponse>,
    deadline: Option<std::time::Instant>,
    idle: Option<std::time::Duration>,
    callback_runner: std::sync::Arc<crate::callback::CallbackRunner>,
    req_ctx: crate::callback::InferenceContext,
    open_time: std::time::Instant,
    admission_guard: Option<crate::admission::AdmissionGuard>,
    // B1 (leak-gap-audit-0821): worker client + route uid for the cancel-on-
    // drop guard — the route path is the ONLY streaming adapter that never
    // cancelled the worker-side generator (SSE/WS/gRPC/bidi all do).
    cancel_client: std::sync::Arc<crate::transport::zmq::WorkerZmqClient>,
    stream_id: String,
    inflight_guard: Option<crate::streaming::StreamInflightGuard>,
) -> Result<Response, AppError> {
    let is_sse = start.media_type.starts_with("text/event-stream");
    let content_type = if start.media_type.is_empty() {
        "text/event-stream"
    } else {
        start.media_type.as_str()
    };
    // Thread the callback context through the unfold state so the terminal
    // frame fires InferenceResponse exactly once with the FULL open→terminal
    // elapsed — aligned with SSE/WS. Firing on the Start frame (the old
    // behavior) reported only cold-start latency and fired before the body
    // had streamed.
    // B1: cancel the worker-side generator on every non-terminal exit
    // (client disconnect, deadline/idle reclaim, unexpected frame) — the
    // guard drops armed unless a terminal frame or channel close disarms it.
    let guard = crate::streaming::StreamCancelGuard::armed(cancel_client, stream_id);

    // The guards and the TIME LIMITS live in this forward task — the task that
    // consumes the stream's chunks — never in the response body.
    //
    // That placement IS the fix for a resource pin. hyper only polls a response
    // body while it can write to the client, so timers living inside the body
    // future are unreachable once the client stops reading: a stalled reader
    // pinned the admission slot, the per-slot in-flight count and the
    // worker-side generator for as long as the connection was held, and neither
    // the idle budget nor the client's own deadline could fire. Every other
    // streaming adapter (SSE, WS, gRPC server-stream/bidi/decoupled) already
    // splits it exactly this way — a detached task reads from the worker and
    // bounds its SEND with `send_bounded(deadline, idle)`, while the body is a
    // plain channel stream. Backpressure from a stalled reader now lands on
    // `send_bounded` here, where the same bound applies, instead of freezing
    // the timers. (`StreamInflightGuard`'s doc states the invariant.)
    //
    // The channel is bounded so the task cannot buffer without limit; a full
    // channel parks the task in `send_bounded` until that bound fires.
    let (out_tx, out_rx) = mpsc::channel::<Result<bytes::Bytes, Infallible>>(64);
    tokio::spawn(async move {
        // Held for this task's lifetime and dropped on every exit shape — a
        // panic unwinds out of here and drops them too, and the armed
        // cancel guard drops with them, so the worker-side generator is
        // cancelled either way.
        let _admission_guard = admission_guard;
        let _inflight_guard = inflight_guard;
        let mut guard = guard;
        let mut rx = chunk_rx;
        loop {
            // P-DEADLINE (§4.0.4): overall deadline / chunk-idle bound this recv.
            // A reclaim is NOT a channel close: the worker may still be
            // generating, so it keeps the guard armed (cancel on drop).
            //
            // `closed()` races the receive so a client that goes away is noticed
            // IMMEDIATELY — the body dropping closes the channel — rather than
            // whenever the worker next speaks. Without it a silent worker would
            // park this task in `recv_chunk` and the cancel-on-disconnect
            // contract (B1) would only be honoured on a later frame or when the
            // recv bound fired, which is never when both bounds are disabled.
            let (frame, reclaimed) = tokio::select! {
                biased;
                _ = out_tx.closed() => {
                    break;
                }
                received = crate::streaming::recv_chunk(&mut rx, deadline, idle) => {
                    match received {
                        Ok(Some(f)) => (Some(f), false),
                        Ok(None) => (None, false), // worker closed the stream
                        Err(elapsed) => {
                            tracing::warn!(?elapsed, "route stream closed: deadline/idle elapsed");
                            (None, true)
                        }
                    }
                }
            };

            // Bytes to deliver (if any) and whether the stream ends after them.
            let (out, terminal) = match frame.map(|f| f.payload) {
                Some(Some(pb::stream_response::Payload::Chunk(c))) => {
                    let data = if is_sse {
                        sse_frame(&c.data)
                    } else {
                        c.data.to_vec()
                    };
                    (Some(bytes::Bytes::from(data)), false)
                }
                Some(Some(pb::stream_response::Payload::Error(e))) => {
                    warn!("route stream error: {}", e.message);
                    // Terminal frame → fire the response callback (full elapsed).
                    guard.disarm();
                    crate::callback::fire_inference_response(&callback_runner, &req_ctx, open_time);
                    let out = is_sse.then(|| bytes::Bytes::from(sse_frame(e.message.as_bytes())));
                    (out, true)
                }
                // Done or channel closed: the worker already ended its side —
                // disarm, no cancel.
                Some(Some(pb::stream_response::Payload::Done(_))) | None if !reclaimed => {
                    guard.disarm();
                    crate::callback::fire_inference_response(&callback_runner, &req_ctx, open_time);
                    (None, true)
                }
                // Deadline/idle reclaim or an unexpected frame — terminal for us,
                // but the worker may still be generating: the armed guard
                // cancels on drop.
                _ => {
                    crate::callback::fire_inference_response(&callback_runner, &req_ctx, open_time);
                    (None, true)
                }
            };

            if let Some(out) = out {
                // Bound the SEND by the same min(deadline, idle) the receive
                // uses: a reader that stops draining must trip the same reclaim
                // as a worker that stops producing.
                let delivered = matches!(
                    crate::streaming::send_bounded(deadline, idle, out_tx.send(Ok(out))).await,
                    crate::streaming::SendOutcome::Sent(Ok(()))
                );
                if !delivered {
                    break;
                }
            }
            if terminal {
                break;
            }
        }
        // `out_tx` drops here, which ends the body stream.
    });

    // No timers and no guards in the body on purpose — see above. A stalled
    // reader can only block this receive, which is harmless: the forward task
    // owns the lifetime.
    let body = futures::stream::unfold(out_rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    });
    let mut builder = Response::builder().header("content-type", content_type);
    if start.status_code > 0 {
        if let Ok(sc) = axum::http::StatusCode::from_u16(start.status_code as u16) {
            builder = builder.status(sc);
        }
    }
    let builder = inject_response_headers(builder, &start.headers);
    builder
        .body(axum::body::Body::from_stream(body))
        .map_err(|e| AppError::Internal(format!("build response: {}", e)))
}

/// Frame one payload as an SSE event: every line becomes its own `data:`
/// line (embedded newlines would otherwise corrupt the event stream).
fn sse_frame(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 8);
    for line in data.split(|b| *b == b'\n') {
        out.extend_from_slice(b"data: ");
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    out.push(b'\n');
    out
}

/// Map a worker `SingleResponse` (from a route call) onto an HTTP response.
/// Unlike inference, the body is passed through verbatim (the worker already
/// serialized it; route handlers may produce non-JSON bodies). `status.code`
/// is "Ok" on normal completion; "Error" carries an HTTP status in
/// `status.message` (worker exception path).
fn build_route_http_response(single: pb::SingleResponse) -> Result<Response, AppError> {
    let code = single
        .status
        .as_ref()
        .map(|s| s.code.as_str())
        .unwrap_or("Ok");
    if code == "Ok" {
        let content_type = if single.media_type.is_empty() {
            "application/json; charset=utf-8"
        } else {
            &single.media_type
        };
        let mut builder = Response::builder().header("content-type", content_type);
        if single.status_code > 0 {
            if let Ok(sc) = axum::http::StatusCode::from_u16(single.status_code as u16) {
                builder = builder.status(sc);
            }
        }
        let builder = inject_response_headers(builder, &single.headers);
        return builder
            .body(axum::body::Body::from(single.data.to_vec()))
            .map_err(|e| AppError::Internal(format!("build response: {}", e)));
    }

    // Worker exception: status.message holds the HTTP status, data = error JSON.
    let msg = single
        .status
        .as_ref()
        .filter(|s| !s.message.is_empty())
        .map(|s| s.message.clone())
        .unwrap_or_else(|| "500".to_string());
    if let Ok(http_status) = msg.parse::<u16>() {
        let data: serde_json::Value = if single.data.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&single.data).unwrap_or(json!({}))
        };
        let o = data.get("error");
        let pick = |k: &str| {
            o.and_then(|e| e.get(k))
                .and_then(|v| v.as_str())
                .map(String::from)
        };
        Err(AppError::ModelError(Box::new(
            crate::error::ModelErrorData {
                status_code: http_status,
                error_type: pick("type").unwrap_or_else(|| "model_error".to_string()),
                detail: pick("message").unwrap_or_else(|| "model error".to_string()),
                code: pick("code"),
                param: pick("param"),
                headers: if single.headers.is_empty() {
                    None
                } else {
                    Some(single.headers.clone())
                },
            },
        )))
    } else {
        Err(AppError::WorkerCrashed(msg))
    }
}
#[cfg(test)]
mod route_match_tests {
    use super::*;

    fn stream_start_frame(sid: &str) -> pb::StreamResponse {
        pb::StreamResponse {
            stream_id: sid.to_string(),
            payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
                status_code: 200,
                media_type: "text/event-stream".to_string(),
                headers: HashMap::new(),
            })),
        }
    }

    /// Race regression: the whole start→chunks→done sequence lands before
    /// the HTTP task is scheduled. The actor freed the unary slot on stream
    /// done (sender dropped) AND frames are buffered — both select arms are
    /// ready. Buffered frames must always win; Unary(None) here becomes a
    /// spurious WorkerCrashed 500 (seen on ubuntu CI, 0.7.7 tag run).
    #[tokio::test]
    async fn first_route_reply_prefers_buffered_frames_over_closed_unary() {
        for _ in 0..20 {
            let (unary_tx, unary_rx) = tokio::sync::oneshot::channel::<pb::Response>();
            let (chunk_tx, mut chunk_rx) = mpsc::channel(4);
            chunk_tx.send(stream_start_frame("s")).await.unwrap();
            drop(chunk_tx); // whole sequence delivered, channel closed
            drop(unary_tx); // actor freed the unary slot on stream done
            match first_route_reply(unary_rx, &mut chunk_rx).await {
                RouteReply::Stream(_) => {}
                RouteReply::Unary(_) => {
                    panic!("buffered stream frames must win over the closed unary slot")
                }
            }
        }
    }

    /// Unary reply path: delivering it frees the unused stream route,
    /// closing the chunk channel with no frames sent. The unary reply must
    /// be returned, not treated as a stream failure.
    #[tokio::test]
    async fn first_route_reply_falls_back_to_unary_when_no_frames() {
        let (unary_tx, unary_rx) = tokio::sync::oneshot::channel::<pb::Response>();
        let (chunk_tx, mut chunk_rx) = mpsc::channel::<pb::StreamResponse>(1);
        drop(chunk_tx);
        unary_tx.send(pb::Response::default()).unwrap();
        match first_route_reply(unary_rx, &mut chunk_rx).await {
            RouteReply::Unary(Some(_)) => {}
            _ => panic!("expected the unary reply"),
        }
    }

    #[test]
    fn test_param_name() {
        assert_eq!(param_name("{id}"), Some("id"));
        assert_eq!(param_name(":id"), Some("id"));
        assert_eq!(param_name("{oid}"), Some("oid"));
        assert_eq!(param_name("pets"), None);
        assert_eq!(param_name("status"), None);
        assert_eq!(param_name("{}"), None); // empty name → literal
        assert_eq!(param_name(":"), None);
    }

    #[test]
    fn test_parse_route_tail_bare() {
        assert_eq!(parse_route_tail("status"), (None, "status".to_string()));
        assert_eq!(parse_route_tail("pets/123"), (None, "pets/123".to_string()));
        assert_eq!(parse_route_tail("/status"), (None, "status".to_string())); // leading slash tolerated
    }

    #[test]
    fn test_parse_route_tail_versioned() {
        assert_eq!(
            parse_route_tail("versions/v2/status"),
            (Some("v2".to_string()), "status".to_string())
        );
        assert_eq!(
            parse_route_tail("versions/v2/pets/123"),
            (Some("v2".to_string()), "pets/123".to_string())
        );
        // versions/<v> with nothing after → empty route tail (will 404)
        assert_eq!(
            parse_route_tail("versions/v2"),
            (Some("v2".to_string()), "".to_string())
        );
    }

    fn decl(route: &str, methods: &[&str]) -> RouteDecl {
        RouteDecl {
            route: route.to_string(),
            methods: methods.iter().map(|m| m.to_string()).collect(),
        }
    }

    #[test]
    fn test_match_route_literal_hit() {
        let routes = vec![decl("/status", &["GET"])];
        match match_route(&routes, "status", "GET") {
            RouteMatch::Hit {
                pattern,
                path_params,
            } => {
                assert_eq!(pattern, "/status");
                assert!(path_params.is_empty());
            }
            other => panic!("expected Hit, got {:?}", other),
        }
    }

    #[test]
    fn test_match_route_path_params() {
        let routes = vec![decl("/pets/{id}", &["GET"])];
        match match_route(&routes, "pets/123", "GET") {
            RouteMatch::Hit {
                pattern,
                path_params,
            } => {
                assert_eq!(pattern, "/pets/{id}");
                assert_eq!(path_params.get("id"), Some(&"123".to_string()));
            }
            other => panic!("expected Hit, got {:?}", other),
        }
    }

    #[test]
    fn test_match_route_colon_params() {
        // :param syntax is also accepted (lenient)
        let routes = vec![decl("/pets/:id", &["GET"])];
        assert!(matches!(
            match_route(&routes, "pets/9", "GET"),
            RouteMatch::Hit { .. }
        ));
    }

    #[test]
    fn test_match_route_method_not_allowed() {
        let routes = vec![decl("/status", &["GET"])];
        // pattern matches, method does not → 405 (not 404)
        assert!(matches!(
            match_route(&routes, "status", "POST"),
            RouteMatch::MethodNotAllowed
        ));
    }

    #[test]
    fn test_match_route_not_found() {
        let routes = vec![decl("/status", &["GET"])];
        assert!(matches!(
            match_route(&routes, "nope", "GET"),
            RouteMatch::NotFound
        ));
        // wrong segment count
        assert!(matches!(
            match_route(&routes, "status/extra", "GET"),
            RouteMatch::NotFound
        ));
    }

    #[test]
    fn test_match_route_multi_params_and_methods() {
        let routes = vec![decl("/a/{x}/b/{y}", &["GET", "POST"])];
        match match_route(&routes, "a/1/b/2", "POST") {
            RouteMatch::Hit { path_params, .. } => {
                assert_eq!(path_params.get("x"), Some(&"1".to_string()));
                assert_eq!(path_params.get("y"), Some(&"2".to_string()));
            }
            other => panic!("expected Hit, got {:?}", other),
        }
    }

    // ===== G1 (leak-gap-audit-0820): per-model policies on custom routes =====

    fn make_state() -> std::sync::Arc<AppState> {
        let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
        let wm = std::sync::Arc::new(crate::worker::WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            queue.clone(),
            "warn".to_string(),
            cb.clone(),
        ));
        std::sync::Arc::new(AppState::new(
            registry,
            wm,
            queue,
            crate::config::Config::default(),
            std::path::PathBuf::new(),
            cb,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            std::sync::Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    /// Register a ready model version declaring @route GET /status plus the
    /// given policies.
    async fn policy_route_state(
        model: &str,
        policies: crate::config::ModelPolicies,
    ) -> std::sync::Arc<AppState> {
        let state = make_state();
        state
            .registry
            .register(
                model,
                "1",
                crate::config::ModelConfig::default(),
                crate::registry::types::ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        state.registry.set_policies(model, "1", Some(policies));
        state.registry.mark_ready(model, "1").unwrap();
        state.registry.activate_version(model, "1").unwrap();
        state
            .worker_manager
            .upsert_routes(
                model,
                "1",
                vec![RouteDecl {
                    route: "/status".to_string(),
                    methods: vec!["GET".to_string()],
                }],
            )
            .await;
        state
    }

    fn auth_policy() -> crate::config::ModelPolicies {
        crate::config::ModelPolicies {
            auth: Some(crate::config::AuthPolicy {
                header: "x-api-key".to_string(),
                keys: vec!["sk-route".to_string()],
            }),
            ..Default::default()
        }
    }

    /// G1: a model declaring policies.auth must not serve its custom routes
    /// unauthenticated — the dispatch path previously skipped enforce_auth.
    #[tokio::test]
    async fn custom_route_enforces_model_auth_policy() {
        let model = "cr_auth";
        let state = policy_route_state(model, auth_policy()).await;

        // Missing key → 401.
        let err = resolve_custom_route(
            &state,
            model,
            "status",
            &axum::http::Method::GET,
            &HeaderMap::new(),
            "127.0.0.1",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, AppError::Unauthorized(_)),
            "missing key must be 401, got {err:?}"
        );

        // Wrong key → 401.
        let mut h = HeaderMap::new();
        h.insert("x-api-key", "wrong".parse().unwrap());
        let err = resolve_custom_route(
            &state,
            model,
            "status",
            &axum::http::Method::GET,
            &h,
            "127.0.0.1",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, AppError::Unauthorized(_)),
            "wrong key must be 401, got {err:?}"
        );

        // Correct key → matched.
        let mut h = HeaderMap::new();
        h.insert("x-api-key", "sk-route".parse().unwrap());
        let resolved = resolve_custom_route(
            &state,
            model,
            "status",
            &axum::http::Method::GET,
            &h,
            "127.0.0.1",
        )
        .await
        .expect("valid key must pass");
        assert_eq!(resolved.route_pattern, "/status");
    }

    /// G1: auth runs BEFORE route matching — an unauthenticated probe must
    /// get 401 even for a tail that does not exist (F-03 parity: 404/405
    /// must not be distinguishable without credentials).
    #[tokio::test]
    async fn custom_route_auth_runs_before_route_match() {
        let model = "cr_auth_order";
        let state = policy_route_state(model, auth_policy()).await;

        let err = resolve_custom_route(
            &state,
            model,
            "no-such-route",
            &axum::http::Method::GET,
            &HeaderMap::new(),
            "127.0.0.1",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, AppError::Unauthorized(_)),
            "unknown tail without key must be 401, got {err:?}"
        );

        // Authenticated: the same tail is the usual 404.
        let mut h = HeaderMap::new();
        h.insert("x-api-key", "sk-route".parse().unwrap());
        let err = resolve_custom_route(
            &state,
            model,
            "no-such-route",
            &axum::http::Method::GET,
            &h,
            "127.0.0.1",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, AppError::RouteNotFound),
            "unknown tail with key must be 404, got {err:?}"
        );
    }

    /// G1: a model declaring policies.rate_limit must throttle custom-route
    /// calls too — the dispatch path previously skipped enforce_rate_limit.
    #[tokio::test]
    async fn custom_route_enforces_model_rate_limit() {
        let model = "cr_rl";
        let state = policy_route_state(
            model,
            crate::config::ModelPolicies {
                rate_limit: Some(crate::config::RateLimitPolicy {
                    requests_per_minute: 1.0,
                    key: "route".to_string(),
                    burst: Some(1.0),
                }),
                ..Default::default()
            },
        )
        .await;

        resolve_custom_route(
            &state,
            model,
            "status",
            &axum::http::Method::GET,
            &HeaderMap::new(),
            "127.0.0.1",
        )
        .await
        .expect("first call within budget");
        let err = resolve_custom_route(
            &state,
            model,
            "status",
            &axum::http::Method::GET,
            &HeaderMap::new(),
            "127.0.0.1",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, AppError::RateLimitExceeded { .. }),
            "second call must be 429, got {err:?}"
        );
    }

    /// A stalled reader must not pin a streaming route's resources.
    ///
    /// Every other streaming adapter runs a DETACHED forward task that reads
    /// from the worker and bounds its SEND with `send_bounded(deadline, idle)`
    /// (`streaming/mod.rs`; SSE `stream.rs:893`, WS `:2426`, gRPC `rpc/stream.rs:435`,
    /// `rpc/bidi.rs:703`, `rpc/decoupled.rs:362`). The route path instead puts
    /// `recv_chunk(deadline, idle)` — and both RAII guards — inside the response
    /// body's `unfold` closure, and hyper only polls that closure when it can
    /// write to the client. A client that reads the headers and then stops
    /// reading therefore never re-enters the closure, so neither the idle budget
    /// nor the client's own deadline can fire, and the admission slot, the
    /// per-slot in-flight count and the worker-side generator stay pinned for as
    /// long as the connection is held.
    ///
    /// `StreamInflightGuard`'s own doc states the invariant this test enforces:
    /// the guard "must live in the task/future that consumes the stream's
    /// chunks … NOT in the handler scope".
    #[tokio::test]
    async fn route_stream_releases_its_guards_when_the_client_stops_reading() {
        use prost::Message;
        let sock = std::env::temp_dir().join(format!("route-stall-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&sock);
        let endpoint = format!("ipc://{}", sock.display());

        // Fake worker: Start, then silence (a long generator).
        std::thread::spawn({
            let endpoint = endpoint.clone();
            move || {
                let ctx = zmq::Context::new();
                let s = ctx.socket(zmq::PAIR).expect("worker socket");
                s.connect(&endpoint).expect("worker connect");
                let _ = s.set_rcvtimeo(10000);
                while let Ok(bytes) = s.recv_bytes(0) {
                    let req = match pb::Request::decode(bytes.as_slice()) {
                        Ok(r) => r,
                        Err(_) => continue,
                    };
                    if let Some(pb::request::Payload::RouteCall(_)) = req.payload {
                        let resp = pb::Response {
                            payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                                stream_id: req.uid.clone(),
                                payload: Some(pb::stream_response::Payload::Start(
                                    pb::StreamStart {
                                        media_type: "application/octet-stream".to_string(),
                                        ..Default::default()
                                    },
                                )),
                            })),
                            ..Default::default()
                        };
                        if s.send(resp.encode_to_vec(), 0).is_err() {
                            return;
                        }
                    }
                }
            }
        });

        let client = std::sync::Arc::new(crate::transport::zmq::WorkerZmqClient::new(
            endpoint.clone(),
        ));
        let uid = format!("route_m_1-stall-{}", uuid::Uuid::new_v4());
        let request = pb::Request {
            uid: uid.clone(),
            meta: None,
            payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
                data: bytes::Bytes::new(),
            })),
        };
        let (resp_rx, mut chunk_rx) = client.send_route_or_stream(request).await.unwrap();
        let start =
            match tokio::time::timeout(std::time::Duration::from_secs(5), chunk_rx.recv()).await {
                Ok(Some(f)) => match f.payload {
                    Some(pb::stream_response::Payload::Start(s)) => s,
                    other => panic!("expected Start, got {other:?}"),
                },
                r => panic!("no Start frame: {r:?}"),
            };
        drop(resp_rx);

        // The resources a stalled reader would pin, made observable.
        let counter = crate::admission::AdmissionCounter::new(4);
        let admission = counter.try_acquire().expect("admission slot");
        assert_eq!(counter.current(), 1, "precondition: the slot is held");
        let outlier = std::sync::Arc::new(crate::inference_queue::OutlierState::new(1));
        let inflight = crate::streaming::StreamInflightGuard::new(outlier.clone(), 0);
        assert_eq!(
            outlier.stream_inflight(0),
            1,
            "precondition: the slot's stream count is 1"
        );

        let resp = build_route_stream_http_response(
            start,
            chunk_rx,
            None,
            // A short idle so the test does not wait 300s.
            Some(std::time::Duration::from_millis(200)),
            std::sync::Arc::new(crate::callback::CallbackRunner::new()),
            crate::callback::InferenceContext {
                model_name: "m".to_string(),
                version: "1".to_string(),
                route: "/stream".to_string(),
                protocol: crate::callback::Protocol::Http,
                request_id: "rid".to_string(),
                client_ip: "127.0.0.1".to_string(),
                elapsed_us: None,
            },
            std::time::Instant::now(),
            Some(admission),
            client.clone(),
            uid.clone(),
            Some(inflight),
        )
        .expect("stream response builds");

        // The client holds the body but never reads it: hyper stops polling the
        // body future, so the closure holding the guards never runs again.
        let held_body = resp.into_body();
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

        let slot_still_held = counter.current();
        let count_still_held = outlier.stream_inflight(0);
        drop(held_body);
        let _ = std::fs::remove_file(&sock);

        assert_eq!(
            slot_still_held, 0,
            "the admission slot must be released once the idle budget elapses, even though \
             the client never read the body"
        );
        assert_eq!(
            count_still_held, 0,
            "the stream's in-flight count must be released once the idle budget elapses"
        );
    }

    /// B1 (leak-gap-audit-0821): a streaming route whose client goes away
    /// mid-stream must CANCEL the worker-side generator. Every other
    /// streaming adapter (SSE/WS/gRPC stream/decoupled/h2 bidi) sends
    /// build_stream_cancel on every non-terminal exit; the route path had
    /// no cancel at all — hyper dropping the body just made the ZMQ actor
    /// reap the dead route channel while the worker kept generating.
    #[tokio::test]
    async fn route_stream_sends_cancel_when_response_body_dropped() {
        use prost::Message;
        let sock = std::env::temp_dir().join(format!("route-cancel-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&sock);
        let endpoint = format!("ipc://{}", sock.display());

        // Fake worker: replies Start to the RouteCall, then stays silent (a
        // long generator); records any incoming stream Cancel.
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn({
            let endpoint = endpoint.clone();
            move || {
                let ctx = zmq::Context::new();
                let s = ctx.socket(zmq::PAIR).expect("worker socket");
                s.connect(&endpoint).expect("worker connect");
                let _ = s.set_rcvtimeo(10000);
                while let Ok(bytes) = s.recv_bytes(0) {
                    let req = match pb::Request::decode(bytes.as_slice()) {
                        Ok(r) => r,
                        Err(_) => continue,
                    };
                    match req.payload {
                        Some(pb::request::Payload::Stream(st)) => {
                            if matches!(st.action, Some(pb::stream_request::Action::Cancel(_))) {
                                let _ = tx.send(st.stream_id.clone());
                            }
                        }
                        Some(pb::request::Payload::RouteCall(_)) => {
                            let resp = pb::Response {
                                payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                                    stream_id: req.uid.clone(),
                                    payload: Some(pb::stream_response::Payload::Start(
                                        pb::StreamStart {
                                            media_type: "application/octet-stream".to_string(),
                                            ..Default::default()
                                        },
                                    )),
                                })),
                                ..Default::default()
                            };
                            if s.send(resp.encode_to_vec(), 0).is_err() {
                                return;
                            }
                        }
                        _ => {
                            let _ = s.send(
                                pb::Response {
                                    uid: req.uid,
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                                0,
                            );
                        }
                    }
                }
            }
        });

        let client = std::sync::Arc::new(crate::transport::zmq::WorkerZmqClient::new(
            endpoint.clone(),
        ));
        let uid = format!("route_m_1-test-{}", uuid::Uuid::new_v4());
        let request = pb::Request {
            uid: uid.clone(),
            meta: None,
            payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
                data: bytes::Bytes::new(),
            })),
        };
        let (resp_rx, mut chunk_rx) = client.send_route_or_stream(request).await.unwrap();
        let start =
            match tokio::time::timeout(std::time::Duration::from_secs(5), chunk_rx.recv()).await {
                Ok(Some(f)) => match f.payload {
                    Some(pb::stream_response::Payload::Start(s)) => s,
                    other => panic!("expected Start, got {other:?}"),
                },
                r => panic!("no Start frame: {r:?}"),
            };
        drop(resp_rx);

        let resp = build_route_stream_http_response(
            start,
            chunk_rx,
            None,
            None,
            std::sync::Arc::new(crate::callback::CallbackRunner::new()),
            crate::callback::InferenceContext {
                model_name: "m".to_string(),
                version: "1".to_string(),
                route: "/stream".to_string(),
                protocol: crate::callback::Protocol::Http,
                request_id: "rid".to_string(),
                client_ip: "127.0.0.1".to_string(),
                elapsed_us: None,
            },
            std::time::Instant::now(),
            None,
            client.clone(),
            uid.clone(),
            None,
        )
        .expect("stream response builds");

        // Client disconnect = drop the body without reading it out.
        drop(resp.into_body());

        // The cancel rides a spawned task + the actor — poll, don't block the
        // runtime (current-thread test runtime).
        let mut cancelled = None;
        for _ in 0..40 {
            if let Ok(id) = rx.try_recv() {
                cancelled = Some(id);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let _ = std::fs::remove_file(&sock);
        assert_eq!(
            cancelled.as_deref(),
            Some(uid.as_str()),
            "the worker must receive a Cancel for the route uid when the body drops mid-stream"
        );
    }
}
