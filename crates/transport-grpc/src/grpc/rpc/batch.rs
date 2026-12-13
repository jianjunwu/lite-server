//! Batch infer RPC: direct worker dispatch (not via the queue — batching is
//! already explicit in the request), with the response wait bounded by the
//! resolved deadline.

use super::worker_request_meta;
use crate::error::AppError;
use crate::grpc::auth::{
    enforce_auth_grpc, enforce_grpc_rate_limit, gate_unknown_model_grpc, require_model_version_grpc,
};
use crate::grpc::canary::canary_pin;
use crate::grpc::error::{app_error_to_grpc_status, err};
use crate::grpc::interceptor;
use crate::grpc::metadata::response_headers_for_grpc;
use crate::grpc::GrpcService;
use crate::proto::liteserver as pb;
use crate::registry::types::ModelType;
use crate::request_context::RequestContext;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};
use uuid::Uuid;

/// Max concurrent element tasks in a batch
/// ensemble execution. Element count is client-controlled and unbounded;
/// each in-flight task holds its payload plus a full DAG execution, so the
/// spawn window caps memory/worker fan-out. Order is preserved by index
/// slots, so the window is invisible to clients.
const BATCH_ENSEMBLE_MAX_CONCURRENT: usize = 64;

/// Element payload classification — the unary rules
/// (`grpc_payload_is_json`: JSON content-type, or missing = JSON default)
/// applied to a single batch element. JSON → parsed Json; anything else →
/// opaque Binary bytes with the request's content-type.
fn d30_element_payload(
    data: &bytes::Bytes,
    headers: &HashMap<String, String>,
) -> Result<crate::ensemble::EnsembleValue, String> {
    // MIMO: the LSBE-1 container splits into the envelope (declared-
    // inputs ensembles); transport de-framing only.
    if data.starts_with(b"LSB1") {
        let (head, tail) = crate::ensemble::split_envelope(data).map_err(|e| e.to_string())?;
        return Ok(crate::ensemble::EnsembleValue::Envelope {
            head,
            tail: tail.unwrap_or_default(),
        });
    }
    if crate::grpc::payload::grpc_payload_is_json(headers) {
        let v: serde_json::Value =
            serde_json::from_slice(data).map_err(|e| format!("element is not valid JSON: {e}"))?;
        Ok(crate::ensemble::EnsembleValue::Json(v))
    } else {
        // Case-insensitive lookup — a literal `get("content-type")` would drop
        // a client's `Content-Type` spelling and fall back to octet-stream.
        let ct = crate::grpc::payload::header_value(headers, "content-type")
            .map(str::to_string)
            .unwrap_or_else(|| "application/octet-stream".to_string());
        Ok(crate::ensemble::EnsembleValue::Binary(
            data.clone(),
            ct,
            None,
            None,
        ))
    }
}

/// Element-level error — the mapped unary-row HTTP status rides
/// the status message (numeric-in-message convention, worker parity: 4xx
/// passthrough / 5xx 500 / queue 503 / deadline 504 / load 503 / validation
/// 400, via `AppError::http_status`).
///
/// The message body comes from the unary mapper, so an unexpected/internal/
/// worker/transport detail (endpoint, pid, path) never reaches the element —
/// only the sanitized public message does, with the original logged. A
/// client-class 4xx keeps its authored detail, matching the direct batch path.
fn d30_element_error(e: &AppError) -> pb::InferResponse {
    let http_status = e.http_status().as_u16();
    if !(400..500).contains(&http_status) {
        tracing::error!(error = %e, "ensemble batch element error");
    }
    let message = app_error_to_grpc_status(e).message().to_string();
    pb::InferResponse {
        data: bytes::Bytes::new(),
        status: Some(pb::Status {
            code: "Error".to_string(),
            message: format!("{} {}", http_status, message),
        }),
        metrics: None,
        // This path's own status rides Status.message (above); no
        // worker metadata is attached.
        headers: HashMap::new(),
        status_code: 0,
    }
}

/// Whether a per-item worker failure must be sanitized before it reaches the
/// batch client: an unexpected (`internal`) or infrastructure (`worker`)
/// origin, and not an explicit 4xx (unary parity — a client-class status keeps
/// its body even from an unexpected origin).
fn batch_item_is_sanitized(item: &pb::BatchItemResponse) -> bool {
    if !matches!(
        item.error_origin.as_deref(),
        Some("internal") | Some("worker")
    ) {
        return false;
    }
    !item
        .status
        .as_ref()
        .and_then(|status| status.message.parse::<u16>().ok())
        .is_some_and(|status| (400..500).contains(&status))
}

/// Replace an unexpected worker failure's detail with the static public
/// message, keeping the item's error envelope shape. The detail stays in the
/// server log.
fn sanitize_batch_item(item: pb::BatchItemResponse) -> pb::BatchItemResponse {
    let msg = item
        .status
        .as_ref()
        .map(|status| status.message.clone())
        .unwrap_or_default();
    tracing::error!(worker_error = %msg, "worker batch item error");
    let body = serde_json::json!({
        "error": {
            "type": "server_error",
            "message": "service temporarily unavailable",
            "code": "internal_error",
            "param": serde_json::Value::Null,
        }
    });
    pb::BatchItemResponse {
        data: bytes::Bytes::from(serde_json::to_vec(&body).unwrap_or_default()),
        status: Some(pb::Status {
            code: "Error".to_string(),
            message: "500".to_string(),
        }),
        status_code: 500,
        headers: HashMap::new(),
        ..item
    }
}

/// Success element — Json serialized back to bytes; Binary passed
/// through verbatim (InferResponse carries no per-item content-type field).
///
/// The element's worker response metadata rides the same
/// `InferResponse` fields the DIRECT batch path fills. Per ELEMENT — which is
/// exactly why the channel is a message field and not response metadata: the
/// latter is per-RPC and could never express one batch carrying two different
/// sets, and this is the batch item type.
fn d30_element_ok(
    value: crate::ensemble::EnsembleValue,
    meta: Option<crate::ensemble::StepResponseMeta>,
) -> pb::InferResponse {
    let data = match value {
        crate::ensemble::EnsembleValue::Json(v) => {
            bytes::Bytes::from(serde_json::to_vec(&v).unwrap_or_default())
        }
        // Raw-resident output → original bytes.
        crate::ensemble::EnsembleValue::RawJson(raw) => raw.bytes.clone(),
        crate::ensemble::EnsembleValue::Binary(data, _ct, ..) => data,
        // Multi-sink element responses ride the LSBE-1 container
        // (InferResponse has no headers map).
        crate::ensemble::EnsembleValue::Envelope { head, tail } => {
            crate::ensemble::encode_lsbe1(&head, &tail)
        }
    };
    pb::InferResponse {
        data,
        status: Some(pb::Status {
            code: "Ok".to_string(),
            message: String::new(),
        }),
        metrics: None,
        headers: meta
            .as_ref()
            .map(|m| response_headers_for_grpc(&m.headers))
            .unwrap_or_default(),
        status_code: meta.as_ref().map_or(0, |m| i32::from(m.status_code)),
    }
}

impl GrpcService {
    pub(crate) async fn batch_infer_impl(
        &self,
        request: Request<pb::BatchInferRequest>,
        version_label: &mut String,
        request_id_out: &mut String,
    ) -> Result<Response<pb::BatchInferResponse>, Status> {
        let remote_addr = request.remote_addr();
        let (grpc_metadata, extensions, req) = request.into_parts();
        let cx = interceptor::finalize_context(
            extensions.get::<RequestContext>().cloned(),
            &grpc_metadata,
            &req.headers,
            remote_addr,
            &self.trusted,
        );
        let request_id = cx.request_id.as_str().to_string();
        *request_id_out = request_id.clone();
        let client_ip = cx.client_ip;
        let model_name = &req.model_name;
        let version = if req.version.is_empty() {
            None
        } else {
            Some(req.version.as_str())
        };

        if let Err(e) = crate::validation::model_id(model_name) {
            return Err(err(Status::invalid_argument(e.to_string())));
        }

        // version="" resolves as: canary pin (when the switch is on) → weighted
        // routing pick → active version, matching HTTP resolve_version order.
        let resolved_version = match version {
            Some(v) => v.to_string(),
            None => match canary_pin(
                &self.registry,
                self.canary_override,
                model_name,
                &grpc_metadata,
                &req.headers,
            )
            .map_err(|s| gate_unknown_model_grpc(&self.registry, &grpc_metadata, &req.headers, s))?
            {
                Some(pin) => pin,
                None => self
                    .registry
                    .routing_pick(model_name)
                    .or_else(|| self.registry.active_version(model_name))
                    .ok_or_else(|| {
                        // Gate unknown-model probes (see
                        // gate_unknown_model_grpc) — unary `infer` parity.
                        err(gate_unknown_model_grpc(
                            &self.registry,
                            &grpc_metadata,
                            &req.headers,
                            Status::not_found(format!("{} has no active version", model_name)),
                        ))
                    })?,
            },
        };
        self.registry.touch_last_used(model_name, &resolved_version);
        *version_label = resolved_version.clone();

        // Policy checks BEFORE the readiness check — an unauthenticated
        // probe must get Unauthenticated whether the model is missing, not
        // ready, or fine (auth first, then rate limit). Unary `infer` parity.
        let mv = require_model_version_grpc(
            &self.registry,
            &grpc_metadata,
            &req.headers,
            model_name,
            &resolved_version,
        )?;
        enforce_auth_grpc(mv.policies.auth.as_ref(), &grpc_metadata, &req.headers)?;
        enforce_grpc_rate_limit(
            &self.rate_limiter,
            mv.policies.rate_limit.as_ref(),
            model_name,
            &client_ip,
        )?;

        if !self.registry.is_ready(model_name, Some(&resolved_version)) {
            return Err(err(Status::unavailable(format!(
                "{} version {} is not ready",
                model_name, resolved_version
            ))));
        }

        if let Some(capabilities) = mv.capabilities {
            use crate::application::capability_gate::{ensure_capability, RequestCapability};
            ensure_capability(
                model_name,
                &resolved_version,
                &capabilities,
                RequestCapability::NativeProtocol,
            )
            .and_then(|()| {
                ensure_capability(
                    model_name,
                    &resolved_version,
                    &capabilities,
                    RequestCapability::Batch,
                )
            })
            .map_err(|e| err(app_error_to_grpc_status(&e)))?;
        }

        // Fire InferenceRequest callback — batch_infer now mirrors unary
        // infer_impl (previously it fired no callback at all). Built before
        // `meta` below moves request_id / client_ip.
        let req_ctx = crate::callback::InferenceContext {
            model_name: model_name.to_string(),
            version: resolved_version.clone(),
            route: "/predict".to_string(),
            protocol: crate::callback::Protocol::Grpc,
            request_id: request_id.clone(),
            client_ip: client_ip.clone(),
            elapsed_us: None,
        };
        crate::callback::fire_inference_request(&self.callback_runner, &req_ctx);

        // Carried to the worker so it can stop; the batch
        // response wait below is also bounded server-side by this deadline.
        // Moved before the ensemble branch — elements share the same bound.
        let deadline = crate::deadline::resolve_from_grpc(
            grpc_metadata
                .get(crate::deadline::GRPC_TIMEOUT_HEADER)
                .and_then(|v| v.to_str().ok()),
            self.server_timeout.as_secs_f32(),
        );

        // Batch × ensemble — element-wise DAG execution reusing
        // execute_ensemble (batch = the unary shell). Elements run in parallel,
        // response order preserved; element errors ride the element's status
        // (unary rows, direct propagation) and never fail the whole
        // batch. A streaming DAG is an unsupported combination → whole-RPC
        // InvalidArgument.
        if mv.model_type == ModelType::Ensemble {
            // Extract and validate the selector here —
            // grpc_metadata is in scope at the caller.
            let dag_selector =
                crate::grpc::ensemble_meta::dag_selector_from_grpc(&grpc_metadata)
                    .map_err(|e| err(crate::grpc::error::app_error_to_grpc_status(&e)))?;
            return self
                .batch_infer_ensemble(
                    model_name.to_string(),
                    resolved_version.clone(),
                    req,
                    client_ip.clone(),
                    request_id.clone(),
                    &deadline,
                    &req_ctx,
                    Instant::now(),
                    dag_selector,
                    // The header pool is built here — grpc_metadata
                    // lives at the caller, and all elements share one pool.
                    crate::grpc::ensemble_meta::header_pool_from_grpc(&grpc_metadata),
                )
                .await;
        }

        let meta = worker_request_meta(
            "/predict",
            &req.headers,
            &client_ip,
            &request_id,
            None,
            deadline.unix_ns,
            Default::default(),
        );

        let batch_item_count = req.items.len();
        let items: Vec<pb::BatchItem> = req
            .items
            .into_iter()
            .enumerate()
            .map(|(i, data)| pb::BatchItem {
                uid: format!("grpc-batch-{}-{}", i, Uuid::new_v4()),
                data,
                ..Default::default()
            })
            .collect();

        let internal_req = pb::Request {
            uid: format!("grpc-batch-{}", Uuid::new_v4()),
            meta: Some(meta),
            payload: Some(pb::request::Payload::Batch(pb::BatchRequest { items })),
        };

        let clients = self
            .worker_manager
            .get_zmq_clients(model_name, &resolved_version)
            .await
            .ok_or_else(|| err(Status::unavailable("no workers available")))?;

        if clients.is_empty() {
            return Err(err(Status::unavailable("no workers available")));
        }

        let worker_id = match self
            .worker_manager
            .outlier_state(model_name, &resolved_version)
            .await
        {
            Some(outlier) => crate::worker::pick_worker_skip_ejected(clients.len(), &outlier),
            None => crate::worker::pick_worker_random(clients.len()),
        };
        let client = &clients[worker_id];
        // GetModelStats: count one inference per batch item on this worker.
        crate::metrics::prometheus::record_worker_inference(
            model_name,
            &resolved_version,
            worker_id,
            batch_item_count,
        );

        // Bound the batch response wait by the resolved deadline,
        // mirroring unary infer_impl (grpc/mod.rs:307-323). Previously this was a
        // bare `client.send(...).await`, so a slow/hung worker made the server
        // wait up to ~ZMQ_RESPONSE_TIMEOUT regardless of server.timeout/grpc-timeout.
        let start = Instant::now();
        let resp = match crate::deadline::remaining(deadline.unix_ns) {
            Some(t) => match tokio::time::timeout(t, client.send(internal_req)).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    // The transport error's Display carries internal
                    // detail (the ZMQ endpoint) — keep it server-side only and
                    // let the sanitizing mapper build the client Status.
                    tracing::warn!(error = %e, "batch worker send failed");
                    return Err(err(app_error_to_grpc_status(&e)));
                }
                Err(_) => {
                    return Err(err(Status::deadline_exceeded(format!(
                        "inference timed out after {:.1}s",
                        t.as_secs_f32()
                    ))))
                }
            },
            // No deadline (no client spec AND server.timeout<=0): unbounded.
            None => client.send(internal_req).await.map_err(|e| {
                tracing::warn!(error = %e, "batch worker send failed");
                err(app_error_to_grpc_status(&e))
            })?,
        };

        // Record worker-reported metrics. The top-level Response.metrics
        // (proto field 40) is the only metrics carrier for batch —
        // BatchItemResponse has no per-item metrics field, so per-item
        // InferResponse.metrics stays None (record the response-level metrics
        // once, matching unary / streaming parity).
        crate::metrics::prometheus::record_worker_metrics(
            model_name,
            &resolved_version,
            resp.metrics.as_ref(),
        );

        match resp.payload {
            Some(pb::response::Payload::Batch(batch_resp)) => {
                let items: Vec<pb::InferResponse> = batch_resp
                    .items
                    .into_iter()
                    .map(|item| {
                        let item = if batch_item_is_sanitized(&item) {
                            sanitize_batch_item(item)
                        } else {
                            item
                        };
                        pb::InferResponse {
                            data: item.data,
                            status: item.status,
                            metrics: None,
                            // Per-ELEMENT worker metadata. The direct
                            // batch path used to drop these (it injected only the
                            // deprecated, never-populated batch-level map); the
                            // ensemble path already fills them, so both agree now.
                            headers: response_headers_for_grpc(&item.headers),
                            status_code: item.status_code,
                        }
                    })
                    .collect();
                let response = Response::new(pb::BatchInferResponse { items });
                // Fire InferenceResponse callback (aligned with unary infer_impl).
                crate::callback::fire_inference_response(&self.callback_runner, &req_ctx, start);
                Ok(response)
            }
            _ => Err(err(Status::internal("unexpected response type"))),
        }
    }

    /// Ensemble branch of batch_infer_impl — load the plan
    /// once, reject streaming DAGs (no element-level streaming), then run
    /// every element through `execute_ensemble` in parallel and return the
    /// ordered per-element responses. Element-level failures map per
    /// unary rows (direct propagation) into the element's status; only a
    /// plan-level failure (broken config) fails the whole RPC.
    // Every spawned element task writes its own slot; a missing slot would mean
    // a JoinSet invariant broke, not a recoverable input error.
    #[allow(clippy::too_many_arguments, clippy::expect_used)] // batch plumbing: ids+deadline+ctx ride together by design
    async fn batch_infer_ensemble(
        &self,
        model_name: String,
        resolved_version: String,
        req: pb::BatchInferRequest,
        client_ip: String,
        request_id: String,
        deadline: &crate::deadline::ResolvedDeadline,
        req_ctx: &crate::callback::InferenceContext,
        start: Instant,
        // Extracted and validated at the caller (grpc_metadata
        // lives there).
        dag_selector: Option<String>,
        // The shared request-header pool, also built at the caller.
        // The per-element `request_body` is filled inside the loop (each
        // element's own bytes are its request root).
        request_headers: Arc<HashMap<String, String>>,
    ) -> Result<Response<pb::BatchInferResponse>, Status> {
        let plan = crate::ensemble::get_ensemble_plan(
            &self.app_state.inference_deps(),
            &model_name,
            &resolved_version,
        )
        .await
        .map_err(|e| err(crate::grpc::error::app_error_to_grpc_status(&e)))?;
        // Streaming DAGs are unsupported in batch. The dags form's
        // container plan carries EMPTY steps — the check must consult the
        // set the request will run: the header-selected set, the
        // UNION of all sets when a body-field selector selects per element,
        // or the default set otherwise.
        let has_streaming = match &plan.dag_sets {
            None => plan.steps[plan.output_step].stream || !plan.chains.is_empty(),
            Some(sets) => match (&dag_selector, &plan.dag_selector) {
                (Some(sel), _) => {
                    let set = crate::ensemble::select_dag_set(&plan, Some(sel))
                        .map_err(|e| err(crate::grpc::error::app_error_to_grpc_status(&e)))?;
                    set.steps[set.output_step].stream || !set.chains.is_empty()
                }
                (None, Some(_)) => sets
                    .values()
                    .any(|p| p.steps[p.output_step].stream || !p.chains.is_empty()),
                (None, None) => {
                    let set = crate::ensemble::select_dag_set(&plan, None)
                        .map_err(|e| err(crate::grpc::error::app_error_to_grpc_status(&e)))?;
                    set.steps[set.output_step].stream || !set.chains.is_empty()
                }
            },
        };
        if has_streaming {
            return Err(err(Status::invalid_argument(
                "ensemble DAG contains a streaming step; batch has no element-level streaming",
            )));
        }

        let opts = crate::ensemble::EnsembleExecOpts {
            client_ip,
            deadline_unix_ns: deadline.unix_ns,
            deadline_client_specified: deadline.client_specified,
            decoupled: false,
            dag_selector,
            request_headers,
            // Filled per element below — an element's own bytes are its root.
            request_body: None,
            request_content_type: None,
        };
        // ONE request-scope version snapshot shared by every element —
        // a batch is one logical request, so elements resolve sub-model
        // versions consistently.
        let snapshot = Arc::new(crate::ensemble::VersionSnapshot::default());

        let item_count = req.items.len();
        let mut set: tokio::task::JoinSet<(usize, pb::InferResponse)> = tokio::task::JoinSet::new();
        let mut items: Vec<Option<pb::InferResponse>> = vec![None; item_count];
        for (i, item) in req.items.into_iter().enumerate() {
            // Bound concurrent element tasks — an
            // N-element batch must not create N concurrent DAG executions
            // (each holding its payload; N is unbounded by the client). The
            // window drains one completed task before spawning past the cap;
            // order is preserved by the index slots.
            while set.len() >= BATCH_ENSEMBLE_MAX_CONCURRENT {
                let Some(joined) = set.join_next().await else {
                    break;
                };
                let (j, resp) = joined.map_err(|e| {
                    // A JoinError's Display (panic payload) must not reach
                    // the client — log it, return a generic Status.
                    tracing::error!(error = %e, "batch element task join failed");
                    err(Status::internal("batch element task join error"))
                })?;
                items[j] = Some(resp);
            }
            let payload = match d30_element_payload(&item, &req.headers) {
                Ok(p) => p,
                Err(msg) => {
                    // Parse failure is an element-level error (order kept via
                    // the index slot).
                    let resp = d30_element_error(&AppError::InvalidRequestBody(msg));
                    set.spawn(async move { (i, resp) });
                    continue;
                }
            };
            let state = self.app_state.inference_deps();
            let model = model_name.clone();
            let version = resolved_version.clone();
            let request_id_elem = format!("{}:{}", request_id, i);
            let mut opts = opts.clone();
            // This element's own bytes are its request root — the
            // body selector already made one batch able to route elements
            // to different sets, so a passthrough element follows the same
            // per-element rule.
            opts.request_body = Some(item.clone());
            // None for a JSON content-type (HTTP parity) — a
            // passthrough element must not be treated as opaque binary.
            opts.request_content_type = crate::grpc::payload::request_content_type(&req.headers);
            let snapshot = Arc::clone(&snapshot);
            set.spawn(async move {
                let resp = match crate::ensemble::execute_ensemble_inner(
                    state,
                    &model,
                    &version,
                    payload,
                    &request_id_elem,
                    opts,
                    &snapshot,
                    0,
                    &[],
                )
                .await
                {
                    Ok(crate::ensemble::EnsembleOutcome::Unary(v, meta)) => d30_element_ok(v, meta),
                    Ok(crate::ensemble::EnsembleOutcome::Stream(_)) => d30_element_error(
                        &AppError::Internal("ensemble returned a stream from batch".to_string()),
                    ),
                    Err(e) => d30_element_error(&e),
                };
                (i, resp)
            });
        }

        // Drain the remaining in-flight element tasks.
        while let Some(joined) = set.join_next().await {
            let (i, resp) = joined.map_err(|e| {
                // A JoinError's Display (panic payload) must not reach the
                // client — log it, return a generic Status.
                tracing::error!(error = %e, "batch element task join failed");
                err(Status::internal("batch element task join error"))
            })?;
            items[i] = Some(resp);
        }
        let items = items
            .into_iter()
            .map(|r| r.expect("every spawned element task reports its slot"))
            .collect();

        crate::callback::fire_inference_response(&self.callback_runner, req_ctx, start);
        Ok(Response::new(pb::BatchInferResponse { items }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// JSON content-type (and the missing-ct default) parses elements
    /// as Json; any other content-type treats them as opaque Binary.
    #[test]
    fn d30_element_payload_classification() {
        let json_headers: HashMap<String, String> =
            [("content-type".to_string(), "application/json".to_string())].into();
        let v =
            d30_element_payload(&bytes::Bytes::from_static(br#"{"a": 1}"#), &json_headers).unwrap();
        assert_eq!(
            v,
            crate::ensemble::EnsembleValue::Json(serde_json::json!({"a": 1}))
        );

        // Missing content-type → JSON default (unary parity).
        let v = d30_element_payload(&bytes::Bytes::from_static(br#"{"a": 1}"#), &HashMap::new())
            .unwrap();
        assert!(matches!(v, crate::ensemble::EnsembleValue::Json(_)));

        // Non-JSON content-type → Binary with the declared content-type.
        let bin_headers: HashMap<String, String> =
            [("content-type".to_string(), "image/png".to_string())].into();
        let v =
            d30_element_payload(&bytes::Bytes::from_static(&[0x00, 0x01]), &bin_headers).unwrap();
        match v {
            crate::ensemble::EnsembleValue::Binary(data, ct, ..) => {
                assert_eq!(data.as_ref(), &[0x00, 0x01]);
                assert_eq!(ct, "image/png");
            }
            other => panic!("expected Binary, got {other:?}"),
        }

        // JSON content-type + invalid bytes → element error.
        let res = d30_element_payload(&bytes::Bytes::from_static(b"not json"), &json_headers);
        assert!(res.is_err(), "invalid JSON element must error");
    }

    /// Element errors carry the mapped unary-row HTTP status in
    /// the status message (numeric-in-message, worker parity).
    #[test]
    fn d30_element_error_maps_http_status() {
        let e = crate::error::AppError::QueueFull("queue full".to_string());
        let resp = d30_element_error(&e);
        let status = resp.status.as_ref().unwrap();
        assert_eq!(status.code, "Error");
        assert!(
            status.message.starts_with("503"),
            "queue full → 503, got {}",
            status.message
        );

        let e = crate::error::AppError::InferenceTimeout("t".to_string());
        assert!(
            d30_element_error(&e)
                .status
                .unwrap()
                .message
                .starts_with("504"),
            "step timeout → 504"
        );
    }

    /// A worker crash carries an internal detail (pid, path). The ensemble
    /// element error must keep the 500-class row but replace the detail with
    /// the static public message — the direct batch path already does this.
    #[test]
    fn d30_element_error_sanitizes_worker_crash_detail() {
        let e = crate::error::AppError::WorkerCrashed(
            "worker pid 123 crashed at /internal/path".to_string(),
        );
        let resp = d30_element_error(&e);
        let status = resp.status.as_ref().unwrap();
        assert!(
            status.message.starts_with("500"),
            "worker crash → 500, got {}",
            status.message
        );
        assert!(
            !status.message.contains("pid 123"),
            "worker pid must stay server-side, got {}",
            status.message
        );
        assert!(
            !status.message.contains("/internal/path"),
            "internal path must stay server-side, got {}",
            status.message
        );
        assert_eq!(status.message, "500 service temporarily unavailable");
    }

    /// Client-class 4xx detail describes the client's own element and stays
    /// verbatim.
    #[test]
    fn d30_element_error_preserves_client_class_detail() {
        let e = crate::error::AppError::InvalidRequestBody("element is not valid JSON".to_string());
        let resp = d30_element_error(&e);
        let status = resp.status.as_ref().unwrap();
        assert!(
            status.message.starts_with("400"),
            "invalid body → 400, got {}",
            status.message
        );
        assert!(
            status.message.contains("element is not valid JSON"),
            "client-class detail must be preserved, got {}",
            status.message
        );
    }

    /// Success elements — Json serialized back to bytes, Binary passed
    /// through verbatim (InferResponse carries no per-item content-type).
    #[test]
    fn d30_element_ok_shapes() {
        let resp = d30_element_ok(
            crate::ensemble::EnsembleValue::Json(serde_json::json!({"x": 1})),
            None,
        );
        assert_eq!(resp.status.as_ref().unwrap().code, "Ok");
        assert_eq!(resp.data.as_ref(), &br#"{"x":1}"#[..]);

        let resp = d30_element_ok(
            crate::ensemble::EnsembleValue::Binary(
                bytes::Bytes::from_static(b"raw"),
                "image/png".to_string(),
                None,
                None,
            ),
            None,
        );
        assert_eq!(resp.status.as_ref().unwrap().code, "Ok");
        assert_eq!(resp.data.as_ref(), b"raw");
    }

    /// One batch can carry DIFFERENT metadata per element — the
    /// property response metadata (per-RPC) could not express, and the reason
    /// the channel is a message field.
    #[test]
    fn d44_d46_element_metadata_is_per_element() {
        let first = d30_element_ok(
            crate::ensemble::EnsembleValue::Json(serde_json::json!({"x": 1})),
            Some(crate::ensemble::StepResponseMeta {
                status_code: 201,
                headers: [("x-tenant-id".to_string(), "acme".to_string())].into(),
            }),
        );
        let second = d30_element_ok(
            crate::ensemble::EnsembleValue::Json(serde_json::json!({"x": 2})),
            None,
        );

        assert_eq!(first.status_code, 201);
        assert_eq!(
            first.headers.get("x-tenant-id").map(String::as_str),
            Some("acme")
        );
        assert_eq!(second.status_code, 0);
        assert!(second.headers.is_empty(), "elements are independent");
    }

    fn batch_error(status_code: i32, origin: Option<&str>) -> pb::BatchItemResponse {
        pb::BatchItemResponse {
            uid: "item-0".to_string(),
            data: bytes::Bytes::from_static(
                br#"{"error":{"type":"server_error","message":"secret detail"}}"#,
            ),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: status_code.to_string(),
            }),
            status_code,
            error_origin: origin.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn internal_batch_item_is_sanitized() {
        let item = batch_error(500, Some("internal"));
        assert!(batch_item_is_sanitized(&item));
        let item = sanitize_batch_item(item);
        assert_eq!(item.status_code, 500);
        assert_eq!(item.status.as_ref().unwrap().message, "500");
        let body: serde_json::Value = serde_json::from_slice(&item.data).unwrap();
        assert_eq!(body["error"]["type"], "server_error");
        assert_eq!(body["error"]["message"], "service temporarily unavailable");
        assert!(!String::from_utf8_lossy(&item.data).contains("secret detail"));
    }

    #[test]
    fn model_legacy_and_cancel_batch_items_pass_through() {
        assert!(!batch_item_is_sanitized(&batch_error(500, Some("model"))));
        assert!(!batch_item_is_sanitized(&batch_error(500, None)));
        assert!(!batch_item_is_sanitized(&batch_error(504, Some("cancel"))));
        assert!(batch_item_is_sanitized(&batch_error(502, Some("worker"))));
    }

    #[test]
    fn explicit_4xx_batch_item_keeps_its_body() {
        assert!(!batch_item_is_sanitized(&batch_error(
            422,
            Some("internal")
        )));
    }
}
