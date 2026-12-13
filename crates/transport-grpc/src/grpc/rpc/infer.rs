//! Unary infer RPC: routed through the unified InferenceQueue (the same path
//! as REST, so gRPC inherits batching / least-loaded selection / outlier
//! ejection / retry / max_requests recycling), plus the
//! DAG-executor dispatch for ensemble models.

use super::worker_request_meta;
use crate::application::ir::{
    ClientProtocol, EnvelopeMeta, InferOutput, OutputBody, OutputPayload, ProtocolHeaders,
};
use crate::error::AppError;
use crate::grpc::auth::{
    enforce_auth_grpc, enforce_grpc_rate_limit, gate_unknown_model_grpc, require_model_version_grpc,
};
use crate::grpc::canary::canary_pin;
use crate::grpc::error::{
    app_error_to_grpc_status, err, http_status_to_grpc_code, model_error_status,
    sanitized_unary_worker_status, try_parse_model_error, with_retry_after,
};
use crate::grpc::interceptor;
use crate::grpc::metadata::response_headers_for_grpc;
use crate::grpc::GrpcService;
use crate::proto::liteserver as pb;
use crate::registry::types::ModelType;
use crate::request_context::RequestContext;
use crate::worker::protocol::WorkerResponseStatus;
use std::time::Instant;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};
use uuid::Uuid;

/// Terminal gRPC status for an error-shaped worker `SingleResponse`, graded
/// logged via [`err`] exactly once.
///
/// Client-class 4xx and numeric model errors keep the worker-authored message.
/// A non-numeric message from an unexpected or absent origin is a synthesized
/// failure (transport error, worker-gone reason): its detail names internal
/// endpoints or process state, so it is sanitized and logged server-side only.
fn unary_worker_error_status(single: &pb::SingleResponse) -> Status {
    let msg = single
        .status
        .as_ref()
        .map(|s| s.message.clone())
        .unwrap_or_default();
    let origin = single.error_origin.as_deref();
    let http_status = msg.parse::<u16>().ok();
    let client_class = matches!(http_status, Some(status) if (400..500).contains(&status));
    // Unexpected model exceptions and infrastructure failures must not cross
    // the client boundary; the detail stays in the server log. Explicit 4xx
    // stays verbatim regardless of origin (unary HTTP parity).
    if !client_class && matches!(origin, Some("internal") | Some("worker")) {
        return err(sanitized_unary_worker_status(&msg));
    }
    // If Status.message parses as u16, the worker signalled
    // a model-level HTTPException with structured error in data.
    if let Ok(http_status) = msg.parse::<u16>() {
        let data: serde_json::Value =
            serde_json::from_slice(&single.data).unwrap_or(serde_json::json!({}));
        let parsed = try_parse_model_error(&data);
        return match parsed {
            Some(p) => err(model_error_status(
                http_status_to_grpc_code(http_status),
                &p,
            )),
            None => err(Status::new(
                http_status_to_grpc_code(http_status),
                format!("[model_error] {}", msg),
            )),
        };
    }
    // A non-numeric cancellation keeps the deadline shape
    // rather than looking like an internal fault.
    if origin == Some("cancel") {
        return err(Status::deadline_exceeded(msg));
    }
    // An author-declared model failure keeps its message (HTTP parity). An
    // absent or unexpected origin marks a core-synthesized failure (e.g. a
    // ZMQ send error or worker-gone reason) — the same detail the HTTP face
    // withholds, so sanitize it here too.
    if origin == Some("model") {
        err(Status::internal(msg))
    } else {
        err(sanitized_unary_worker_status(&msg))
    }
}

impl GrpcService {
    pub(crate) async fn infer_impl(
        &self,
        request: Request<pb::InferRequest>,
        version_label: &mut String,
        request_id_out: &mut String,
    ) -> Result<Response<pb::InferResponse>, Status> {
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
        let client_ip = cx.client_ip.clone();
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
                // Gate unknown-model probes (see gate_unknown_model_grpc).
                None => self
                    .registry
                    .routing_pick(model_name)
                    .or_else(|| self.registry.active_version(model_name))
                    .ok_or_else(|| {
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

        // Policy checks BEFORE the readiness check — an
        // unauthenticated probe must get Unauthenticated whether the model
        // is missing, not ready, or fine (auth first, then rate limit).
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

        if let Some(capabilities) = self
            .registry
            .get(model_name, Some(&resolved_version))
            .and_then(|mv| mv.capabilities)
        {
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
                    RequestCapability::Unary,
                )
            })
            .map_err(|e| err(app_error_to_grpc_status(&e)))?;
        }

        // Ensemble models have no workers —
        // dispatch through the DAG executor instead of the worker queue,
        // mirroring HTTP `do_infer` (inference.rs). Thin translation layer:
        // proto request → execute_ensemble args; orchestration is not duplicated.
        // Only unary `infer` (batch/stream/bidi intentionally excluded, matching
        // HTTP which also only ensembles in do_infer).
        if let Some(mv) = self.registry.get(model_name, Some(&resolved_version)) {
            if mv.model_type == ModelType::Ensemble {
                // gRPC ensemble — parse JSON into Json variant,
                // fall back to Binary so malformed JSON is no longer silently
                // swallowed as Value::Null (the old unwrap_or behaviour).
                // MIMO: the LSBE-1 container splits into the envelope
                // (declared-inputs ensembles); transport de-framing only.
                let ensemble_input = crate::ensemble::ensemble_payload_from_bytes(
                    &req.data,
                    // Keep the content-type declared in the proto headers
                    // (HTTP parity: Raw(bytes, ct) keeps the declared value);
                    // fall back only when none is declared.
                    // Header names are case-insensitive (proto map holds the
                    // client's spelling) — look up through the shared helper.
                    crate::grpc::payload::header_value(&req.headers, "content-type")
                        .map(str::to_string),
                )
                .map_err(|e| err(app_error_to_grpc_status(&e)))?;
                // Resolve here (grpc_metadata still in scope) and
                // pass to the ensemble cascade.
                let ensemble_deadline = crate::deadline::resolve_from_grpc(
                    grpc_metadata
                        .get(crate::deadline::GRPC_TIMEOUT_HEADER)
                        .and_then(|v| v.to_str().ok()),
                    self.server_timeout.as_secs_f32(),
                );
                // Signature converged — execution-face opts.
                // The dag selector rides the gRPC metadata.
                let opts = crate::ensemble::EnsembleExecOpts {
                    client_ip: client_ip.clone(),
                    deadline_unix_ns: ensemble_deadline.unix_ns,
                    deadline_client_specified: ensemble_deadline.client_specified,
                    decoupled: false,
                    dag_selector: crate::grpc::ensemble_meta::dag_selector_from_grpc(
                        &grpc_metadata,
                    )
                    .map_err(|e| err(app_error_to_grpc_status(&e)))?,
                    // Forwarding context — the gRPC
                    // request metadata and the element's data as received.
                    request_headers: crate::grpc::ensemble_meta::header_pool_from_grpc(
                        &grpc_metadata,
                    ),
                    request_body: Some(req.data.clone()),
                    // JSON must not be re-stated as opaque-binary
                    // media type — `request_content_type` returns None for a
                    // JSON content-type (HTTP `RequestBody::content_type`
                    // parity), so a passthrough step parses it as JSON.
                    request_content_type: crate::grpc::payload::request_content_type(&req.headers),
                };
                let result = crate::ensemble::execute_ensemble(
                    self.app_state.inference_deps(),
                    model_name,
                    &resolved_version,
                    ensemble_input,
                    &request_id,
                    opts,
                )
                .await
                .map_err(|e| err(app_error_to_grpc_status(&e)))?;
                // Egress: Json → serialized bytes (historical path);
                // Binary → raw bytes (CT dropped, gRPC has no media_type field;
                // client must know the model contract, consistent with gRPC
                // unary semantics).
                let (data, meta) = match result {
                    crate::ensemble::EnsembleOutcome::Unary(
                        crate::ensemble::EnsembleValue::Json(v),
                        meta,
                    ) => (
                        bytes::Bytes::from(serde_json::to_vec(&v).unwrap_or_default()),
                        meta,
                    ),
                    // Raw-resident output → original bytes.
                    crate::ensemble::EnsembleOutcome::Unary(
                        crate::ensemble::EnsembleValue::RawJson(raw),
                        meta,
                    ) => (raw.bytes.clone(), meta),
                    crate::ensemble::EnsembleOutcome::Unary(
                        crate::ensemble::EnsembleValue::Binary(b, _ct, ..),
                        meta,
                    ) => (b, meta),
                    // The multi-sink response rides the LSBE-1
                    // container — the binary tail has no InferResponse field.
                    // The head+tail form carries no response metadata.
                    crate::ensemble::EnsembleOutcome::Unary(
                        crate::ensemble::EnsembleValue::Envelope { head, tail },
                        _,
                    ) => (crate::ensemble::encode_lsbe1(&head, &tail), None),
                    crate::ensemble::EnsembleOutcome::Stream(_) => {
                        // A unary endpoint calling a streaming DAG is a
                        // client contract violation — InvalidArgument (parity
                        // with the HTTP 400).
                        return Err(err(app_error_to_grpc_status(
                            &AppError::InvalidRequestBody(
                                "DAG contains a streaming step; use a streaming endpoint"
                                    .to_string(),
                            ),
                        )));
                    }
                };
                // The OUTPUT step's worker response metadata rides
                // the same `InferResponse` fields as the direct path's.
                return Ok(Response::new(pb::InferResponse {
                    data,
                    status: None,
                    metrics: None,
                    headers: meta
                        .as_ref()
                        .map(|m| response_headers_for_grpc(&m.headers))
                        .unwrap_or_default(),
                    status_code: meta.as_ref().map_or(0, |m| i32::from(m.status_code)),
                }));
            }
        }

        // Gateway-side JSON validation (HTTP ApiBody parity). The
        // ensemble branch above is excluded on purpose — gRPC ensemble treats
        // `data` as opaque bytes and keeps that semantic.
        crate::grpc::payload::validate_json_payload(&req.headers, &req.data).map_err(err)?;

        // Envelope hints — logged at debug; consumed by the queue
        // (priority/affinity_key/direct_worker_id).
        let hints = crate::request_context::RequestHints::from_grpc(&req.headers);
        if !hints.is_empty() {
            tracing::debug!(?hints, "envelope hints received");
        }
        // Resolve the per-request deadline from the
        // client's `grpc-timeout` metadata, falling back to `server.timeout`.
        let deadline = crate::deadline::resolve_from_grpc(
            grpc_metadata
                .get(crate::deadline::GRPC_TIMEOUT_HEADER)
                .and_then(|v| v.to_str().ok()),
            self.server_timeout.as_secs_f32(),
        );
        let meta = worker_request_meta(
            "/predict",
            &req.headers,
            &client_ip,
            &request_id,
            req.sequence_id.as_deref(),
            deadline.unix_ns,
            req.data.clone(),
        );

        let uid = format!("grpc-{}-{}", model_name, Uuid::new_v4());

        // Fire InferenceRequest callback
        let req_ctx = crate::callback::InferenceContext {
            model_name: model_name.to_string(),
            version: resolved_version.clone(),
            route: "/predict".to_string(),
            protocol: crate::callback::Protocol::Grpc,
            request_id,
            client_ip,
            elapsed_us: None,
        };
        crate::callback::fire_inference_request(&self.callback_runner, &req_ctx);

        // #1: route unary infer through the unified InferenceQueue — the same
        // path as REST — so gRPC inherits batch aggregation, least-loaded
        // worker selection, outlier ejection, retry, and max_requests
        // recycling, all of which the previous direct client.send() bypassed.
        // (batch_infer and streaming keep their direct path; REST streaming
        // bypasses the queue too, so behavior stays consistent.)
        let start = Instant::now();
        let (response_tx, response_rx) = oneshot::channel();
        // Abort/disconnect drops this future; the token lets the queue skip an
        // item whose response nobody can receive.
        let cancellation = tokio_util::sync::CancellationToken::new();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        let item = crate::inference_queue::QueueItem {
            uid,
            data: meta.payload.clone(),
            meta: Some(std::sync::Arc::new(meta)),
            response_tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: Some(tracing::Span::current()),
            cancellation: Some(cancellation),
            sequence_reservation: None,
        };
        let resp = match self.worker_manager.inference_queue().try_submit(
            model_name,
            &resolved_version,
            item,
        ) {
            Ok(()) => match crate::deadline::remaining(deadline.unix_ns) {
                Some(t) => match tokio::time::timeout(t, response_rx).await {
                    Ok(Ok(resp)) => resp,
                    // Response channel closed (worker crash/recycle) is
                    // "upstream unavailable" — Unavailable + retry-after,
                    // matching the HTTP 502 mapping (was Internal, which
                    // clients treat as a non-retryable server bug).
                    Ok(Err(_)) => {
                        return Err(err(with_retry_after(
                            Status::unavailable("response channel closed"),
                            1,
                        )));
                    }
                    Err(_) => {
                        return Err(err(Status::deadline_exceeded(format!(
                            "inference timed out after {:.1}s",
                            t.as_secs_f64()
                        ))));
                    }
                },
                // No deadline (no client spec AND server.timeout<=0): unbounded.
                None => match response_rx.await {
                    Ok(resp) => resp,
                    Err(_) => {
                        return Err(err(with_retry_after(
                            Status::unavailable("response channel closed"),
                            1,
                        )));
                    }
                },
            },
            Err(crate::inference_queue::QueueError::Full) => {
                // Queue full / overload → Unavailable (a 5xx) + retry-after
                // (matching HTTP Retry-After); ResourceExhausted is reserved
                // for rate limiting.
                return Err(err(with_retry_after(
                    Status::unavailable(format!(
                        "queue full for {} {}",
                        model_name, resolved_version
                    )),
                    1,
                )));
            }
            Err(crate::inference_queue::QueueError::InvalidWorker { detail: msg }) => {
                // Direct mode: an x-lite-worker-id that is missing or already
                // ejected → InvalidArgument (matching HTTP 400; client errors
                // must not surface as 5xx).
                return Err(err(Status::invalid_argument(msg)));
            }
            Err(crate::inference_queue::QueueError::NoLiveWorkers { detail: msg }) => {
                // Crash-death gate: every worker process has exited →
                // Unavailable (matching HTTP 503 fail-fast).
                return Err(err(with_retry_after(Status::unavailable(msg), 1)));
            }
            Err(_) => {
                return Err(err(Status::unavailable(format!(
                    "queue not available for {} {}",
                    model_name, resolved_version
                ))));
            }
        };

        // Record worker-reported metrics (HTTP parity). The metrics field
        // rides on the top-level Response (proto field 40); infer carries it on
        // the InferResponse but never recorded it before.
        crate::metrics::prometheus::record_worker_metrics(
            model_name,
            &resolved_version,
            resp.metrics.as_ref(),
        );

        match resp.payload {
            Some(pb::response::Payload::Single(single)) => {
                let grpc_status = single.status.as_ref().map(|s| pb::Status {
                    code: s.code.clone(),
                    message: s.message.clone(),
                });
                let code = WorkerResponseStatus::from_status(single.status.as_ref());
                match code {
                    WorkerResponseStatus::Error => Err(unary_worker_error_status(&single)),
                    _ => {
                        // The worker's response metadata rides the
                        // InferResponse fields — the ONE channel, shared with
                        // the ensemble egress (previously this was injected as
                        // response metadata instead, so the two paths carried
                        // the same data in different places).
                        // The success payload is rendered through the native
                        // codec and the gRPC adapter; the envelope-only
                        // status/metrics facts pass through unchanged.
                        let status_code = single.status_code;
                        let output = InferOutput {
                            meta: EnvelopeMeta {
                                protocol: ClientProtocol::Native,
                                path: "/predict".to_string(),
                                ..EnvelopeMeta::default()
                            },
                            status: u16::try_from(status_code)
                                .ok()
                                .filter(|status| http::StatusCode::from_u16(*status).is_ok())
                                .unwrap_or(200),
                            headers: ProtocolHeaders::new(
                                single
                                    .headers
                                    .iter()
                                    .map(|(name, value)| (name.clone(), value.clone())),
                            ),
                            media_type: None,
                            payload: OutputPayload::Native(OutputBody::Bytes {
                                bytes: single.data,
                                content_type: None,
                            }),
                        };
                        let codec = self
                            .app_state
                            .protocols
                            .get(ClientProtocol::Native)
                            .unwrap_or(&crate::protocol::native::NATIVE_CODEC);
                        let response =
                            Response::new(crate::grpc::protocol_adapter::infer_response(
                                codec.encode(output),
                                grpc_status,
                                resp.metrics,
                                status_code,
                            ));

                        // Fire InferenceResponse callback
                        crate::callback::fire_inference_response(
                            &self.callback_runner,
                            &req_ctx,
                            start,
                        );

                        Ok(response)
                    }
                }
            }
            _ => Err(err(Status::internal("unexpected response type"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::state::AppState;
    use crate::callback::CallbackRunner;
    use crate::config::ModelConfig;
    use crate::grpc::{GrpcServiceDeps, LiteServer};
    use crate::inference_queue::{InferenceQueue, OutlierState};
    use crate::rate_limit::RateLimiter;
    use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
    use crate::registry::ModelRegistry;
    use crate::transport::zmq::WorkerZmqClient;
    use crate::worker::WorkerManager;
    use bytes::Bytes;
    use std::sync::Arc;
    use std::time::Duration;

    fn timeout_test_endpoint(tag: &str) -> String {
        #[cfg(unix)]
        {
            format!(
                "ipc://{}",
                std::env::temp_dir()
                    .join(format!("infer-timeout-{}-{}.sock", tag, std::process::id()))
                    .display()
            )
        }
        #[cfg(not(unix))]
        {
            format!("tcp://127.0.0.1:{}", 37000 + std::process::id() % 1000)
        }
    }

    /// GrpcService with one ready model whose single worker accepts unary
    /// requests and never replies, so the queue's request_timeout is the
    /// only bound that can fire.
    async fn timeout_service(model: &str, endpoint: String) -> GrpcService {
        let cb = Arc::new(CallbackRunner::new());
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            queue.clone(),
            "warn".to_string(),
            cb.clone(),
        ));
        let config = ModelConfig {
            request_timeout: 0.2,
            max_retries: 0,
            ..Default::default()
        };
        registry
            .register(
                model,
                "1",
                config.clone(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        registry
            .set_workers(
                model,
                "1",
                vec![WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: None,
                    status: WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        registry.activate_version(model, "1").unwrap();

        std::thread::spawn({
            let endpoint = endpoint.clone();
            move || {
                let ctx = zmq::Context::new();
                let s = ctx.socket(zmq::PAIR).expect("worker socket");
                s.connect(&endpoint).expect("worker connect");
                let _ = s.set_rcvtimeo(8000);
                while s.recv_bytes(0).is_ok() {}
            }
        });
        let outlier = Arc::new(OutlierState::new(1));
        let client: Arc<WorkerZmqClient> = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(model, "1", &config, vec![], vec![client], outlier, None);

        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            queue,
            crate::config::Config::default(),
            std::path::PathBuf::new(),
            cb,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(RateLimiter::default()),
        ));
        GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: app_state.callback_runner.clone(),
            shutdown_state: app_state.shutdown_state.clone(),
            server_timeout: Duration::ZERO, // no server fallback deadline
            rate_limiter: app_state.rate_limiter.clone(),
            decoupled_idle_timeout: None,
            app_state,
            trusted: Arc::new(Vec::new()),
        })
    }

    /// Final-state regression for the queue's synthesized timeout error:
    /// after retries are exhausted the engine fails the item with the
    /// structured 504 single (Error status + numeric message). This face
    /// must answer `DeadlineExceeded` — matching the documented
    /// budget-exhausted mapping — not OK with an empty payload. Before the
    /// structured single, the bare "Timeout" status was
    /// `WorkerResponseStatus::Unknown` and fell into the success branch
    /// below, returning OK.
    /// An unexpected model exception (`origin = internal`) must not reach a
    /// unary gRPC client as raw exception text; it is the same static
    /// WorkerCrashed status streaming returns, with the detail only in the log.
    #[tokio::test]
    async fn infer_internal_worker_error_is_sanitized() {
        use crate::grpc::request_metrics_tests::{infer_request, ready_service_with_worker};
        use crate::grpc::test_workers::{metric_test_endpoint, spawn_error_worker};
        use crate::grpc::LiteServer;

        let model = "infer_internal_err";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_error_worker(endpoint.clone(), "internal");
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let status = service
            .infer(infer_request(model, "1"))
            .await
            .expect_err("an internal worker failure must surface as an error");
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(
            !status.message().contains("secret detail"),
            "internal detail must stay server-side, got {:?}",
            status.message()
        );
        assert_eq!(status.message(), "service temporarily unavailable");
    }

    #[tokio::test]
    async fn infer_worker_timeout_is_deadline_exceeded_not_ok() {
        let model = "infer_tout";
        let endpoint = timeout_test_endpoint(model);
        let service = timeout_service(model, endpoint).await;
        // Let the PAIR connect establish.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .infer(Request::new(pb::InferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: std::collections::HashMap::new(),
                sequence_id: None,
            }))
            .await;

        let status = resp.expect_err(
            "an exhausted worker request timeout must not return OK with an empty payload",
        );
        assert_eq!(
            status.code(),
            tonic::Code::DeadlineExceeded,
            "budget exhausted while waiting on the worker → DeadlineExceeded, got {status:?}"
        );
    }

    fn error_single(
        message: &str,
        origin: Option<&str>,
        data: &'static [u8],
    ) -> pb::SingleResponse {
        pb::SingleResponse {
            error_origin: origin.map(str::to_string),
            data: Bytes::from_static(data),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: message.to_string(),
            }),
            ..Default::default()
        }
    }

    /// A synthesized failure (transport error) has no worker origin, so it
    /// used to fall through to `Status::internal(msg)` and echo the ZMQ
    /// endpoint. It must become the static public message with the detail
    /// logged server-side instead.
    #[test]
    fn absent_origin_transport_error_is_sanitized() {
        let single = error_single(
            "ZMQ send: connection refused at tcp://127.0.0.1:5555",
            None,
            b"{}",
        );
        let status = unary_worker_error_status(&single);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "service temporarily unavailable");
        assert!(!status.message().contains("ZMQ"));
        assert!(!status.message().contains("127.0.0.1"));
    }

    /// Numeric 4xx model errors are client-class and keep their authored
    /// message.
    #[test]
    fn numeric_4xx_model_error_is_preserved() {
        let single = error_single(
            "400",
            None,
            br#"{"error":{"type":"invalid_request_error","message":"bad input"}}"#,
        );
        let status = unary_worker_error_status(&single);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "[invalid_request_error] bad input");
    }

    /// A non-numeric cancellation keeps the deadline shape rather than being
    /// sanitized into an internal fault.
    #[test]
    fn non_numeric_cancel_keeps_deadline_status() {
        let single = error_single("client cancelled", Some("cancel"), b"{}");
        let status = unary_worker_error_status(&single);
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(status.message(), "client cancelled");
    }
}
