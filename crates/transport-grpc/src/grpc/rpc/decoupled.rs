//! Decoupled infer RPC: a stream whose channel the
//! MODEL controls — predict_decoupled returns before close(), the worker
//! pushes N async chunks, ending with sender.close(). Thin translation layer
//! resolve → auth → rate-limit → open a decoupled stream → forward
//! chunks; only the idle-timeout wrapper and the DecoupledResponse mapping
//! differ from stream_infer.

use super::worker_request_meta;
use crate::grpc::auth::{
    enforce_auth_grpc, enforce_grpc_rate_limit, gate_unknown_model_grpc, require_model_version_grpc,
};
use crate::grpc::canary::canary_pin;
use crate::grpc::error::{
    app_error_to_grpc_status, err, grpc_code_to_status_family, stream_error_status,
};
use crate::grpc::interceptor;
use crate::grpc::GrpcService;
use crate::proto::liteserver as pb;
use crate::request_context::RequestContext;
use crate::streaming;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::Instrument;

impl GrpcService {
    pub(crate) async fn decoupled_infer_impl(
        &self,
        request: Request<pb::DecoupledInferRequest>,
        version_label: &mut String,
        request_id_out: &mut String,
        start: Instant,
        span: tracing::Span,
        admission: crate::admission::AdmissionGuard,
    ) -> Result<Response<ReceiverStream<Result<pb::DecoupledResponse, Status>>>, Status> {
        // DecoupledInfer = a stream whose channel the MODEL controls —
        // predict_decoupled returns before close(), the worker pushes N async
        // chunks, ending with sender.close(). Reuses the ZMQ stream mechanism
        // with StreamOpen.decoupled=true; the only new logic vs stream_infer is
        // the idle-timeout wrapper and the DecoupledResponse mapping. Thin
        // translation layer: resolve → auth → rate-limit → open a decoupled
        // stream → forward chunks.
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
        // The ensemble-contract rejection rides along: it is a client-contract
        // error, independent of readiness.
        let mv = require_model_version_grpc(
            &self.registry,
            &grpc_metadata,
            &req.headers,
            model_name,
            &resolved_version,
        )?;
        // The policy gates run BEFORE the model-type check — an
        // unauthenticated probe must not learn that a model is an
        // ensemble, and the rate-limit bucket is consulted for every
        // request (unary `infer` parity).
        enforce_auth_grpc(mv.policies.auth.as_ref(), &grpc_metadata, &req.headers)?;
        enforce_grpc_rate_limit(
            &self.rate_limiter,
            mv.policies.rate_limit.as_ref(),
            model_name,
            &client_ip,
        )?;
        // An ensemble has no workers — DecoupledInfer has no
        // ensemble branch (the target matrix does not list it), so
        // fail with the friendly InvalidArgument instead of falling
        // through to the misleading "no workers available".
        if mv.model_type == crate::registry::types::ModelType::Ensemble {
            return Err(err(Status::invalid_argument(format!(
                "model {model_name} is an ensemble — DecoupledInfer is not \
                 supported for ensembles; use StreamInfer or BidiStream"
            ))));
        }

        if !self.registry.is_ready(model_name, Some(&resolved_version)) {
            return Err(err(Status::unavailable(format!(
                "{} version {} is not ready",
                model_name, resolved_version
            ))));
        }

        // Gateway-side JSON validation (HTTP ApiBody parity) —
        // malformed JSON under a JSON content-type is rejected before a
        // worker stream is opened; raw content-types pass through opaque.
        crate::grpc::payload::validate_json_payload(&req.headers, &req.data).map_err(err)?;

        // Carry to worker; the always-on decoupled idle
        // reclaim stays, with an overall deadline layered on when the CLIENT
        // specifies one.
        let deadline = crate::deadline::resolve_from_grpc(
            grpc_metadata
                .get(crate::deadline::GRPC_TIMEOUT_HEADER)
                .and_then(|v| v.to_str().ok()),
            self.server_timeout.as_secs_f32(),
        );
        // Only a client-specified deadline rides the stream
        // meta — no server.timeout fallback truncation.
        let meta = worker_request_meta(
            "/predict",
            &req.headers,
            &client_ip,
            &request_id,
            req.sequence_id.as_deref(),
            deadline.stream_meta_unix_ns(),
            req.data.clone(),
        );
        let stream_id = crate::streaming::generated_stream_id("grpc-decoupled");
        // Record stream_id; the forwarding spawn runs inside the span (one span
        // covers the whole stream).
        span.record("stream_id", stream_id.as_str());
        span.record("attempt", 0u32);

        let clients = self
            .worker_manager
            .get_zmq_clients(model_name, &resolved_version)
            .await
            .ok_or_else(|| err(Status::unavailable("no workers available")))?;
        if clients.is_empty() {
            return Err(err(Status::unavailable("no workers available")));
        }

        // Shared streaming worker pick (hints: x-lite-worker-id pin >
        // sequence_id stickiness > x-lite-affinity-key rendezvous >
        // skip-ejected/random). A bad pin → InvalidArgument.
        let outlier = self
            .worker_manager
            .outlier_state(model_name.as_str(), &resolved_version)
            .await;
        let seq_registry = self.app_state.inference_queue.sequence_registry();
        let worker_id = crate::worker::pick_streaming_worker(
            &meta,
            clients.len(),
            outlier.as_deref(),
            seq_registry,
            model_name,
            &resolved_version,
        )
        .map_err(|e| match e {
            crate::worker::PickError::InvalidPin { detail: msg } => {
                err(Status::invalid_argument(msg))
            }
            crate::worker::PickError::NoLiveWorkers { detail: msg } => {
                err(crate::grpc::with_retry_after(Status::unavailable(msg), 1))
            }
            crate::worker::PickError::WorkerRecycling { detail: msg } => {
                err(crate::grpc::with_retry_after(Status::unavailable(msg), 1))
            }
            // PickError is #[non_exhaustive]; a future variant fails closed
            // as Internal until this mapping learns it.
            _ => err(Status::internal("worker pick failed")),
        })?;
        // Stream concurrency cap — rejected pre-open (ResourceExhausted).
        let permit = self
            .app_state
            .inference_queue
            .try_acquire_stream_permit(model_name, &resolved_version)
            .map_err(|e| err(Status::resource_exhausted(e.to_string())))?;
        // Count the in-flight stream on its slot; the guard moves
        // into the forward task below (see the guard's doc).
        let inflight_guard = outlier
            .map(|o| crate::streaming::StreamInflightGuard::new(o, worker_id).with_permit(permit));
        let client = clients[worker_id].clone();
        crate::metrics::prometheus::record_worker_inference(
            model_name,
            &resolved_version,
            worker_id,
            1,
        );

        // decoupled=true → the worker keeps the channel open after
        // predict_decoupled returns (model-controlled lifetime).
        let open_req = streaming::build_stream_open(stream_id.clone(), req.data, Some(meta), true);

        let mut chunk_rx = client
            .send_stream(open_req, stream_id.clone())
            .await
            .map_err(|e| {
                // The transport error's Display carries the internal ZMQ
                // endpoint — log it, return the sanitized Status.
                tracing::warn!(error = %e, "worker decoupled stream open failed");
                err(app_error_to_grpc_status(&e))
            })?;
        // Count the stream toward the slot's max_requests budget.
        self.app_state.inference_queue.record_stream_served(
            model_name,
            &resolved_version,
            worker_id,
        );
        span.record("worker_id", worker_id as i64);

        // Fire InferenceRequest once the worker stream opened (streaming
        // bypasses the queue) and arm the response callback. `self` is not
        // captured by the spawn, so clone the runner here (unary parity).
        let cb_runner = self.callback_runner.clone();
        let req_ctx = crate::callback::InferenceContext {
            model_name: model_name.to_string(),
            version: resolved_version.clone(),
            route: "/predict".to_string(),
            protocol: crate::callback::Protocol::Grpc,
            request_id: request_id.clone(),
            client_ip: client_ip.clone(),
            elapsed_us: None,
        };
        crate::callback::fire_inference_request(&cb_runner, &req_ctx);

        // Per-stream channel depth is operator-tunable (default 64).
        let (tx, rx) = mpsc::channel(self.app_state.config.server.stream_channel_size.max(1));
        let cancel_client = client.clone();

        let stream_metrics = self.streaming_metrics;
        let metrics_model = model_name.to_string();
        let metrics_version = resolved_version.clone();
        if stream_metrics {
            crate::metrics::prometheus::record_stream_open(
                &metrics_model,
                &metrics_version,
                "grpc",
                &stream_id,
                true,
            );
        }

        // Always-on decoupled idle reclaim, plus an overall
        // deadline layered on only when the CLIENT specified one.
        let stream_idle = self.decoupled_idle_timeout;
        let stream_deadline = if deadline.client_specified {
            crate::deadline::to_instant(deadline.unix_ns)
        } else {
            None
        };
        // Time-to-first-chunk budget (None = disabled). Armed at the stream
        // open and dropped once the first frame arrives.
        let stream_first_chunk_timeout = crate::deadline::idle_budget(
            self.app_state.config.server.stream_first_chunk_timeout_secs,
        );
        // Panic handling — the forward task is a DETACHED spawn; without
        // catch_forward_panic a body panic becomes a clean client EOF, loses
        // the Panic terminal metric, and never cancels the worker stream.
        // Mirrors grpc_stream's wrapper.
        let panic_model = metrics_model.clone();
        let panic_version = metrics_version.clone();
        let panic_stream_id = stream_id.clone();
        let panic_cancel_client = cancel_client.clone();
        let panic_start = start;
        tokio::spawn(async move {
            crate::streaming::catch_forward_panic("grpc_decoupled", async move {
            // Per-slot in-flight stream count, held for the stream's
            // lifetime; dropped when this forward task ends (any exit).
            let _inflight_guard = inflight_guard;
            // The admission slot is held for the stream's
            // lifetime (the wrapper acquired it before open; early open
            // failures dropped it back).
            let _admission_guard = admission;
            let open_time = std::time::Instant::now();
            let mut first_chunk = true;
            let mut last_chunk_time = open_time;
            let mut first_chunk_deadline = stream_first_chunk_timeout.map(|d| open_time + d);
            // Record the overall duration once at close; mid-stream worker
            // errors are recorded by their status family.
            let mut stream_family = "2xx";
            // Terminal-reason enum: each break point only sets `reason`; the tail
            // record_stream_terminal consumes it uniformly (a single source for
            // family/cancelled; an Error frame's family is overridden by the gRPC code).
            let reason;
            // Per-stream output bytes (Σ chunk.data.len()), reported once at close.
            let mut output_bytes: u64 = 0;
            // Per-stream chunk count (a close-time log field, reported once at close, not a metric).
            let mut chunks: u64 = 0;
            // TPOT inputs: TTFT is known at the first chunk, the exact output
            // token count only at the worker's Done frame.
            let mut ttft_secs: Option<f64> = None;
            let mut output_tokens: Option<u64> = None;
            // Route-level RED status; terminal branches override it from "OK".
            let mut route_code = "OK";

            loop {
                let chunk = match tokio::select! {
                    biased;
                    // The response body was dropped (client disconnected).
                    // Notice it immediately instead of on the next chunk send
                    // or the idle budget: a silent worker would otherwise park
                    // this forwarder in recv_chunk, pinning the admission
                    // slot, in-flight guard, and worker stream until a bound
                    // fires — never when idle reclaim is disabled.
                    _ = tx.closed() => {
                        reason = crate::metrics::prometheus::StreamCloseReason::Cancel;
                        route_code = "CANCELLED";
                        break;
                    }
                    received = streaming::recv_chunk(
                        &mut chunk_rx,
                        stream_deadline,
                        stream_idle,
                        first_chunk_deadline,
                    ) => received,
                } {
                    Ok(Some(c)) => {
                        // The first frame arrived; the first-chunk bound no
                        // longer applies.
                        first_chunk_deadline = None;
                        c
                    }
                    Ok(None) => {
                        // The actor dropped the route (worker died
                        // mid-stream) — terminal: end with an Err(Status)
                        // item so a killed worker is distinguishable from
                        // the worker's normal EOF.
                        reason = crate::metrics::prometheus::StreamCloseReason::WorkerEof;
                        stream_family = "5xx";
                        route_code = "UNAVAILABLE";
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Err(err(Status::unavailable("worker exited mid-stream")))),
                        )
                        .await;
                        crate::callback::fire_inference_response(&cb_runner, &req_ctx, start);
                        break;
                    }
                    Err(elapsed) => {
                        tracing::warn!(
                            ?elapsed, stream_id = %stream_id,
                            "decoupled stream closed: deadline/idle elapsed"
                        );
                        stream_family = "5xx";
                        route_code = "DEADLINE_EXCEEDED";
                        // A mid-stream reclaim — deadline OR
                        // idle — is terminal for the client: end with an
                        // Err(Status) item so truncated output is
                        // distinguishable from the worker's normal EOF
                        // (gRPC stream.rs already does this for deadline).
                        let status = match elapsed {
                            streaming::RecvElapsed::Deadline => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Deadline;
                                Status::deadline_exceeded("stream closed: deadline exceeded")
                            }
                            streaming::RecvElapsed::Idle => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Idle;
                                Status::deadline_exceeded("stream closed: idle timeout")
                            }
                            streaming::RecvElapsed::FirstChunk => {
                                reason = crate::metrics::prometheus::StreamCloseReason::FirstChunk;
                                Status::deadline_exceeded("stream closed: first chunk timed out")
                            }
                        };
                        // Bounded terminal send — see TERMINAL_SEND_TIMEOUT.
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Err(err(status))),
                        )
                        .await;
                        crate::callback::fire_inference_response(&cb_runner, &req_ctx, start);
                        break;
                    }
                };
                match chunk.payload {
                    Some(pb::stream_response::Payload::Chunk(ref c)) => {
                        output_bytes += c.data.len() as u64;
                        chunks += 1;
                        if stream_metrics {
                            if first_chunk {
                                let ttft = open_time.elapsed().as_secs_f64();
                                ttft_secs = Some(ttft);
                                crate::metrics::prometheus::record_stream_ttft(&metrics_model, &metrics_version, "grpc", ttft);
                                first_chunk = false;
                            } else {
                                crate::metrics::prometheus::record_stream_tbt(&metrics_model, &metrics_version, "grpc", last_chunk_time.elapsed().as_secs_f64());
                            }
                            last_chunk_time = std::time::Instant::now();
                            crate::metrics::prometheus::record_stream_chunk(&metrics_model, &metrics_version, "grpc");
                        }
                        let resp = pb::DecoupledResponse { data: c.data.clone(), is_final: false };
                        // Deadline + idle-bounded
                        // send — a stopped reader must not pin the stream
                        // past the armed deadline nor defeat the recv-side
                        // idle reclaim (see streaming::send_bounded).
                        match streaming::send_bounded(stream_deadline, stream_idle, tx.send(Ok(resp))).await {
                            streaming::SendOutcome::Sent(Ok(())) => {}
                            streaming::SendOutcome::Sent(Err(_)) => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Cancel;
                                route_code = "CANCELLED";
                                break; // client disconnect
                            }
                            streaming::SendOutcome::Deadline => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Deadline;
                                route_code = "DEADLINE_EXCEEDED";
                                // A send-side reclaim truncates the stream
                                // while the client is still attached; end
                                // with an Err so it is not a clean EOF.
                                let _ = tokio::time::timeout(
                                    streaming::TERMINAL_SEND_TIMEOUT,
                                    tx.send(Err(err(Status::deadline_exceeded(
                                        "stream closed: deadline exceeded",
                                    )))),
                                )
                                .await;
                                break;
                            }
                            streaming::SendOutcome::Idle => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Idle;
                                route_code = "DEADLINE_EXCEEDED";
                                let _ = tokio::time::timeout(
                                    streaming::TERMINAL_SEND_TIMEOUT,
                                    tx.send(Err(err(Status::deadline_exceeded(
                                        "stream closed: idle timeout",
                                    )))),
                                )
                                .await;
                                break;
                            }
                        }
                    }
                    Some(pb::stream_response::Payload::Error(ref e)) => {
                        reason = crate::metrics::prometheus::StreamCloseReason::Error;
                        let grpc_err = stream_error_status(&e.message);
                        stream_family = grpc_code_to_status_family(grpc_err.code());
                        route_code = crate::grpc::error::grpc_code_label(grpc_err.code());
                        // Bounded terminal send — see TERMINAL_SEND_TIMEOUT.
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Err(grpc_err)),
                        )
                        .await;
                        crate::callback::fire_inference_response(&cb_runner, &req_ctx, start);
                        break;
                    }
                    Some(pb::stream_response::Payload::Done(done)) => {
                        reason = crate::metrics::prometheus::StreamCloseReason::Done;
                        // Record worker-reported metrics (HTTP parity).
                        crate::metrics::prometheus::record_worker_metrics(
                            &metrics_model,
                            &metrics_version,
                            done.metrics.as_ref(),
                        );
                        output_tokens = done
                            .metrics
                            .as_ref()
                            .and_then(|m| m.output_tokens)
                            .filter(|n| *n > 0)
                            .map(|n| n as u64);
                        // Model called sender.close(): emit the terminal is_final
                        // frame, then end the gRPC stream.
                        // Bounded terminal send — see TERMINAL_SEND_TIMEOUT.
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Ok(pb::DecoupledResponse { data: Default::default(), is_final: true })),
                        )
                        .await;
                        // Terminal frame → InferenceResponse.
                        crate::callback::fire_inference_response(&cb_runner, &req_ctx, start);
                        break;
                    }
                    _ => {}
                }
            }
            // Terminal close-out: record_request_end unconditionally, plus gated
            // cancelled/errors/duration/bytes/close.
            crate::metrics::prometheus::record_stream_terminal(
                &metrics_model,
                &metrics_version,
                "grpc",
                "grpc_decoupled",
                start,
                stream_family,
                reason,
                stream_metrics,
                output_bytes,
                chunks,
                ttft_secs,
                output_tokens,
            );
            crate::metrics::prometheus::record_grpc_route(
                "DecoupledInfer",
                route_code,
                start.elapsed().as_secs_f64(),
            );
            // Cleanup: cancel the worker. send_raw = fire-and-forget: a
            // stream-cancel gets no unary reply, so this avoids the phantom
            // 300s await of send() (matching the HTTP stream.rs cancel path).
            let cancel_req = streaming::build_stream_cancel(stream_id);
            let _ = cancel_client.send_raw(cancel_req).await;
            }, move || async move {
                // Panic arm: record the Panic terminal + cancel the worker
                // stream (the decoupled model's async generator otherwise
                // pushes into a dead channel until IT decides to close).
                crate::metrics::prometheus::record_stream_terminal(
                    &panic_model,
                    &panic_version,
                    "grpc",
                    "grpc_decoupled",
                    panic_start,
                    crate::metrics::prometheus::StreamCloseReason::Panic.status_family(),
                    crate::metrics::prometheus::StreamCloseReason::Panic,
                    stream_metrics,
                    0,
                    0,
                    None,
                    None,
                );
                crate::metrics::prometheus::record_grpc_route(
                    "DecoupledInfer",
                    "INTERNAL",
                    panic_start.elapsed().as_secs_f64(),
                );
                let cancel_req = streaming::build_stream_cancel(panic_stream_id);
                let _ = panic_cancel_client.send_raw(cancel_req).await;
            })
            .await
        }
        .instrument(span));

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::state::AppState;
    use crate::callback::CallbackRunner;
    use crate::config::ModelConfig;
    use crate::grpc::GrpcServiceDeps;
    use crate::inference_queue::InferenceQueue;
    use crate::rate_limit::RateLimiter;
    use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
    use crate::registry::ModelRegistry;
    use crate::transport::zmq::WorkerZmqClient;
    use crate::worker::WorkerManager;
    use bytes::Bytes;
    use futures::StreamExt;
    use prost::Message;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    fn test_endpoint(tag: &str) -> String {
        #[cfg(unix)]
        {
            format!(
                "ipc://{}",
                std::env::temp_dir()
                    .join(format!("decoupled-f11-{}-{}.sock", tag, std::process::id()))
                    .display()
            )
        }
        #[cfg(not(unix))]
        {
            format!("tcp://127.0.0.1:{}", 36000 + std::process::id() % 1000)
        }
    }

    /// PAIR worker: Open → `chunks` Chunk frames, then stall (no Done /
    /// close). One chunk leaves the forwarder waiting in recv_chunk; a burst
    /// fills the bounded outbound channel so an absent reader blocks the
    /// forwarder's send instead.
    fn spawn_stall_chunk_worker(endpoint: String, chunks: usize) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(8000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    let _ = s.send(
                        pb::Response {
                            uid: req.uid,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        0,
                    );
                    continue;
                };
                if !matches!(st.action, Some(pb::stream_request::Action::Open(_))) {
                    continue;
                }
                let chunk = pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(pb::stream_response::Payload::Chunk(
                            pb::StreamChunkResponse {
                                data: Bytes::from_static(b"{}"),
                                is_final: false,
                            },
                        )),
                    })),
                    ..Default::default()
                };
                for _ in 0..chunks {
                    let _ = s.send(chunk.encode_to_vec(), 0);
                }
                // STALL: no Done / Error — only a reclaim can end the stream.
            }
        })
    }

    /// GrpcService with one ready model backed by the stall worker.
    async fn make_service(
        model: &str,
        endpoint: String,
        chunks: usize,
    ) -> (GrpcService, std::thread::JoinHandle<()>) {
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
        registry
            .register(
                model,
                "1",
                ModelConfig::default(),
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

        let worker = spawn_stall_chunk_worker(endpoint.clone(), chunks);
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        wm.insert_zmq_clients_for_test(model, "1", vec![client])
            .await;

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
        let svc = GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: app_state.callback_runner.clone(),
            shutdown_state: app_state.shutdown_state.clone(),
            server_timeout: Duration::ZERO, // no server fallback deadline
            rate_limiter: app_state.rate_limiter.clone(),
            decoupled_idle_timeout: None, // only the client deadline may fire
            app_state,
            trusted: Arc::new(Vec::new()),
        });
        (svc, worker)
    }

    // ===== =============================
    // When the client deadline fires mid-stream, the decoupled stream must
    // end with an Err(Status) item — the gRPC stream forwarder already does
    // this (crates/transport-grpc/src/grpc/rpc/stream.rs sends Err(deadline_exceeded)),
    // the decoupled forwarder breaks silently instead (the Err(elapsed) arm
    // at decoupled.rs:240-255). FAILS on current code: the client observes a
    // clean end-of-stream indistinguishable from the worker's normal EOF.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_f11_decoupled_deadline_must_send_err_frame() {
        let model = "dec_f11";
        let endpoint = test_endpoint(model);
        let (svc, _worker) = make_service(model, endpoint, 1).await;
        // Let the client actor bind and the worker connect (ZMQ handshake).
        tokio::time::sleep(Duration::from_millis(200)).await;

        let mut request = Request::new(pb::DecoupledInferRequest {
            model_name: model.to_string(),
            version: String::new(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),
            sequence_id: None,
        });
        // Client deadline: 500 ms. The worker stalls after one chunk, so the
        // forwarder's recv_chunk must trip the overall deadline.
        request
            .metadata_mut()
            .insert("grpc-timeout", "500m".parse().unwrap());

        let mut version_label = String::new();
        let mut request_id_out = String::new();
        let resp = svc
            .decoupled_infer_impl(
                request,
                &mut version_label,
                &mut request_id_out,
                std::time::Instant::now(),
                tracing::Span::current(),
                // No-op guard (cap 0) — the test drives the impl directly,
                // bypassing the wrapper's acquire.
                crate::admission::AdmissionCounter::new(0)
                    .try_acquire()
                    .expect("cap 0 always admits"),
            )
            .await
            .expect("decoupled stream must open");

        let mut stream = resp.into_inner();
        let mut items: Vec<Result<pb::DecoupledResponse, Status>> = Vec::new();
        while let Ok(Some(item)) = tokio::time::timeout(Duration::from_secs(4), stream.next()).await
        {
            items.push(item);
        }
        assert!(
            items.iter().any(|i| i.is_err()),
            "a mid-stream client-deadline expiry must end the \
             decoupled stream with an Err(Status) item; the current \
             Err(elapsed) arm only breaks, so the client sees a clean \
             end-of-stream indistinguishable from the worker's normal EOF \
             (gRPC stream.rs:316-321 already sends Err(deadline_exceeded)). \
             items: {items:?}"
        );
    }

    /// A client that stops draining the response stream blocks the
    /// forwarder's bounded send; the send-side idle must end the stream with
    /// an Err(Status) item rather than a dropped sender (clean EOF).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_send_idle_decoupled_must_send_err_frame() {
        let model = "dec_send_idle";
        let endpoint = test_endpoint(model);
        // More chunks than the outbound channel depth, so the forwarder
        // blocks behind the absent reader.
        let (mut svc, _worker) = make_service(model, endpoint, 200).await;
        svc.decoupled_idle_timeout = Some(Duration::from_millis(100));
        tokio::time::sleep(Duration::from_millis(200)).await;

        // No grpc-timeout: only the send-side idle can fire.
        let request = Request::new(pb::DecoupledInferRequest {
            model_name: model.to_string(),
            version: String::new(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),
            sequence_id: None,
        });
        let mut version_label = String::new();
        let mut request_id_out = String::new();
        let resp = svc
            .decoupled_infer_impl(
                request,
                &mut version_label,
                &mut request_id_out,
                std::time::Instant::now(),
                tracing::Span::current(),
                crate::admission::AdmissionCounter::new(0)
                    .try_acquire()
                    .expect("cap 0 always admits"),
            )
            .await
            .expect("decoupled stream must open");

        let mut stream = resp.into_inner();
        // Absent reader: fill the bounded outbound channel so the forwarder
        // blocks in its send; the idle bound then fires on the send side.
        tokio::time::sleep(Duration::from_millis(300)).await;

        let mut items: Vec<Result<pb::DecoupledResponse, Status>> = Vec::new();
        while let Ok(Some(item)) = tokio::time::timeout(Duration::from_secs(4), stream.next()).await
        {
            items.push(item);
        }
        let ok_chunks = items.iter().filter(|item| item.is_ok()).count();
        assert!(
            ok_chunks >= 8,
            "worker chunks should have filled the outbound channel first: {items:?}"
        );
        let last = items.last().expect("stream should yield items");
        let status = match last {
            Err(status) => status,
            Ok(_) => panic!("send-side idle must end with Err(Status): {items:?}"),
        };
        assert_eq!(
            status.code(),
            tonic::Code::DeadlineExceeded,
            "items: {items:?}"
        );
        assert!(
            status.message().contains("stream closed: idle timeout"),
            "items: {items:?}"
        );
    }

    // ===== (leak): transport errors must not reach the client ============

    /// GrpcService with one ready model whose single worker client is bound to
    /// an UNBINDABLE endpoint — the actor records a fatal
    /// `AppError::Transport("Failed to bind ZMQ PAIR to <endpoint>: ...")` and
    /// every send fails fast with it.
    async fn make_service_broken_worker(model: &str, endpoint: String) -> GrpcService {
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
        registry
            .register(
                model,
                "1",
                ModelConfig::default(),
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

        // Let the actor attempt (and fail) the bind so `fatal_err()` is set.
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        tokio::time::sleep(Duration::from_millis(200)).await;
        wm.insert_zmq_clients_for_test(model, "1", vec![client])
            .await;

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
            server_timeout: Duration::ZERO,
            rate_limiter: app_state.rate_limiter.clone(),
            decoupled_idle_timeout: None,
            app_state,
            trusted: Arc::new(Vec::new()),
        })
    }

    /// Internal leak: a worker open failure's Display names the internal ZMQ
    /// endpoint ("Failed to bind ZMQ PAIR to ipc://…"). The client-visible
    /// Status must be the sanitized mapper output ("transport error"), not the
    /// hand-rolled `Status::internal(format!("worker stream error: {e}"))`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transport_error_status_must_not_leak_endpoint() {
        // A directory that does not exist → the ipc bind fails with ENOENT and
        // the endpoint lands verbatim in the transport error's Display.
        let endpoint = format!(
            "ipc://{}/lite-leak-{}/worker.sock",
            std::env::temp_dir().display(),
            std::process::id()
        );
        let svc = make_service_broken_worker("leak_dec", endpoint.clone()).await;

        // Self-check: the raw transport error DOES name the endpoint — so the
        // assertion below proves the sanitizing mapper is doing the work, not
        // that the failure happens to be detail-free.
        let probe = WorkerZmqClient::new(endpoint.clone());
        tokio::time::sleep(Duration::from_millis(200)).await;
        let raw = probe
            .send(pb::Request::default())
            .await
            .expect_err("binding an impossible ipc path must fail");
        assert!(
            raw.to_string().contains(&endpoint),
            "test premise: the transport error must name the endpoint; got: {raw}"
        );

        let request = Request::new(pb::DecoupledInferRequest {
            model_name: "leak_dec".to_string(),
            version: String::new(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),
            sequence_id: None,
        });
        let mut version_label = String::new();
        let mut request_id_out = String::new();
        let err = svc
            .decoupled_infer_impl(
                request,
                &mut version_label,
                &mut request_id_out,
                std::time::Instant::now(),
                tracing::Span::current(),
                crate::admission::AdmissionCounter::new(0)
                    .try_acquire()
                    .expect("cap 0 always admits"),
            )
            .await
            .expect_err("an unbindable worker endpoint must fail the stream open");
        assert!(
            !err.message().contains(&endpoint),
            "the client-visible Status must not leak the internal endpoint; got: {}",
            err.message()
        );
        assert!(
            !err.message().contains("ipc://"),
            "no transport endpoint may appear in the Status message; got: {}",
            err.message()
        );
    }
}
