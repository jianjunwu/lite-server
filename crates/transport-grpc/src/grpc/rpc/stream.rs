//! Stream infer RPC: server-streaming inference over the ZMQ stream
//! mechanism, with sequence-affinity worker pick and a two-stage
//! (overall/idle) deadline bound when the client specifies one.

use super::worker_request_meta;
use crate::application::ir::{ClientProtocol, ProtocolCodec};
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
use crate::registry::types::ModelType;
use crate::request_context::RequestContext;
use crate::streaming;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::Instrument;

impl GrpcService {
    pub(crate) async fn stream_infer_impl(
        &self,
        request: Request<pb::StreamInferRequest>,
        version_label: &mut String,
        request_id_out: &mut String,
        start: Instant,
        span: tracing::Span,
        admission: crate::admission::AdmissionGuard,
    ) -> Result<Response<ReceiverStream<Result<pb::StreamChunk, Status>>>, Status> {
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
                        // gate_unknown_model_grpc) — an unauthenticated probe
                        // must not learn that the model is missing.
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
                    RequestCapability::Stream,
                )
            })
            .map_err(|e| err(app_error_to_grpc_status(&e)))?;
        }

        // Gateway-side JSON validation (HTTP ApiBody parity) —
        // malformed JSON under a JSON content-type is rejected before a
        // worker stream is opened; raw content-types pass through opaque.
        crate::grpc::payload::validate_json_payload(&req.headers, &req.data).map_err(err)?;

        // Resolve + carry to worker; the streaming two-
        // stage bound below activates only when the CLIENT specified a deadline
        // (so the default config leaves streaming behavior unchanged).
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
        // Overall deadline only when the CLIENT specified one; chunk-idle
        // reclaim is ALWAYS on (decoupled parity) so a stuck stream is
        // recovered instead of hanging unbounded. Long streams that keep
        // producing chunks are unaffected. Captured before spawn.
        let mut stream_deadline = if deadline.client_specified {
            crate::deadline::to_instant(deadline.unix_ns)
        } else {
            None
        };
        let stream_idle = self.decoupled_idle_timeout;
        // Time-to-first-chunk budget (None = disabled). Armed at the stream
        // open and dropped once the first frame arrives.
        let stream_first_chunk_timeout = crate::deadline::idle_budget(
            self.app_state.config.server.stream_first_chunk_timeout_secs,
        );

        // Endpoint adaptation: ensemble models have no workers — dispatch
        // through the DAG executor; the returned Stream plugs the SAME
        // variables the forward loop below consumes (zero changes past this
        // point). Unary outcome here = the DAG has no streaming step
        // (unsupported-combination row → InvalidArgument).
        let is_ensemble = self
            .registry
            .get(model_name, Some(&resolved_version))
            .map(|mv| mv.model_type == ModelType::Ensemble)
            .unwrap_or(false);

        // Semaphore permit held for the forward task's lifetime.
        let mut ensemble_permit = None;
        // Chain handles + chain-tree abort held for the forward task's
        // cancellation (pipeline chains broadcast over every streaming step).
        let mut ensemble_chain: Option<Arc<std::sync::Mutex<Vec<crate::ensemble::StreamHandle>>>> =
            None;
        let mut ensemble_abort: Option<tokio::task::AbortHandle> = None;
        // Streaming-step latency is recorded at stream close.
        let mut ensemble_tail: Option<(String, String, String)> = None;
        let (stream_id, mut chunk_rx, cancel_client, inflight_guard) = if is_ensemble {
            let ensemble_input = crate::ensemble::ensemble_payload_from_bytes(
                &req.data,
                // Header names are case-insensitive — shared lookup helper.
                crate::grpc::payload::header_value(&req.headers, "content-type")
                    .map(str::to_string),
            )
            .map_err(|e| {
                crate::grpc::error::err(crate::grpc::error::app_error_to_grpc_status(&e))
            })?;
            let opts = crate::ensemble::EnsembleExecOpts {
                client_ip: client_ip.clone(),
                deadline_unix_ns: deadline.unix_ns,
                deadline_client_specified: deadline.client_specified,
                decoupled: false,
                // The dag selector rides the gRPC metadata.
                dag_selector: crate::grpc::ensemble_meta::dag_selector_from_grpc(&grpc_metadata)
                    .map_err(|e| {
                        crate::grpc::error::err(crate::grpc::error::app_error_to_grpc_status(&e))
                    })?,
                // Forwarding context — the gRPC request
                // metadata and the element's data as received.
                request_headers: crate::grpc::ensemble_meta::header_pool_from_grpc(&grpc_metadata),
                request_body: Some(req.data.clone()),
                // None for a JSON content-type (HTTP parity), so a
                // passthrough step parses the root instead of treating it as
                // opaque binary.
                request_content_type: crate::grpc::payload::request_content_type(&req.headers),
            };
            match crate::ensemble::execute_ensemble(
                self.app_state.inference_deps(),
                model_name,
                &resolved_version,
                ensemble_input,
                &request_id,
                opts,
            )
            .await
            .map_err(|e| err(app_error_to_grpc_status(&e)))?
            {
                crate::ensemble::EnsembleOutcome::Stream(mut s) => {
                    // Fold the tail step's timeout cap into the recv
                    // overall bound (min(client overall, step cap)).
                    stream_deadline =
                        crate::deadline::min_instant(stream_deadline, s.step_deadline);
                    ensemble_permit = s.permit.take();
                    ensemble_chain = Some(s.chain.clone());
                    ensemble_abort = Some(s.abort.clone());
                    ensemble_tail = Some((
                        s.tail_step.clone(),
                        s.tail_model.clone(),
                        s.tail_version.clone(),
                    ));
                    // Ensemble streams are counted per DAG node at the worker
                    // open inside the executor; the guard rides EnsembleStream.
                    (s.stream_id, s.chunk_rx, s.cancel_client, s.inflight_guard)
                }
                crate::ensemble::EnsembleOutcome::Unary(..) => {
                    return Err(err(Status::invalid_argument(
                        "ensemble DAG has no streaming step; use a unary endpoint",
                    )));
                }
            }
        } else {
            let stream_id = crate::streaming::generated_stream_id("grpc-stream");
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
                // PickError is #[non_exhaustive]; a future variant fails
                // closed as Internal until this mapping learns it.
                _ => err(Status::internal("worker pick failed")),
            })?;
            // Stream concurrency cap — rejected pre-open (ResourceExhausted).
            let permit = self
                .app_state
                .inference_queue
                .try_acquire_stream_permit(model_name, &resolved_version)
                .map_err(|e| err(app_error_to_grpc_status(&e)))?;
            // Count the in-flight stream on its slot; the guard moves
            // into the forward task below (see the guard's doc).
            let inflight_guard = outlier.map(|o| {
                crate::streaming::StreamInflightGuard::new(o, worker_id).with_permit(permit)
            });
            let client = clients[worker_id].clone();
            // GetModelStats: one streaming inference dispatched to this worker.
            crate::metrics::prometheus::record_worker_inference(
                model_name,
                &resolved_version,
                worker_id,
                1,
            );

            let open_req =
                streaming::build_stream_open(stream_id.clone(), req.data, Some(meta), false);

            let chunk_rx = client
                .send_stream(open_req, stream_id.clone())
                .await
                .map_err(|e| {
                    // The transport error's Display carries the internal
                    // ZMQ endpoint — log it, return the sanitized Status.
                    tracing::warn!(error = %e, "worker stream open failed");
                    err(app_error_to_grpc_status(&e))
                })?;
            // Count the stream toward the slot's max_requests budget.
            self.app_state.inference_queue.record_stream_served(
                model_name,
                &resolved_version,
                worker_id,
            );
            span.record("worker_id", worker_id as i64);
            (
                stream_id.to_string(),
                chunk_rx,
                client.clone(),
                inflight_guard,
            )
        };
        // Record stream_id; the forwarding spawn runs inside the span (one span
        // covers the whole stream).
        span.record("stream_id", stream_id.as_str());
        span.record("attempt", 0u32);

        // Fire InferenceRequest once the worker stream opened (streaming
        // bypasses the queue, so open-success is the trigger) and arm the
        // response callback for the forwarder below. `self` is not captured by
        // the spawn, so the runner is cloned here and moved in (unary parity).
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

        let stream_metrics = self.streaming_metrics;
        let metrics_model = model_name.to_string();
        let metrics_version = resolved_version.clone();
        if stream_metrics {
            crate::metrics::prometheus::record_stream_open(
                &metrics_model,
                &metrics_version,
                "grpc",
                &stream_id,
                false,
            );
        }

        // Panic handling (the detached spawn is never joined): catch_forward_panic
        // ensures a panic still records the Panic terminal metric and cancels the
        // worker stream (matching the WS adapter's join arm).
        let panic_model = metrics_model.clone();
        let panic_version = metrics_version.clone();
        let panic_chain = ensemble_chain.clone();
        let panic_abort = ensemble_abort.clone();
        let panic_stream_id = stream_id.clone();
        let panic_cancel_client = cancel_client.clone();
        let panic_start = start;
        // gRPC carries the native protocol; `self` is not captured by the
        // spawn, so the registry is cloned here.
        let grpc_protocol = ClientProtocol::Native;
        let grpc_registry = self.app_state.protocols.clone();
        tokio::spawn(async move {
            crate::streaming::catch_forward_panic("grpc", async move {
            // Per-slot in-flight stream count, held for the stream's
            // lifetime; dropped when this forward task ends (any exit).
            let _inflight_guard = inflight_guard;
            let grpc_codec: &dyn ProtocolCodec = match grpc_registry.get(grpc_protocol) {
                Some(codec) => codec,
                None => &crate::protocol::native::NATIVE_CODEC,
            };
            // Held for the forward task's lifetime — released on
            // drop (terminal frame / idle / disconnect; teardown path).
            let _ensemble_permit = ensemble_permit;
            // The admission slot is held for the stream's
            // lifetime (the wrapper acquired it before open; early open
            // failures dropped it back).
            let _admission_guard = admission;
            let open_time = std::time::Instant::now();
            let mut first_chunk = true;
            let mut last_chunk_time = open_time;
            let mut first_chunk_deadline = stream_first_chunk_timeout.map(|d| open_time + d);
            // TPOT inputs: first-chunk latency and the exact output count from
            // the terminal Done frame (both absent until observed).
            let mut ttft_secs: Option<f64> = None;
            let mut output_tokens: Option<u64> = None;
            // Route-RED status code for this RPC; overwritten at every
            // non-Ok terminal branch.
            let mut route_code = "OK";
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
                        // The worker died mid-stream — terminal: the tonic
                        // stream ends with an Err item (Unavailable), so a
                        // killed worker is distinguishable from a clean EOF.
                        reason = crate::metrics::prometheus::StreamCloseReason::WorkerEof;
                        stream_family = "5xx";
                        route_code = "UNAVAILABLE";
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Err(Status::unavailable("worker exited mid-stream"))),
                        )
                        .await;
                        crate::callback::fire_inference_response(&cb_runner, &req_ctx, start);
                        break;
                    }
                    Err(elapsed) => {
                        // Overall deadline or chunk-idle fired.
                        tracing::warn!(
                            ?elapsed, stream_id = %stream_id,
                            "stream closed: deadline/idle elapsed"
                        );
                        stream_family = "5xx";
                        route_code = "DEADLINE_EXCEEDED";
                        // A mid-stream reclaim — deadline OR idle
                        // — is terminal: the tonic stream must end with an
                        // Err item (the encode layer stops at the first Err;
                        // nothing may follow), so truncated output is
                        // distinguishable from the worker's normal EOF.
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
                            tx.send(Err(status)),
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
                        let grpc_chunk = match crate::grpc::protocol_adapter::stream_chunk(
                            grpc_codec.stream_frames().chunk(c.data.clone()),
                        ) {
                            Some(chunk) => chunk,
                            // Chunk frames are mandatory for a registered
                            // codec; a missing one is a framing contract
                            // break and ends the stream as an error.
                            None => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Protocol;
                                stream_family = "5xx";
                                route_code = "INTERNAL";
                                // A registered codec must frame chunks; a
                                // missing frame is terminal, not a clean EOF.
                                let _ = tokio::time::timeout(
                                    streaming::TERMINAL_SEND_TIMEOUT,
                                    tx.send(Err(Status::internal("stream frame codec missing"))),
                                )
                                .await;
                                break;
                            }
                        };
                        // Deadline + idle-bounded
                        // send — a stopped reader must not pin the stream
                        // past the armed deadline nor defeat the recv-side
                        // idle reclaim (see streaming::send_bounded).
                        match streaming::send_bounded(stream_deadline, stream_idle, tx.send(Ok(grpc_chunk))).await {
                            streaming::SendOutcome::Sent(Ok(())) => {}
                            streaming::SendOutcome::Sent(Err(_)) => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Cancel;
                                route_code = "CANCELLED";
                                break;
                            }
                            streaming::SendOutcome::Deadline => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Deadline;
                                route_code = "DEADLINE_EXCEEDED";
                                // A send-side reclaim leaves the client
                                // attached but truncated; end with an Err
                                // (not a dropped sender) so it is
                                // distinguishable from a clean EOF.
                                let _ = tokio::time::timeout(
                                    streaming::TERMINAL_SEND_TIMEOUT,
                                    tx.send(Err(Status::deadline_exceeded(
                                        "stream closed: deadline exceeded",
                                    ))),
                                )
                                .await;
                                break;
                            }
                            streaming::SendOutcome::Idle => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Idle;
                                route_code = "DEADLINE_EXCEEDED";
                                let _ = tokio::time::timeout(
                                    streaming::TERMINAL_SEND_TIMEOUT,
                                    tx.send(Err(Status::deadline_exceeded(
                                        "stream closed: idle timeout",
                                    ))),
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
                "grpc_stream",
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
                "StreamInfer",
                route_code,
                start.elapsed().as_secs_f64(),
            );
            // Streaming-step latency, measured at stream close.
            if let Some((tail_step, tail_model, tail_version)) = ensemble_tail {
                crate::metrics::prometheus::record_ensemble_step_latency(
                    &metrics_model,
                    &tail_step,
                    &tail_model,
                    &tail_version,
                    0, // tail step of a top-level ensemble = depth 0 (nested ensembles cannot stream)
                    start.elapsed().as_secs_f64(),
                );
            }
            // Cleanup: send cancel to worker. `send_raw` (fire-and-forget) —
            // the worker signals the generator to stop and sends NO unary reply
            // to a Cancel, so `.send()` would await the full ZMQ_RESPONSE_TIMEOUT
            // (300s). Aligned with bidi/decoupled/HTTP stream.
            if is_ensemble {
                crate::ensemble::cancel_chain(
                    ensemble_chain.as_ref(),
                    ensemble_abort.as_ref(),
                    &stream_id,
                    &cancel_client,
                )
                .await;
            } else {
                let cancel_req = streaming::build_stream_cancel(stream_id);
                let _ = cancel_client.send_raw(cancel_req).await;
            }
            }, move || async move {
                // Panic arm (same as WS): record the Panic terminal and cancel
                // the worker stream.
                crate::metrics::prometheus::record_stream_terminal(
                    &panic_model,
                    &panic_version,
                    "grpc",
                    "grpc_stream",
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
                    "StreamInfer",
                    "INTERNAL",
                    panic_start.elapsed().as_secs_f64(),
                );
                if is_ensemble {
                    crate::ensemble::cancel_chain(
                        panic_chain.as_ref(),
                        panic_abort.as_ref(),
                        &panic_stream_id,
                        &panic_cancel_client,
                    )
                    .await;
                } else {
                    let cancel_req = streaming::build_stream_cancel(panic_stream_id);
                    let _ = panic_cancel_client.send_raw(cancel_req).await;
                }
            }).await;
        }
        .instrument(span));

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod stream_tests;
