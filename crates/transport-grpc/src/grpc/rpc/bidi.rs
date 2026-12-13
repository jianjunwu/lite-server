//! Bidi stream RPC: bidirectional streaming — client chunks forward
//! to the worker as fire-and-forget StreamRequest::Chunk, worker chunks
//! forward back through the stream's registered channel. The inference span
//! covers the whole handler (model/version known only after BidiOpen).

use super::worker_request_meta;
use crate::application::ir::{ClientProtocol, ProtocolCodec};
use crate::error::AppError;
use crate::grpc::auth::{
    enforce_auth_grpc, enforce_grpc_rate_limit, gate_unknown_model_grpc, require_model_version_grpc,
};
use crate::grpc::canary::{canary_pin, resolve_bidi_version};
use crate::grpc::error::{
    app_error_to_grpc_status, err, grpc_code_to_status_family, stream_error_status,
};
use crate::grpc::interceptor;
use crate::grpc::GrpcService;
use crate::proto::liteserver as pb;
use crate::registry::types::ModelType;
use crate::request_context::RequestContext;
use crate::streaming;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::Instrument;

impl GrpcService {
    pub(crate) async fn bidi_stream_impl(
        &self,
        request: Request<Streaming<pb::BidiChunk>>,
        model_label: &mut String,
        version_label: &mut String,
        request_id_out: &mut String,
        start: Instant,
        admission: crate::admission::AdmissionGuard,
    ) -> Result<Response<ReceiverStream<Result<pb::BidiChunk, Status>>>, Status> {
        let remote_addr = request.remote_addr();
        let (grpc_metadata, extensions, mut stream) = request.into_parts();
        // request_id / client_ip come from metadata + the transport peer only:
        // BidiOpen.headers is decoded later and carries canary / auth
        // / hints — not client identity (structural: headers are unavailable
        // at finalize_context time).
        let cx = interceptor::finalize_context(
            extensions.get::<RequestContext>().cloned(),
            &grpc_metadata,
            &HashMap::new(),
            remote_addr,
            &self.trusted,
        );
        let request_id = cx.request_id.as_str().to_string();
        *request_id_out = request_id.clone();
        let client_ip = cx.client_ip;
        // Resolved here (grpc_metadata is in scope) and
        // captured into the body below; bidi streaming two-stage bound activates
        // only when the CLIENT specified a deadline.
        let deadline = crate::deadline::resolve_from_grpc(
            grpc_metadata
                .get(crate::deadline::GRPC_TIMEOUT_HEADER)
                .and_then(|v| v.to_str().ok()),
            self.server_timeout.as_secs_f32(),
        );

        // Wait for first message (must be BidiOpen). Bound the wait by a
        // CLIENT-specified deadline only (aligned with the stream_deadline
        // gating — the server.timeout fallback must not cut bidi either); with
        // no client deadline, falls back to the always-on decoupled idle
        // budget so a connected-but-silent client cannot pin the handler
        // forever. Only when the operator disabled BOTH budgets does the wait
        // stay unbounded (documented semantics).
        let first = match crate::deadline::to_instant(deadline.stream_meta_unix_ns()) {
            Some(instant) => {
                match tokio::time::timeout_at(instant.into(), stream.message()).await {
                    Ok(res) => {
                        // A transport read error's Display can leak
                        // internal detail — log it, return a generic Status.
                        res.map_err(|e| {
                            tracing::warn!(error = %e, "bidi stream read failed");
                            err(Status::internal("bidi stream read error"))
                        })?
                    }
                    Err(_) => {
                        return Err(err(Status::deadline_exceeded(
                            "bidi stream did not send the opening message before the deadline",
                        )));
                    }
                }
            }
            None => match self.decoupled_idle_timeout {
                Some(idle) => match tokio::time::timeout(idle, stream.message()).await {
                    Ok(res) => {
                        // A transport read error's Display can leak
                        // internal detail — log it, return a generic Status.
                        res.map_err(|e| {
                            tracing::warn!(error = %e, "bidi stream read failed");
                            err(Status::internal("bidi stream read error"))
                        })?
                    }
                    Err(_) => {
                        return Err(err(Status::deadline_exceeded(
                            "bidi stream did not send the opening message within the idle budget",
                        )));
                    }
                },
                None => stream.message().await.map_err(|e| {
                    // Log the detail, return a generic Status.
                    tracing::warn!(error = %e, "bidi stream read failed");
                    err(Status::internal("bidi stream read error"))
                })?,
            },
        };

        let (model_name, resolved_version, stream_id, initial_data, sequence_id, pin, headers) =
            match first {
                Some(chunk) => match chunk.payload {
                    Some(pb::bidi_chunk::Payload::Open(open)) => {
                        let model_name = open.model_name;
                        let version = if open.version.is_empty() {
                            None
                        } else {
                            Some(open.version)
                        };

                        if let Err(e) = crate::validation::model_id(&model_name) {
                            return Err(err(Status::invalid_argument(e.to_string())));
                        }

                        // Canary pin — metadata first, then BidiOpen.headers
                        // (parity with unary's proto-headers fallback).
                        let pin = canary_pin(
                            &self.registry,
                            self.canary_override,
                            &model_name,
                            &grpc_metadata,
                            &open.headers,
                        )
                        .map_err(|s| {
                            gate_unknown_model_grpc(
                                &self.registry,
                                &grpc_metadata,
                                &open.headers,
                                s,
                            )
                        })?;

                        // version="" resolves as: canary pin (when the switch is
                        // on) → weighted routing pick → active version; stamps
                        // last_used_at (bidi parity).
                        let resolved_version = resolve_bidi_version(
                            &self.registry,
                            &model_name,
                            version.as_deref(),
                            pin.clone(),
                        )
                        .map_err(|s| {
                            // Gate unknown-model probes (see
                            // gate_unknown_model_grpc) — unary `infer` parity.
                            gate_unknown_model_grpc(
                                &self.registry,
                                &grpc_metadata,
                                &open.headers,
                                s,
                            )
                        })?;

                        // Policy checks BEFORE the readiness check — an
                        // unauthenticated probe must get Unauthenticated whether
                        // the model is missing, not ready, or fine (auth first,
                        // then rate limit). Unary `infer` parity.
                        // Auth: metadata first, then BidiOpen.headers.
                        let mv = require_model_version_grpc(
                            &self.registry,
                            &grpc_metadata,
                            &open.headers,
                            &model_name,
                            &resolved_version,
                        )?;
                        enforce_auth_grpc(
                            mv.policies.auth.as_ref(),
                            &grpc_metadata,
                            &open.headers,
                        )?;
                        // bidi key="ip": all bidi requests share one bucket.
                        enforce_grpc_rate_limit(
                            &self.rate_limiter,
                            mv.policies.rate_limit.as_ref(),
                            &model_name,
                            &client_ip,
                        )?;

                        if !self.registry.is_ready(&model_name, Some(&resolved_version)) {
                            return Err(err(Status::unavailable(format!(
                                "{} version {} is not ready",
                                model_name, resolved_version
                            ))));
                        }

                        if let Some(mv) = self.registry.get(&model_name, Some(&resolved_version)) {
                            if let Some(capabilities) = mv.capabilities {
                                use crate::application::capability_gate::{
                                    ensure_capability, RequestCapability,
                                };
                                ensure_capability(
                                    &model_name,
                                    &resolved_version,
                                    &capabilities,
                                    RequestCapability::NativeProtocol,
                                )
                                .and_then(|()| {
                                    ensure_capability(
                                        &model_name,
                                        &resolved_version,
                                        &capabilities,
                                        RequestCapability::Bidi,
                                    )
                                })
                                .map_err(|e| err(app_error_to_grpc_status(&e)))?;
                            }
                        }

                        let sid = crate::streaming::generated_stream_id("grpc-bidi");
                        (
                            model_name,
                            resolved_version,
                            sid,
                            open.initial_data,
                            open.sequence_id,
                            pin,
                            open.headers,
                        )
                    }
                    _ => {
                        return Err(err(Status::invalid_argument(
                            "first message must be BidiOpen",
                        )))
                    }
                },
                None => return Err(err(Status::invalid_argument("empty stream"))),
            };

        // Gateway-side JSON validation of BidiOpen.initial_data (HTTP
        // h2 bidi parity) — before any worker stream is opened. Dispatch
        // reads BidiOpen.headers, the same map the worker sees.
        crate::grpc::payload::validate_json_payload(&headers, &initial_data).map_err(err)?;

        *model_label = model_name.clone();
        *version_label = resolved_version.clone();

        // Span covers the whole bidi handler (model/version are known only after
        // Open is decoded). A pin hit records pinned_version here: the bidi span
        // is created after resolution, so it cannot use canary_pin's
        // Span::current().record.
        // Body fields — initial_data/headers decoded above (HTTP
        // handler parity); bidi has no wrapper-level span to carry them.
        let span = tracing::info_span!(
            "inference",
            protocol = "grpc",
            route = "/predict",
            stream_id = tracing::field::Empty,
            worker_id = tracing::field::Empty,
            attempt = 0u32,
            model = %model_name,
            version = %resolved_version,
            request_id = %request_id,
            pinned_version = tracing::field::Empty,
            trace_id = tracing::field::Empty,
            span_id = tracing::field::Empty,
            body_bytes = initial_data.len() as i64,
            body_kind = crate::grpc::payload::body_kind_label(&headers),
            // OTel GenAI semconv (names live in engine::telemetry::genai_attrs).
            "gen_ai.operation.name" = "stream",
            "gen_ai.request.model" = %model_name,
            "gen_ai.response.model" = %resolved_version,
            "gen_ai.usage.input_tokens" = tracing::field::Empty,
            "gen_ai.usage.output_tokens" = tracing::field::Empty,
        );
        // Link the bidi inference span to the inbound trace (single
        // extract — reuses the interceptor's RequestContext.trace_cx).
        crate::telemetry::link_parent(&span, &cx.trace_cx);
        if let Some(p) = &pin {
            span.record("pinned_version", p.as_str());
        }
        // The async move block takes ownership of the span (records happen
        // inside it), so the trailing .instrument uses a pre-made clone to
        // avoid use-after-move.
        let tail_span = span.clone();
        async move {
        // Seed the worker meta with BidiOpen.headers (canary
        // auth / hints forwarded to the worker); the shared builder injects
        // the bidi inference span's trace context (worker child).
        // Only a client-specified deadline rides the stream
        // meta — no server.timeout fallback truncation.
        let meta = worker_request_meta(
            "/predict",
            &headers,
            &client_ip,
            &request_id,
            sequence_id.as_deref(),
            deadline.stream_meta_unix_ns(),
            initial_data.clone(),
        );

        // Endpoint adaptation: ensemble models have no workers — the
        // upstream is AGGREGATED into one root input, the trigger is
        // half-close (BidiClose or transport EOF), and the DAG's tail
        // stream replaces the worker stream below (same forward variables).
        let is_ensemble = self
            .registry
            .get(&model_name, Some(&resolved_version))
            .map(|mv| mv.model_type == ModelType::Ensemble)
            .unwrap_or(false);

        // Semaphore permit held for the forward task's lifetime.
        let mut ensemble_permit = None;
        // Chain handles + chain-tree abort held for the forward task's
        // cancellation (pipeline chains broadcast over every streaming step).
        let mut ensemble_chain: Option<Arc<std::sync::Mutex<Vec<crate::ensemble::StreamHandle>>>> = None;
        let mut ensemble_abort: Option<tokio::task::AbortHandle> = None;
        // Streaming-step latency is recorded at stream close.
        let mut ensemble_tail: Option<(String, String, String)> = None;
        // Non-ensemble only: the client→worker chunk forwarder's client
        // (ensemble aggregates upstream instead).
        let mut worker_client: Option<Arc<crate::transport::zmq::WorkerZmqClient>> = None;
        // The tail step's timeout cap, captured here (the ensemble
        // dispatch precedes the stream_deadline computation) and folded into
        // the recv overall bound below.
        let mut ensemble_step_deadline: Option<std::time::Instant> = None;
        let (stream_id, mut chunk_rx, cancel_client, inflight_guard) = if is_ensemble {
            let max_body = self
                .app_state
                .config
                .server
                .max_request_body_bytes
                .unwrap_or(64 * 1024 * 1024);
            // First frame kind: content-type declares JSON vs opaque bytes
            // (WS frame-type parity). Mixed kinds → 400 inside push.
            let is_json = crate::grpc::payload::body_kind_label(&meta.headers) == "json";
            // Case-insensitive lookup — a literal `get("content-type")` would
            // drop a client's `Content-Type` spelling.
            let ct = crate::grpc::payload::header_value(&meta.headers, "content-type")
                .map(str::to_string);
            // A declared-inputs ensemble executes on the FIRST envelope
            // frame — the request stream is dropped afterwards (half-close
            // is then the client's normal finish; late data frames die with
            // the transport). Undeclared ensembles keep the aggregation.
            let declared = crate::ensemble::ensemble_declares_inputs(
                &self.app_state.inference_deps(), &model_name, &resolved_version,
                crate::grpc::ensemble_meta::dag_selector_from_grpc(&grpc_metadata)
                    .map_err(|e| err(app_error_to_grpc_status(&e)))?
                    .as_deref(),
            )
            .await
            .map_err(|e| err(app_error_to_grpc_status(&e)))?;
            // The aggregated root rides alongside the value. The declared
            // (envelope) arm has no as-received body — and forbids
            // `passthrough` inside a declared-inputs ensemble anyway.
            let (value, root_body) = if declared {
                (
                    crate::ensemble::bidi_envelope_frame(&initial_data, is_json, ct.clone())
                        .map_err(|e| err(app_error_to_grpc_status(&e)))?,
                    None,
                )
            } else {
            let mut aggregator = crate::ensemble::BidiAggregator::new(max_body);
            let aggregate_start = std::time::Instant::now();
            aggregator
                .push(initial_data, is_json, ct.as_deref())
                .map_err(|e| err(app_error_to_grpc_status(&e)))?;
            // The aggregation loop reuses the two-stage bound —
            // chunk-idle ALWAYS on (reclaims an abandoned aggregating client),
            // overall deadline since the FIRST frame (aggregation eats the DAG
            // budget — the client is effectively streaming its body).
            let agg_deadline = if deadline.client_specified {
                crate::deadline::to_instant(deadline.unix_ns)
            } else {
                None
            };
            loop {
                // Per-recv bound = min(overall remaining, idle) — recv_chunk's
                // two-stage semantics; a client-specified deadline must NOT
                // disable the always-on idle reclaim.
                let now = std::time::Instant::now();
                let next = match (agg_deadline, self.decoupled_idle_timeout) {
                    (Some(d), idle) => {
                        let remain = d.saturating_duration_since(now);
                        let bound = idle.map(|i| remain.min(i)).unwrap_or(remain);
                        tokio::time::timeout(bound, stream.message()).await
                    }
                    (None, Some(idle)) => tokio::time::timeout(idle, stream.message()).await,
                    (None, None) => {
                        Ok::<_, tokio::time::error::Elapsed>(stream.message().await)
                    }
                };
                match next {
                    Ok(Ok(Some(chunk))) => match chunk.payload {
                        Some(pb::bidi_chunk::Payload::Data(d)) => {
                            aggregator.push(d.data, is_json, ct.as_deref()).map_err(|e| err(app_error_to_grpc_status(&e)))?;
                        }
                        Some(pb::bidi_chunk::Payload::Close(_)) => break,
                        _ => {}
                    },
                    // Aggregation-disconnect row: transport failed mid-
                    // aggregation — abandon the execution (no response object).
                    Ok(Err(_)) => {
                        return Err(err(Status::cancelled(
                            "bidi stream aborted during aggregation",
                        )));
                    }
                    // Half-close (transport input end) → trigger.
                    Ok(Ok(None)) => break,
                    Err(_) => {
                        // Distinguish idle from deadline —
                        // the idle arm goes through the canonical mapping
                        // (IdleTimeout → DeadlineExceeded, same row as
                        // InferenceTimeout) with error_code idle_timeout.
                        let deadline_fired = agg_deadline
                            .map(|d| d <= std::time::Instant::now())
                            .unwrap_or(false);
                        if deadline_fired {
                            return Err(err(Status::deadline_exceeded(
                                "bidi aggregation exceeded the overall deadline",
                            )));
                        }
                        return Err(err(app_error_to_grpc_status(
                            &crate::error::AppError::IdleTimeout(
                                "bidi aggregation idle timeout waiting for close".to_string(),
                            ),
                        )));
                    }
                }
            }
            crate::metrics::prometheus::record_ensemble_bidi_aggregate(
                aggregator.total_bytes(),
                aggregate_start.elapsed().as_secs_f64(),
            );
            let (aggregated, root) = aggregator
                .finish_with_root_bytes()
                .map_err(|e| err(app_error_to_grpc_status(&e)))?;
            (aggregated, Some(root))
            };
            let opts = crate::ensemble::EnsembleExecOpts {
                client_ip: client_ip.clone(),
                deadline_unix_ns: deadline.unix_ns,
                deadline_client_specified: deadline.client_specified,
                decoupled: false,
                // The dag selector rides the gRPC metadata.
                dag_selector: crate::grpc::ensemble_meta::dag_selector_from_grpc(&grpc_metadata)
                    .map_err(|e| err(app_error_to_grpc_status(&e)))?,
                // Forwarding context — the gRPC request
                // metadata, and the aggregated root a `passthrough` step sends.
                request_headers: crate::grpc::ensemble_meta::header_pool_from_grpc(&grpc_metadata),
                request_body: root_body,
                // The aggregated root's own media type (the first frame's).
                request_content_type: value.content_type(),
            };
            match crate::ensemble::execute_ensemble(
                self.app_state.inference_deps(),
                &model_name,
                &resolved_version,
                value,
                &request_id,
                opts,
            )
            .await
            .map_err(|e| err(app_error_to_grpc_status(&e)))?
            {
                crate::ensemble::EnsembleOutcome::Stream(mut s) => {
                    ensemble_step_deadline = s.step_deadline;
                    ensemble_permit = s.permit.take();
                    ensemble_chain = Some(s.chain.clone());
                    ensemble_abort = Some(s.abort.clone());
                    ensemble_tail = Some((s.tail_step.clone(), s.tail_model.clone(), s.tail_version.clone()));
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
            let clients = self
                .worker_manager
                .get_zmq_clients(&model_name, &resolved_version)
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
            &model_name,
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
            .try_acquire_stream_permit(&model_name, &resolved_version)
            .map_err(|e| err(app_error_to_grpc_status(&e)))?;
        // Count the in-flight stream on its slot; the guard moves
        // into the forward task below (see the guard's doc).
        let inflight_guard = outlier
            .map(|o| crate::streaming::StreamInflightGuard::new(o, worker_id).with_permit(permit));
        let client = clients[worker_id].clone();
        // GetModelStats: one bidi inference dispatched to this worker.
        crate::metrics::prometheus::record_worker_inference(
            &model_name,
            &resolved_version,
            worker_id,
            1,
        );
        worker_client = Some(client.clone());

        let open_req = streaming::build_bidi_open(stream_id.clone(), initial_data, Some(meta));

        let chunk_rx = client
            .send_stream(open_req, stream_id.clone())
            .await
            .map_err(|e| {
                // The transport error's Display carries the internal ZMQ
                // endpoint — log it, return the sanitized Status.
                tracing::warn!(error = %e, "bidi worker stream open failed");
                err(app_error_to_grpc_status(&e))
            })?;
        // Count the stream toward the slot's max_requests budget.
        self.app_state.inference_queue.record_stream_served(&model_name, &resolved_version, worker_id);
        span.record("worker_id", worker_id as i64);
        (
            stream_id.to_string(),
            chunk_rx,
            client.clone(),
            inflight_guard,
        )
        };

        // Fire InferenceRequest once the worker stream opened and arm
        // the response callback. The inner forwarder spawn below does not
        // capture `self`, so the runner is cloned here and moved in (unary
        // parity). resp_ctx reuses metrics_model/metrics_version below.
        let cb_runner = self.callback_runner.clone();
        let req_ctx = crate::callback::InferenceContext {
            model_name: model_name.clone(),
            version: resolved_version.clone(),
            route: "/predict".to_string(),
            protocol: crate::callback::Protocol::Grpc,
            request_id: request_id.clone(),
            client_ip: client_ip.clone(),
            elapsed_us: None,
        };
        crate::callback::fire_inference_request(&cb_runner, &req_ctx);

        // Per-stream channel depth is operator-tunable (default 64).
        let (tx, rx) =
            mpsc::channel(self.app_state.config.server.stream_channel_size.max(1));

        let stream_metrics = self.streaming_metrics;
        let metrics_model = model_name.clone();
        let metrics_version = resolved_version.clone();
        if stream_metrics {
            crate::metrics::prometheus::record_stream_open(&metrics_model, &metrics_version, "grpc", &stream_id, false);
        }

        // Record stream_id; the forwarding spawn runs inside the span (one span
        // covers the whole stream).
        span.record("stream_id", stream_id.as_str());
        // Spawn forwarder: worker chunks -> gRPC stream
        let stream_id_for_incoming = stream_id.clone();
        // Overall deadline only when the client specified one; chunk-idle reclaim
        // always on (decoupled parity). Captured before spawn.
        let stream_deadline = crate::deadline::min_instant(
            if deadline.client_specified {
                crate::deadline::to_instant(deadline.unix_ns)
            } else {
                None
            },
            // The ensemble tail step's timeout cap.
            ensemble_step_deadline,
        );
        let stream_idle = self.decoupled_idle_timeout;
        // Time-to-first-chunk budget (None = disabled). Armed at the stream
        // open and dropped once the first frame arrives.
        let stream_first_chunk_timeout = crate::deadline::idle_budget(
            self.app_state.config.server.stream_first_chunk_timeout_secs,
        );
        // Panic handling — the forward task is a DETACHED spawn; without
        // catch_forward_panic a body panic becomes a clean client EOF, loses
        // the Panic terminal, skips the worker cancel, and strands the incoming
        // forwarder. Mirrors grpc_stream's wrapper; the incoming task handle
        // rides a shared slot so the Panic arm can reap it too.
        let panic_model = metrics_model.clone();
        let panic_version = metrics_version.clone();
        let panic_stream_id = stream_id.clone();
        let panic_cancel_client = cancel_client.clone();
        let panic_chain = ensemble_chain.clone();
        let panic_abort = ensemble_abort.clone();
        let panic_start = start;
        let incoming_slot: std::sync::Arc<
            tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
        > = std::sync::Arc::new(tokio::sync::Mutex::new(None));
        let incoming_slot_body = incoming_slot.clone();
        let incoming_slot_panic = incoming_slot.clone();
        // gRPC carries the native protocol; `self` is not captured by the
        // spawn, so the registry is cloned here.
        let bidi_protocol = ClientProtocol::Native;
        let bidi_registry = self.app_state.protocols.clone();
        tokio::spawn(async move {
            crate::streaming::catch_forward_panic("grpc_bidi", async move {
            // Per-slot in-flight stream count, held for the session's
            // lifetime; dropped when this forward task ends (any exit).
            let _inflight_guard = inflight_guard;
            let bidi_codec: &dyn ProtocolCodec = match bidi_registry.get(bidi_protocol) {
                Some(codec) => codec,
                None => &crate::protocol::native::NATIVE_CODEC,
            };
            // Held for the forward task's lifetime — released on
            // drop (terminal frame / idle / disconnect; teardown path).
            let _ensemble_permit = ensemble_permit;
            // The admission slot is held for the session's
            // lifetime (the wrapper acquired it before open; early open
            // failures dropped it back).
            let _admission_guard = admission;
            // Reader→forwarder signal for a failed client-input send. The
            // enqueue call returns Ok even when the actor later drops the
            // frame, so the adapter must end the session itself when the send
            // is rejected: a truncated input otherwise looks like a clean
            // worker EOF.
            let (input_err_tx, mut input_err_rx) = mpsc::channel::<AppError>(1);
            // Non-ensemble: forward incoming bidi chunks to the worker as
            // StreamRequest::Chunk (fire-and-forget — each chunk's response
            // comes back through the stream channel registered at open, so
            // send() would stall for ZMQ_RESPONSE_TIMEOUT).
            // Ensemble: multi-round guard — frames after the
            // aggregation trigger are a protocol violation (half-close
            // already ended input); log + ignore.
            let incoming_task = if let Some(worker_client) = &worker_client {
                let worker_client = worker_client.clone();
                let input_err_tx = input_err_tx.clone();
                tokio::spawn(async move {
                let mut close_sent = false;
                while let Some(Ok(chunk)) = stream.message().await.transpose() {
                    match chunk.payload {
                        Some(pb::bidi_chunk::Payload::Data(data)) => {
                            let chunk_req = streaming::build_stream_chunk(
                                stream_id_for_incoming.clone(),
                                data.data,
                            );
                            if let Err(e) = worker_client.send_raw(chunk_req).await {
                                let _ = input_err_tx.send(e).await;
                                return;
                            }
                        }
                        Some(pb::bidi_chunk::Payload::Close(_)) => {
                            let close_req = streaming::build_stream_close(stream_id_for_incoming.clone());
                            if let Err(e) = worker_client.send_raw(close_req).await {
                                let _ = input_err_tx.send(e).await;
                                return;
                            }
                            close_sent = true;
                            break;
                        }
                        _ => {}
                    }
                }
                // Client half-close (transport-level input end without an
                // explicit BidiClose) → gracefully end worker input. Also covers
                // the stream-error path (Some(Err(_))). A failed half-close is
                // NOT harmless: the worker would wait forever for input, so it
                // must surface as a terminal session error.
                if !close_sent {
                    if let Err(e) = worker_client.send_raw(streaming::build_stream_close(stream_id_for_incoming)).await {
                        let _ = input_err_tx.send(e).await;
                    }
                }
                })
            } else {
                // Ensemble: no worker stream — frames after the aggregation
                // trigger are a protocol violation: the exchange
                // fails with InvalidArgument, not a silent drop.
                let tx_violation = tx.clone();
                tokio::spawn(async move {
                    let mut notified = false;
                    while let Some(Ok(chunk)) = stream.message().await.transpose() {
                        if matches!(chunk.payload, Some(pb::bidi_chunk::Payload::Data(_)))
                            && !notified
                        {
                            notified = true;
                            tracing::warn!(
                                stream_id = %stream_id_for_incoming,
                                "bidi frame after aggregation trigger rejected (multi-round)"
                            );
                            let _ = tx_violation
                                .send(Err(Status::invalid_argument(
                                    "frames after the aggregation trigger are rejected (multi-round)",
                                )))
                                .await;
                        }
                    }
                })
            };

            *incoming_slot_body.lock().await = Some(incoming_task);
            // Keep the primary sender alive for the forwarder's lifetime: the
            // only value the channel ever carries is a failure, so a dropped
            // sender must not be mistaken for one.
            let _input_err_keepalive = input_err_tx;

            // Forward worker chunks -> gRPC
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
                    // The response body was dropped (client disconnected or
                    // the session was torn down). Notice it immediately
                    // instead of on the next chunk send or the idle budget: a
                    // silent worker would otherwise park this forwarder in
                    // recv_chunk, pinning the admission slot, in-flight guard,
                    // and worker stream until a bound fires — never when idle
                    // reclaim is disabled. The tail below reaps the incoming
                    // forwarder, so it cannot leak on this path.
                    _ = tx.closed() => {
                        reason = crate::metrics::prometheus::StreamCloseReason::Cancel;
                        route_code = "CANCELLED";
                        break;
                    }
                    // The client's input could not reach the worker (command
                    // queue closed/full, or the actor dropped the frame).
                    // Terminate with a non-OK status instead of letting the
                    // truncated input look like a clean worker EOF.
                    maybe_input_err = input_err_rx.recv() => {
                        if let Some(e) = maybe_input_err {
                            tracing::warn!(
                                stream_id = %stream_id,
                                error = %e,
                                "bidi client input forward failed"
                            );
                        }
                        reason = crate::metrics::prometheus::StreamCloseReason::Error;
                        stream_family = "5xx";
                        route_code = "UNAVAILABLE";
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Err(Status::unavailable(
                                "failed to forward client input to worker",
                            ))),
                        )
                        .await;
                        crate::callback::fire_inference_response(&cb_runner, &req_ctx, start);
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
                            "bidi stream closed: deadline/idle elapsed"
                        );
                        stream_family = "5xx";
                        route_code = "DEADLINE_EXCEEDED";
                        // A mid-stream reclaim — deadline OR idle
                        // — is terminal: an Err item ends the tonic stream
                        // (nothing may follow).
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
                        let bidi_chunk = match crate::grpc::protocol_adapter::bidi_chunk(
                            &stream_id,
                            bidi_codec.stream_frames().chunk(c.data.clone()),
                        ) {
                            Some(chunk) => chunk,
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
                        match streaming::send_bounded(stream_deadline, stream_idle, tx.send(Ok(bidi_chunk))).await {
                            streaming::SendOutcome::Sent(Ok(())) => {
                            }
                            streaming::SendOutcome::Sent(Err(_)) => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Cancel;
                                route_code = "CANCELLED";
                                break;
                            }
                            streaming::SendOutcome::Deadline => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Deadline;
                                route_code = "DEADLINE_EXCEEDED";
                                // A send-side reclaim truncates the stream
                                // while the client is still attached; end
                                // with an Err so it is not a clean EOF.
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
                        // Terminal: tonic's encode layer stops polling at the
                        // first Err item, so nothing may follow it on this
                        // channel (stream_infer / decoupled parity).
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
                        // Record worker-reported metrics (HTTP parity).
                        crate::metrics::prometheus::record_worker_metrics(
                            &metrics_model,
                            &metrics_version,
                            done.metrics.as_ref(),
                        );
                        let bidi_chunk = match crate::grpc::protocol_adapter::bidi_chunk(
                            &stream_id,
                            bidi_codec.stream_frames().end(),
                        ) {
                            Some(chunk) => chunk,
                            None => {
                                reason = crate::metrics::prometheus::StreamCloseReason::Protocol;
                                stream_family = "5xx";
                                route_code = "INTERNAL";
                                let _ = tokio::time::timeout(
                                    streaming::TERMINAL_SEND_TIMEOUT,
                                    tx.send(Err(Status::internal("stream frame codec missing"))),
                                )
                                .await;
                                break;
                            }
                        };
                        output_tokens = done
                            .metrics
                            .as_ref()
                            .and_then(|m| m.output_tokens)
                            .filter(|n| *n > 0)
                            .map(|n| n as u64);
                        reason = crate::metrics::prometheus::StreamCloseReason::Done;
                        // Bounded terminal send — see TERMINAL_SEND_TIMEOUT.
                        let _ = tokio::time::timeout(
                            streaming::TERMINAL_SEND_TIMEOUT,
                            tx.send(Ok(bidi_chunk)),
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
                "grpc_bidi",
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
                "BidiStream",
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

            // Cancel the worker on forwarder exit, aligned with
            // stream_infer (grpc/mod.rs:791) and decoupled (1038). bidi was
            // previously the only streaming path that never sent a cancel on
            // client disconnect / deadline / idle — the worker kept generating
            // into an undrained ZMQ channel, pinning a worker slot. send_raw =
            // fire-and-forget (a cancel draws no unary reply, so .send() would
            // stall for ZMQ_RESPONSE_TIMEOUT). Harmless when the worker already
            // stopped (Done/Error) — it ignores the cancel.
            if is_ensemble {
                crate::ensemble::cancel_chain(
                    ensemble_chain.as_ref(),
                    ensemble_abort.as_ref(),
                    &stream_id,
                    &cancel_client,
                )
                .await;
            } else {
                let cancel_req = streaming::build_stream_cancel(stream_id.clone());
                let _ = cancel_client.send_raw(cancel_req).await;
            }

            // #8: observe the incoming task so a panic is logged, not silently
            // dropped by a bare abort().
            if let Some(t) = incoming_slot_body.lock().await.take() {
                streaming::observe_or_abort(t).await;
            }
            }, move || async move {
                // Panic arm: Panic terminal + worker cancel + reap the
                // incoming forwarder (a body panic previously stranded it
                // reading the client stream into a dead session).
                crate::metrics::prometheus::record_stream_terminal(
                    &panic_model,
                    &panic_version,
                    "grpc",
                    "grpc_bidi",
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
                    "BidiStream",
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
                if let Some(t) = incoming_slot_panic.lock().await.take() {
                    streaming::observe_or_abort(t).await;
                }
            })
            .await
        }
        .instrument(span.clone()));

        Ok(Response::new(ReceiverStream::new(rx)))
        }.instrument(tail_span).await
    }
}
