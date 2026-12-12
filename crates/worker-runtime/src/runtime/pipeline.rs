//! Request pipeline execution shared by every dispatch shape.
//!
//! One implementation owns the order of backend calls and the callback chain,
//! so unary, batch, and streaming cannot drift in callback semantics.

use std::sync::Arc;

use worker_backend::backend::{Backend, StageOutcome};
use worker_backend::callbacks::{Callback, CallbackFlow, StreamCloseReason};
use worker_sdk::context::{BatchContext, PipelineStage, RequestContext, StreamStats};
use worker_sdk::error::BackendError;
use worker_sdk::metrics::MetricsHandle;
use worker_sdk::wire::{InboundRequest, RequestMeta, WorkerResponse};

/// True when the request's absolute deadline (UNIX ns) has passed.
pub(crate) fn deadline_passed(meta: &RequestMeta) -> bool {
    match meta.deadline_unix_ns {
        Some(deadline) => now_ns() >= deadline,
        None => false,
    }
}

/// Resolve once the request deadline passes; never resolves without one, so
/// it can sit in a `select!` next to the chunk wait unconditionally.
pub(crate) async fn wait_for_deadline(meta: &RequestMeta) {
    let Some(deadline) = meta.deadline_unix_ns else {
        std::future::pending::<()>().await;
        return;
    };
    let remaining = deadline.saturating_sub(now_ns()).max(0) as u64;
    tokio::time::sleep(std::time::Duration::from_nanos(remaining)).await;
}

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64)
        .unwrap_or_default()
}

/// Result of decoding a model-controlled stream request.
pub(crate) enum DecodedStream<B: Backend> {
    Input(B::Input),
    /// A callback short-circuited with a ready response.
    Early(WorkerResponse),
    /// An error hook replaced a decode failure.
    Recovered(WorkerResponse),
}

/// How a regular stream finished without a backend error.
///
/// The runtime deadline is separate from `BackendError` so a model that
/// returns its own `deadline_exceeded` error keeps the generic error contract.
pub(crate) enum StreamTermination {
    Done,
    Cancelled,
    Deadline,
}

/// Terminal ownership shared by a stream driver (inline uni task, spawned
/// bidi session, or decoupled driver) and its panic containment: the happy
/// path records what it already shipped, so user code that panics
/// mid-teardown cannot trigger a second terminal frame or a second close
/// notification.
#[derive(Default)]
pub(crate) struct StreamTerminal {
    /// A terminal frame (Done or Error) already reached the outbound
    /// channel. A cancelled stream never sets this.
    pub(crate) frame_sent: bool,
    /// `on_stream_close` already ran or is running. Marked before the hooks
    /// are driven so a panicking hook is never re-driven by containment.
    pub(crate) close_notified: bool,
}

/// Terminal state of a regular stream plus the chunk count the caller
/// projects into the Done frame's `tokens_generated`.
///
/// Python `collect_metrics` parity: the count is a per-stream parameter fed
/// directly into the Done metrics, never accumulated through the shared
/// metric channel — concurrent streams must not misattribute chunks to each
/// other. Counting rules (Python parity, verified per call site):
/// emitted chunks count; a mid-stream early frame counts as one more; an
/// open-time early response and an `on_error` replacement report zero.
pub(crate) struct StreamOutcome {
    pub(crate) termination: StreamTermination,
    pub(crate) tokens_generated: u64,
}

/// What one streamed output became after the callback chain.
pub(crate) enum ChunkOutcome {
    /// Encoded chunk ready for the wire.
    Emit(WorkerResponse),
    /// An `after_predict` hook short-circuited with a ready response: it
    /// ships as the final chunk and the stream closes with Done.
    Early(WorkerResponse),
    /// An error hook replaced a failure: the replacement ships as the final
    /// chunk and Done still goes out, but close hooks observe Error.
    Recovered(WorkerResponse),
}

/// Outcome of a custom route's pre-handler callback chain.
// Constructed once per route call and immediately destructured; boxing the
// request would only add an allocation to satisfy the lint.
#[allow(clippy::large_enum_variant)]
pub(crate) enum RouteDecoded {
    /// The (possibly callback-mutated) request for the route handler.
    Request(InboundRequest),
    /// A `before_decode_request` hook short-circuited with a ready response.
    Early(WorkerResponse),
}

/// Result of the unary pipeline when the caller needs the error-override
/// signal (Python `ctx.error_overridden`): the stream predict-fallback
/// ships the same chunk + Done either way, but close hooks observe `Error`
/// for an override.
pub(crate) enum UnaryOutcome {
    /// The pipeline produced the response without an error override.
    Clean(WorkerResponse),
    /// An `on_error` hook replaced a failure with this response.
    Overridden(WorkerResponse),
}

/// Runs one request through the backend pipeline and callback chain.
pub(crate) struct Pipeline<'a, B: Backend> {
    backend: &'a B,
    callbacks: &'a [Arc<dyn Callback<B>>],
    metrics: &'a MetricsHandle,
}

impl<'a, B: Backend> Pipeline<'a, B> {
    pub(crate) fn new(
        backend: &'a B,
        callbacks: &'a [Arc<dyn Callback<B>>],
        metrics: &'a MetricsHandle,
    ) -> Self {
        Self {
            backend,
            callbacks,
            metrics,
        }
    }

    /// Fire `on_error` on every callback and collect the response overrides
    /// (Python `run_on_error` parity: registration order, the last `Some`
    /// wins, and a failing hook is logged without masking the original
    /// error).
    ///
    /// The returned replacement already carries the ctx-accumulated headers
    /// (explicit response headers win) — this is the single merge point, so
    /// callers must not merge again. It is a per-call value, never stored,
    /// so an override cannot leak into a later request or batch item.
    pub(crate) async fn notify_error(
        &self,
        ctx: &RequestContext,
        error: &BackendError,
    ) -> Option<WorkerResponse> {
        let mut replacement = None;
        for callback in self.callbacks {
            match callback.on_error(ctx, error).await {
                Ok(Some(response)) => replacement = Some(response),
                Ok(None) => {}
                Err(hook_error) => {
                    tracing::warn!(%hook_error, "on_error hook failed");
                }
            }
        }
        replacement.map(|response| merge_ctx_headers(response, ctx))
    }

    /// Encode one already-produced output through the same tail as unary
    /// (`encode_response` + `after_encode_response`, then ctx headers). The
    /// context is mutable so terminal hooks can contribute response headers.
    /// An error overridden by an `on_error` hook comes back as
    /// [`ChunkOutcome::Recovered`]: the replacement is the final chunk.
    pub(crate) async fn encode_output(
        &self,
        output: B::Output,
        ctx: &mut RequestContext,
    ) -> Result<ChunkOutcome, BackendError> {
        match self.backend.encode_response(output, ctx).await {
            Ok(response) => self.finish_encoded(response, ctx).await,
            Err(error) => match self.notify_error(ctx, &error).await {
                Some(replacement) => Ok(ChunkOutcome::Recovered(replacement)),
                None => Err(error),
            },
        }
    }

    /// `before_decode_request` chain for a custom route (Python
    /// `Pipeline.run_route` parity): registration order, a `Respond`
    /// short-circuits ahead of the handler, and a hook failure fires
    /// `on_error` before propagating. Routes have no decode/predict stages,
    /// so `after_decode_request` and `after_predict` never run.
    pub(crate) async fn route_before_decode(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<RouteDecoded, BackendError> {
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(RouteDecoded::Early(merge_ctx_headers(response, ctx)));
                }
                Err(error) => {
                    return match self.notify_error(ctx, &error).await {
                        Some(replacement) => Ok(RouteDecoded::Early(replacement)),
                        None => Err(error),
                    };
                }
            }
        }
        Ok(RouteDecoded::Request(request))
    }

    /// Post-handler tail for a unary custom route. Python parity:
    /// `after_encode_response` runs exactly once per unary route and never
    /// for a streaming one (the handler's `StreamingResponse` is an early
    /// return there). The handler already encoded the response, so this is
    /// the shared post-encode tail. An `on_error` override collapses to the
    /// replacement response, exactly like an early outcome.
    pub(crate) async fn route_after_encode(
        &self,
        response: WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        match self.finish_encoded(response, ctx).await {
            Ok(ChunkOutcome::Emit(response))
            | Ok(ChunkOutcome::Early(response))
            | Ok(ChunkOutcome::Recovered(response)) => Ok(response),
            Err(error) => Err(error),
        }
    }

    /// Shared post-encode tail: `after_encode_response` hooks run in
    /// registration order over the unmerged response, then ctx headers merge
    /// in (Python `Pipeline.finalize` parity — the merge happens after the
    /// terminal chain, and explicit response headers win). A hook failure
    /// fires `on_error` and propagates, unless an `on_error` override
    /// replaces it — the replacement ships as the final chunk
    /// ([`ChunkOutcome::Recovered`]).
    async fn finish_encoded(
        &self,
        mut response: WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<ChunkOutcome, BackendError> {
        for callback in self.callbacks {
            if let Err(error) = callback.after_encode_response(&mut response, ctx).await {
                return match self.notify_error(ctx, &error).await {
                    Some(replacement) => Ok(ChunkOutcome::Recovered(replacement)),
                    None => Err(error),
                };
            }
        }
        Ok(ChunkOutcome::Emit(merge_ctx_headers(response, ctx)))
    }

    /// Run the per-output tail shared by every streaming shape:
    /// `after_predict` → `encode_response` → `after_encode_response`, in
    /// callback registration order (Python `Pipeline.postprocess` parity).
    ///
    /// A hook failure fires `on_error` and returns the error; the caller
    /// owns the terminal frame and `on_stream_close`. An `after_predict`
    /// `Respond` comes back as [`ChunkOutcome::Early`] so the caller can
    /// ship it as the final chunk and close with Done. An `on_error`
    /// replacement instead uses [`ChunkOutcome::Recovered`] so close hooks
    /// still observe the original error.
    pub(crate) async fn process_chunk(
        &self,
        mut output: B::Output,
        ctx: &mut RequestContext,
    ) -> Result<ChunkOutcome, BackendError> {
        // Python `postprocess` parity: the encode stage tag lands before the
        // `after_predict` chain, so an error hook sees which stage raised.
        ctx.stage = Some(PipelineStage::EncodeResponse);
        for callback in self.callbacks {
            match callback.after_predict(&mut output, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(ChunkOutcome::Early(merge_ctx_headers(response, ctx)));
                }
                Err(error) => {
                    return match self.notify_error(ctx, &error).await {
                        Some(replacement) => Ok(ChunkOutcome::Recovered(replacement)),
                        None => Err(error),
                    };
                }
            }
        }
        self.encode_output(output, ctx).await
    }

    /// Decode one inbound request for a model-controlled stream, running the
    /// same `before/after_decode_request` callbacks as `run_stream`. An early
    /// `Respond` comes back as [`DecodedStream::Early`]; an `on_error`
    /// replacement comes back as [`DecodedStream::Recovered`].
    pub(crate) async fn decode_stream(
        &self,
        request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<DecodedStream<B>, BackendError> {
        self.decode_stream_with_policy(request, ctx, true).await
    }

    /// Decode for a lifecycle path whose Python counterpart discards error
    /// replacements. Hooks still run for observation.
    pub(crate) async fn decode_stream_observe_only(
        &self,
        request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<DecodedStream<B>, BackendError> {
        self.decode_stream_with_policy(request, ctx, false).await
    }

    async fn decode_stream_with_policy(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
        allow_override: bool,
    ) -> Result<DecodedStream<B>, BackendError> {
        // Python `preprocess` parity: the decode stage tag lands before the
        // `before_decode_request` chain.
        ctx.stage = Some(PipelineStage::DecodeRequest);
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(DecodedStream::Early(merge_ctx_headers(response, ctx)));
                }
                Err(error) => {
                    return self.decode_error(ctx, error, allow_override).await;
                }
            }
        }
        let mut input = match self.backend.decode_request(request, ctx).await {
            Ok(StageOutcome::Value(input)) => input,
            Ok(StageOutcome::Early(response)) => {
                return Ok(DecodedStream::Early(merge_ctx_headers(response, ctx)));
            }
            Err(error) => return self.decode_error(ctx, error, allow_override).await,
        };
        for callback in self.callbacks {
            match callback.after_decode_request(&mut input, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(DecodedStream::Early(merge_ctx_headers(response, ctx)));
                }
                Err(error) => {
                    return self.decode_error(ctx, error, allow_override).await;
                }
            }
        }
        Ok(DecodedStream::Input(input))
    }

    async fn decode_error(
        &self,
        ctx: &RequestContext,
        error: BackendError,
        allow_override: bool,
    ) -> Result<DecodedStream<B>, BackendError> {
        let replacement = self.notify_error(ctx, &error).await;
        if allow_override {
            return replacement.map(DecodedStream::Recovered).ok_or(error);
        }
        Err(error)
    }

    /// Decode → predict → encode for one request. An `on_error` override of
    /// any failure replaces the error response with the hook's response
    /// (Python `run_single`'s `ctx.early = custom` parity).
    pub(crate) async fn run_unary(
        &self,
        request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        match self.run_unary_tracked(request, ctx).await? {
            UnaryOutcome::Clean(response) | UnaryOutcome::Overridden(response) => Ok(response),
        }
    }

    /// [`Self::run_unary`] plus the override signal the stream
    /// predict-fallback needs to pick its close reason (Python
    /// `ctx.error_overridden` parity).
    pub(crate) async fn run_unary_tracked(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<UnaryOutcome, BackendError> {
        // Python `preprocess` parity: the decode stage tag lands before the
        // `before_decode_request` chain.
        ctx.stage = Some(PipelineStage::DecodeRequest);
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(UnaryOutcome::Clean(merge_ctx_headers(response, ctx)));
                }
                Err(error) => {
                    return match self.notify_error(ctx, &error).await {
                        Some(replacement) => Ok(UnaryOutcome::Overridden(replacement)),
                        None => Err(error),
                    };
                }
            }
        }

        let mut input = match self.backend.decode_request(request, ctx).await {
            Ok(StageOutcome::Value(input)) => input,
            Ok(StageOutcome::Early(response)) => {
                return Ok(UnaryOutcome::Clean(merge_ctx_headers(response, ctx)));
            }
            Err(error) => {
                return match self.notify_error(ctx, &error).await {
                    Some(replacement) => Ok(UnaryOutcome::Overridden(replacement)),
                    None => Err(error),
                };
            }
        };
        for callback in self.callbacks {
            match callback.after_decode_request(&mut input, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(UnaryOutcome::Clean(merge_ctx_headers(response, ctx)));
                }
                Err(error) => {
                    return match self.notify_error(ctx, &error).await {
                        Some(replacement) => Ok(UnaryOutcome::Overridden(replacement)),
                        None => Err(error),
                    };
                }
            }
        }

        // Python `predict_value` parity: the predict stage tag lands before
        // the backend call so `on_error` sees it on a failure.
        ctx.stage = Some(PipelineStage::Predict);
        let output = match self.backend.predict(input, ctx).await {
            Ok(StageOutcome::Value(output)) => output,
            Ok(StageOutcome::Early(response)) => {
                return Ok(UnaryOutcome::Clean(merge_ctx_headers(response, ctx)));
            }
            Err(error) => {
                return match self.notify_error(ctx, &error).await {
                    Some(replacement) => Ok(UnaryOutcome::Overridden(replacement)),
                    None => Err(error),
                };
            }
        };
        // A unary early response and a normal response share one reply
        // shape, so both outcomes collapse to the response.
        match self.process_chunk(output, ctx).await {
            Ok(ChunkOutcome::Emit(response)) | Ok(ChunkOutcome::Early(response)) => {
                Ok(UnaryOutcome::Clean(response))
            }
            Ok(ChunkOutcome::Recovered(response)) => Ok(UnaryOutcome::Overridden(response)),
            Err(error) => Err(error),
        }
    }

    /// Decode → stream → encode each yielded output.
    ///
    /// Every terminal path fires `on_stream_close` exactly once: `Done` after
    /// the stream is exhausted, `Cancel` when the cancellation token flips,
    /// and `Error` on a failure or a deadline cut. The termination tells the
    /// caller whether to emit Done, nothing, or the runtime deadline frame.
    /// An `on_error` override of a failure ships as the final chunk followed
    /// by Done, while close hooks still observe Error (Python parity).
    // Test-only convenience over `run_stream_tracked`: production stream
    // drivers need the terminal record for panic containment, tests that
    // assert callback order do not.
    #[cfg(test)]
    pub(crate) async fn run_stream<F>(
        &self,
        request: InboundRequest,
        ctx: &mut RequestContext,
        emit: F,
    ) -> Result<StreamOutcome, BackendError>
    where
        F: FnMut(WorkerResponse),
    {
        let mut terminal = StreamTerminal::default();
        self.run_stream_tracked(request, ctx, emit, &mut terminal)
            .await
    }

    /// `run_stream` with terminal ownership exposed: every close notification
    /// is recorded on `terminal` before the hooks run, so a caller with panic
    /// containment can tell an undriven close apart from a panicking hook and
    /// never re-drive or double-drive `on_stream_close`.
    pub(crate) async fn run_stream_tracked<F>(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
        mut emit: F,
        terminal: &mut StreamTerminal,
    ) -> Result<StreamOutcome, BackendError>
    where
        F: FnMut(WorkerResponse),
    {
        // Emitted-chunk count for the Done metrics; the early/recovered
        // arms below override it to match the Python call sites.
        let mut tokens_generated = 0u64;
        // Python `preprocess` parity: the decode stage tag lands before the
        // `before_decode_request` chain. A uni-stream never tags `Predict`
        // (Python drives the generator outside `predict_value`).
        ctx.stage = Some(PipelineStage::DecodeRequest);
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    emit(merge_ctx_headers(response, ctx));
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Done)
                        .await;
                    return Ok(StreamOutcome {
                        termination: StreamTermination::Done,
                        tokens_generated,
                    });
                }
                Err(error) => return self.fail_stream(ctx, error, &mut emit, terminal).await,
            }
        }

        let mut input = match self.backend.decode_request(request, ctx).await {
            Ok(StageOutcome::Value(input)) => input,
            Ok(StageOutcome::Early(response)) => {
                emit(merge_ctx_headers(response, ctx));
                self.notify_close_tracked(terminal, ctx, StreamCloseReason::Done)
                    .await;
                return Ok(StreamOutcome {
                    termination: StreamTermination::Done,
                    tokens_generated,
                });
            }
            Err(error) => return self.fail_stream(ctx, error, &mut emit, terminal).await,
        };
        for callback in self.callbacks {
            match callback.after_decode_request(&mut input, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    emit(merge_ctx_headers(response, ctx));
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Done)
                        .await;
                    return Ok(StreamOutcome {
                        termination: StreamTermination::Done,
                        tokens_generated,
                    });
                }
                Err(error) => return self.fail_stream(ctx, error, &mut emit, terminal).await,
            }
        }

        // Python `_consume_stream` parity: the stats handle is installed
        // when the run starts consuming — after decode, before the backend
        // stream is created — so the stream snapshot and the close hooks
        // share the counters. The early/error paths above leave
        // `ctx.stream_stats` unset, exactly like Python (the stats dict
        // only exists once `_consume_stream` runs).
        let stats = StreamStats::default();
        ctx.stream_stats = Some(stats.clone());
        // The backend stream borrows its context for its whole lifetime, so
        // it gets a snapshot; the callback chain keeps the live context —
        // `after_predict` takes it by `&mut` between chunks.
        let stream_ctx = ctx.clone();
        let mut stream = self.backend.stream_predict(input, &stream_ctx);
        use futures::StreamExt;
        loop {
            // Cancellation and the deadline are checked between chunks, and
            // the wait for the next chunk is interruptible so a parked
            // generator cannot outlive either. `biased` keeps the outcome
            // deterministic when a chunk and a terminal condition are ready
            // together: the chunk is taken first, then the checks below
            // decide whether it may ship (Python ships the chunk that
            // crosses the deadline, and never ships after a cancel).
            let item = tokio::select! {
                biased;
                item = stream.next() => item,
                _ = ctx.cancellation.cancelled() => {
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Cancel)
                        .await;
                    return Ok(StreamOutcome {
                        termination: StreamTermination::Cancelled,
                        tokens_generated,
                    });
                }
                _ = wait_for_deadline(&ctx.meta) => {
                    // A spent deadline is an abnormal termination (Python
                    // parity): the caller emits the deadline stream error
                    // frame; the close reason is `Error`, and the on_error
                    // hooks stay silent (no exception was raised).
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Error)
                        .await;
                    return Ok(StreamOutcome {
                        termination: StreamTermination::Deadline,
                        tokens_generated,
                    });
                }
            };
            let Some(item) = item else {
                break;
            };
            if ctx.is_cancelled() {
                self.notify_close_tracked(terminal, ctx, StreamCloseReason::Cancel)
                    .await;
                return Ok(StreamOutcome {
                    termination: StreamTermination::Cancelled,
                    tokens_generated,
                });
            }
            let output = match item {
                Ok(output) => output,
                Err(error) => return self.fail_stream(ctx, error, &mut emit, terminal).await,
            };
            match self.process_chunk(output, ctx).await {
                Ok(ChunkOutcome::Emit(response)) => {
                    // Python increments the stats before the send; only an
                    // emitted chunk counts — an early frame or a recovered
                    // replacement ships outside the stats.
                    stats.record_chunk(response.content.len() as u64);
                    emit(response);
                    tokens_generated += 1;
                }
                Ok(ChunkOutcome::Early(response)) => {
                    // The early response is the final chunk: the stream ends
                    // cleanly with one Done and later chunks never ship. An
                    // early frame counts as one chunk (Python parity).
                    emit(response);
                    tokens_generated += 1;
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Done)
                        .await;
                    return Ok(StreamOutcome {
                        termination: StreamTermination::Done,
                        tokens_generated,
                    });
                }
                Ok(ChunkOutcome::Recovered(response)) => {
                    // Python sends the replacement and Done, but close hooks
                    // still observe that the stream ended through an error —
                    // and its recovered path passes no tokens.
                    emit(response);
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Error)
                        .await;
                    return Ok(StreamOutcome {
                        termination: StreamTermination::Done,
                        tokens_generated: 0,
                    });
                }
                Err(error) => {
                    self.notify_close_tracked(terminal, ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            }
            if deadline_passed(&ctx.meta) {
                self.notify_close_tracked(terminal, ctx, StreamCloseReason::Error)
                    .await;
                return Ok(StreamOutcome {
                    termination: StreamTermination::Deadline,
                    tokens_generated,
                });
            }
        }
        self.notify_close_tracked(terminal, ctx, StreamCloseReason::Done)
            .await;
        Ok(StreamOutcome {
            termination: StreamTermination::Done,
            tokens_generated,
        })
    }

    /// Terminal translation for a stream failure that fired `on_error`: a
    /// `on_error` override ships as the final chunk followed by Done, and
    /// close hooks observe Error; otherwise the caller emits the error frame.
    async fn fail_stream<F>(
        &self,
        ctx: &RequestContext,
        error: BackendError,
        emit: &mut F,
        terminal: &mut StreamTerminal,
    ) -> Result<StreamOutcome, BackendError>
    where
        F: FnMut(WorkerResponse),
    {
        if let Some(replacement) = self.notify_error(ctx, &error).await {
            emit(replacement);
            self.notify_close_tracked(terminal, ctx, StreamCloseReason::Error)
                .await;
            return Ok(StreamOutcome {
                termination: StreamTermination::Done,
                tokens_generated: 0,
            });
        }
        self.notify_close_tracked(terminal, ctx, StreamCloseReason::Error)
            .await;
        Err(error)
    }

    pub(crate) async fn notify_stream_close(
        &self,
        ctx: &RequestContext,
        reason: StreamCloseReason,
    ) {
        for callback in self.callbacks {
            callback.on_stream_close(ctx, reason).await;
        }
    }

    /// `notify_stream_close` with terminal ownership for panic containment:
    /// the record is marked before the first hook runs, so containment can
    /// tell an undriven close apart from a panicking hook and never
    /// re-drive or double-drive `on_stream_close`.
    async fn notify_close_tracked(
        &self,
        terminal: &mut StreamTerminal,
        ctx: &RequestContext,
        reason: StreamCloseReason,
    ) {
        terminal.close_notified = true;
        self.notify_stream_close(ctx, reason).await;
    }

    /// Decode each item, run the batch predict stage, then run every item
    /// through the postprocess chain.
    ///
    /// The predict stage keys on the declared batch capability (Python
    /// `has_batch_methods` parity): a backend that declares `batch` runs the
    /// native `batch` → `predict_batch` → `unbatch` chain — a failure there
    /// is a batch-level error and is never hidden by the fallback. A backend
    /// without the declaration runs `predict` per item concurrently, and
    /// each item's result (or error) keeps its request position.
    ///
    /// A per-item decode/postprocess failure only fails that item; a
    /// batch-level failure fails every item that reached it.
    pub(crate) async fn run_batch(
        &self,
        requests: Vec<InboundRequest>,
        ctxs: &mut [RequestContext],
    ) -> Vec<Result<WorkerResponse, BackendError>> {
        debug_assert_eq!(requests.len(), ctxs.len());
        let mut results: Vec<Option<Result<WorkerResponse, BackendError>>> =
            (0..requests.len()).map(|_| None).collect();
        let mut indices: Vec<usize> = Vec::with_capacity(requests.len());
        let mut inputs: Vec<B::Input> = Vec::with_capacity(requests.len());

        for (index, (mut request, ctx)) in requests.into_iter().zip(ctxs.iter_mut()).enumerate() {
            // A cancel that landed before this item's preprocessing starts
            // answers 504 for the item without running any user code.
            if ctx.cancellation.is_cancelled() {
                results[index] = Some(Err(BackendError::cancelled()));
                continue;
            }
            // Python `_handle_batch` parity: each item's decode runs through
            // `preprocess`, which tags the decode stage first.
            ctx.stage = Some(PipelineStage::DecodeRequest);
            let mut short_circuit = None;
            for callback in self.callbacks {
                match callback.before_decode_request(&mut request, ctx).await {
                    Ok(CallbackFlow::Continue) => {}
                    Ok(CallbackFlow::Respond(response)) => {
                        // Python `_handle_batch` ships a successful item with
                        // only its explicit response headers; ctx headers are
                        // not merged into batch items.
                        short_circuit = Some(Ok(response));
                        break;
                    }
                    Err(error) => {
                        let _ = self.notify_error(ctx, &error).await;
                        short_circuit = Some(Err(error));
                        break;
                    }
                }
            }
            if let Some(result) = short_circuit {
                results[index] = Some(result);
                continue;
            }

            match self.backend.decode_request(request, ctx).await {
                Ok(StageOutcome::Early(response)) => {
                    // Python `_handle_batch` parity: batch items keep only
                    // their explicit response headers.
                    results[index] = Some(Ok(response));
                }
                Ok(StageOutcome::Value(mut input)) => {
                    let mut rejected = None;
                    for callback in self.callbacks {
                        match callback.after_decode_request(&mut input, ctx).await {
                            Ok(CallbackFlow::Continue) => {}
                            Ok(CallbackFlow::Respond(response)) => {
                                // Python `_handle_batch` parity: batch items
                                // keep only their explicit response headers.
                                rejected = Some(Ok(response));
                                break;
                            }
                            Err(error) => {
                                let _ = self.notify_error(ctx, &error).await;
                                rejected = Some(Err(error));
                                break;
                            }
                        }
                    }
                    match rejected {
                        Some(result) => results[index] = Some(result),
                        None => {
                            // A cancel during preprocessing discards the
                            // decoded input instead of entering predict.
                            if ctx.cancellation.is_cancelled() {
                                results[index] = Some(Err(BackendError::cancelled()));
                            } else {
                                indices.push(index);
                                inputs.push(input);
                            }
                        }
                    }
                }
                Err(error) => {
                    let _ = self.notify_error(ctx, &error).await;
                    results[index] = Some(Err(error));
                }
            }
        }

        // Drop items cancelled before the predict stage; their siblings still
        // run. A cancel after this point cannot interrupt the single backend
        // batch call, so the item is answered 504 once predict returns.
        let mut kept_indices = Vec::with_capacity(indices.len());
        let mut kept_inputs = Vec::with_capacity(inputs.len());
        for (index, input) in indices.into_iter().zip(inputs) {
            if ctxs[index].cancellation.is_cancelled() {
                results[index] = Some(Err(BackendError::cancelled()));
            } else {
                kept_indices.push(index);
                kept_inputs.push(input);
            }
        }
        let (indices, inputs) = (kept_indices, kept_inputs);
        if inputs.is_empty() {
            return finish_batch(results);
        }

        let mut outputs: Vec<(usize, B::Output)> = Vec::with_capacity(indices.len());
        if B::CAPABILITIES.batch {
            match self.run_native_batch(&indices, inputs, ctxs).await {
                Ok(native_outputs) => outputs = native_outputs,
                Err(error) => return self.fail_batch(results, &indices, ctxs, error).await,
            }
        } else {
            // Per-item fallback (Python `asyncio.gather` parity): every
            // decoded item predicts concurrently, results keep the request
            // order, and a failed item notifies its own ctx only. Python
            // drives the fallback through `predict_value`, which tags the
            // single-item predict stage on each ctx.
            for index in &indices {
                ctxs[*index].stage = Some(PipelineStage::Predict);
            }
            let predictions = futures::future::join_all(indices.iter().copied().zip(inputs).map(
                |(index, input)| {
                    let ctx = &ctxs[index];
                    async move { (index, self.backend.predict(input, ctx).await) }
                },
            ))
            .await;
            for (index, prediction) in predictions {
                match prediction {
                    Ok(StageOutcome::Value(output)) => outputs.push((index, output)),
                    // Python parity: a batch item's early response is final;
                    // it skips postprocess and keeps only its own headers.
                    Ok(StageOutcome::Early(response)) => {
                        results[index] = Some(Ok(response));
                    }
                    Err(error) => {
                        // Python batch responses ignore error replacements:
                        // hooks still run for observation, but the item
                        // stays an error.
                        let _ = self.notify_error(&ctxs[index], &error).await;
                        results[index] = Some(Err(error));
                    }
                }
            }
        }

        for (index, output) in outputs {
            // A cancel that landed during predict discards this item's
            // computed output before postprocessing.
            results[index] = Some(if ctxs[index].cancellation.is_cancelled() {
                Err(BackendError::cancelled())
            } else {
                self.process_batch_item(output, &mut ctxs[index]).await
            });
        }

        finish_batch(results)
    }

    /// The declared-batch path: `batch` → `after_batch` → `predict_batch` →
    /// `unbatch` → arity check → `after_unbatch`. Any failure is batch-level
    /// and reported to every item that reached the stage.
    async fn run_native_batch(
        &self,
        indices: &[usize],
        inputs: Vec<B::Input>,
        ctxs: &mut [RequestContext],
    ) -> Result<Vec<(usize, B::Output)>, BackendError> {
        // Python `batch_predict` parity: every item that reached the batch
        // stage is tagged before `batch` runs, so a batch-level failure
        // reports `batch_predict` to each item's error hooks.
        for index in indices {
            ctxs[*index].stage = Some(PipelineStage::BatchPredict);
        }
        let fallback_cancellation = ctxs
            .first()
            .map(|ctx| ctx.cancellation.clone())
            .unwrap_or_default();

        // A `BatchContext` borrows the per-item contexts immutably, and the
        // data callbacks take them mutably; build a fresh view per backend
        // call instead of holding one across the chain.
        let mut batched = {
            let batch_ctx = BatchContext {
                requests: ctxs,
                metrics: self.metrics,
                cancellation: &fallback_cancellation,
            };
            self.backend.batch(inputs, &batch_ctx).await?
        };
        for callback in self.callbacks {
            callback.after_batch(ctxs, &mut batched).await?;
        }

        let batched_output = {
            let batch_ctx = BatchContext {
                requests: ctxs,
                metrics: self.metrics,
                cancellation: &fallback_cancellation,
            };
            self.backend.predict_batch(batched, &batch_ctx).await?
        };
        let mut outputs = {
            let batch_ctx = BatchContext {
                requests: ctxs,
                metrics: self.metrics,
                cancellation: &fallback_cancellation,
            };
            self.backend.unbatch(batched_output, &batch_ctx).await?
        };
        if outputs.len() != indices.len() {
            return Err(BackendError::internal(format!(
                "unbatch returned {} outputs for {} inputs",
                outputs.len(),
                indices.len()
            )));
        }
        for callback in self.callbacks {
            callback.after_unbatch(ctxs, &mut outputs).await?;
        }
        Ok(indices.iter().copied().zip(outputs).collect())
    }

    /// Per-item batch postprocess (Python `_handle_batch` parity):
    /// `after_predict` → `encode_response` → `after_encode_response`, with
    /// an `after_predict` short-circuit shipping as the item's response.
    ///
    /// This deliberately does not reuse [`Self::process_chunk`]: Python
    /// batch items do not merge ctx-accumulated headers into a successful
    /// response (those ride only the item's error frame), and an `on_error`
    /// replacement is observed by the hooks but discarded — the item stays
    /// an error with the original failure.
    async fn process_batch_item(
        &self,
        mut output: B::Output,
        ctx: &mut RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        // Python `postprocess` parity: the encode stage tag lands before the
        // `after_predict` chain.
        ctx.stage = Some(PipelineStage::EncodeResponse);
        for callback in self.callbacks {
            match callback.after_predict(&mut output, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => return Ok(response),
                Err(error) => {
                    let _ = self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }
        let mut response = match self.backend.encode_response(output, ctx).await {
            Ok(response) => response,
            Err(error) => {
                let _ = self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        for callback in self.callbacks {
            if let Err(error) = callback.after_encode_response(&mut response, ctx).await {
                let _ = self.notify_error(ctx, &error).await;
                return Err(error);
            }
        }
        // Deliberately no ctx header merge: Python `_handle_batch` ships a
        // successful item with only its explicit response headers, so adding
        // the merge here would create a divergence rather than fix one.
        Ok(response)
    }

    /// Batch-level failure (Python `batch_predict` exception parity): one
    /// `on_error` per item that reached the batch stage, each on its own ctx
    /// in item order, then every such item fails with the same error. Python
    /// batch responses ignore error replacements, so only observation hooks
    /// run here. Items that already failed (or short-circuited) before the
    /// batch stage keep their result and are not notified again.
    async fn fail_batch(
        &self,
        mut results: Vec<Option<Result<WorkerResponse, BackendError>>>,
        indices: &[usize],
        ctxs: &[RequestContext],
        error: BackendError,
    ) -> Vec<Result<WorkerResponse, BackendError>> {
        for index in indices {
            let _ = self.notify_error(&ctxs[*index], &error).await;
            if results[*index].is_none() {
                results[*index] = Some(Err(error.clone()));
            }
        }
        finish_batch(results)
    }
}

fn finish_batch(
    results: Vec<Option<Result<WorkerResponse, BackendError>>>,
) -> Vec<Result<WorkerResponse, BackendError>> {
    results
        .into_iter()
        .map(|result| {
            result.unwrap_or_else(|| Err(BackendError::internal("batch item was not run")))
        })
        .collect()
}

fn merge_ctx_headers(mut response: WorkerResponse, ctx: &RequestContext) -> WorkerResponse {
    // Explicit response headers win over callback-accumulated ones, matching
    // the Python pipeline's merge order.
    for (name, value) in &ctx.response_headers {
        if response.headers.get(name).is_none() {
            response.headers.insert(name.clone(), value.clone());
        }
    }
    response
}

#[cfg(test)]
mod tests {
    include!("pipeline_tests.rs");
    include!("pipeline_batch_tests.rs");
    include!("pipeline_stage_stats_tests.rs");
    include!("pipeline_early_return_tests.rs");
}
