//! Request pipeline execution shared by every dispatch shape.
//!
//! One implementation owns the order of backend calls and the callback chain,
//! so unary, batch, and streaming cannot drift in callback semantics.

use std::sync::Arc;

use worker_backend::backend::Backend;
use worker_backend::callback::{Callback, CallbackFlow, StreamCloseReason};
use worker_sdk::context::{BatchContext, RequestContext};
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

/// What one streamed output became after the callback chain.
pub(crate) enum ChunkOutcome {
    /// Encoded chunk ready for the wire.
    Emit(WorkerResponse),
    /// An `after_predict` hook short-circuited with a ready response: it
    /// ships as the final chunk and the stream ends cleanly with Done.
    Early(WorkerResponse),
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

    pub(crate) async fn notify_error(&self, ctx: &RequestContext, error: &BackendError) {
        for callback in self.callbacks {
            callback.on_error(ctx, error).await;
        }
    }

    /// Encode one already-produced output through the same tail as unary
    /// (`encode_response` + `after_encode_response` + ctx headers). Model-
    /// controlled streams (bidi/decoupled) call this per pushed output.
    pub(crate) async fn encode_output(
        &self,
        output: B::Output,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        let response = match self.backend.encode_response(output, ctx).await {
            Ok(response) => response,
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        self.finish_encoded(response, ctx).await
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
                    return Ok(RouteDecoded::Early(merge_ctx_headers(response, ctx)))
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }
        Ok(RouteDecoded::Request(request))
    }

    /// Post-handler tail for a unary custom route. Python parity:
    /// `after_encode_response` runs exactly once per unary route and never
    /// for a streaming one (the handler's `StreamingResponse` is an early
    /// return there). The handler already encoded the response, so this is
    /// the shared post-encode tail.
    pub(crate) async fn route_after_encode(
        &self,
        response: WorkerResponse,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        self.finish_encoded(response, ctx).await
    }

    /// Shared post-encode tail: ctx headers merge into the encoded
    /// response, then `after_encode_response` hooks run in registration
    /// order. A hook failure fires `on_error` and propagates.
    async fn finish_encoded(
        &self,
        response: WorkerResponse,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        let mut response = merge_ctx_headers(response, ctx);
        for callback in self.callbacks {
            if let Err(error) = callback.after_encode_response(&mut response, ctx).await {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        }
        Ok(response)
    }

    /// Run the per-output tail shared by every streaming shape:
    /// `after_predict` → `encode_response` → `after_encode_response`, in
    /// callback registration order (Python `Pipeline.postprocess` parity).
    ///
    /// A hook failure fires `on_error` and returns the error; the caller
    /// owns the terminal frame and `on_stream_close`. An `after_predict`
    /// `Respond` comes back as [`ChunkOutcome::Early`] so the caller can
    /// ship it as the final chunk and close the stream with Done.
    pub(crate) async fn process_chunk(
        &self,
        mut output: B::Output,
        ctx: &mut RequestContext,
    ) -> Result<ChunkOutcome, BackendError> {
        for callback in self.callbacks {
            match callback.after_predict(&mut output, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(ChunkOutcome::Early(merge_ctx_headers(response, ctx)))
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }
        self.encode_output(output, ctx)
            .await
            .map(ChunkOutcome::Emit)
    }

    /// Decode one inbound request for a model-controlled stream, running the
    /// same `before/after_decode_request` callbacks as `run_stream`. An early
    /// `Respond` short-circuits with an encoded response.
    pub(crate) async fn decode_stream(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<DecodedStream<B>, BackendError> {
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(DecodedStream::Early(merge_ctx_headers(response, ctx)))
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }
        let mut input = match self.backend.decode_request(request, ctx).await {
            Ok(input) => input,
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        for callback in self.callbacks {
            match callback.after_decode_request(&mut input, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    return Ok(DecodedStream::Early(merge_ctx_headers(response, ctx)))
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }
        Ok(DecodedStream::Input(input))
    }

    /// Decode → predict → encode for one request.
    pub(crate) async fn run_unary(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => return Ok(merge_ctx_headers(response, ctx)),
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }

        let mut input = match self.backend.decode_request(request, ctx).await {
            Ok(input) => input,
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        for callback in self.callbacks {
            match callback.after_decode_request(&mut input, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => return Ok(merge_ctx_headers(response, ctx)),
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }

        let output = match self.backend.predict(input, ctx).await {
            Ok(output) => output,
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        // A unary early response and a normal response share one reply
        // shape, so both outcomes collapse to the response.
        match self.process_chunk(output, ctx).await {
            Ok(ChunkOutcome::Emit(response)) | Ok(ChunkOutcome::Early(response)) => Ok(response),
            Err(error) => Err(error),
        }
    }

    /// Decode → stream → encode each yielded output.
    ///
    /// Every terminal path fires `on_stream_close` exactly once: `Done` after
    /// the stream is exhausted, `Cancel` when the cancellation token flips,
    /// and `Error` on a failure or a deadline cut. The termination tells the
    /// caller whether to emit Done, nothing, or the runtime deadline frame.
    pub(crate) async fn run_stream<F>(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
        mut emit: F,
    ) -> Result<StreamTermination, BackendError>
    where
        F: FnMut(WorkerResponse),
    {
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    emit(merge_ctx_headers(response, ctx));
                    self.notify_stream_close(ctx, StreamCloseReason::Done).await;
                    return Ok(StreamTermination::Done);
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            }
        }

        let mut input = match self.backend.decode_request(request, ctx).await {
            Ok(input) => input,
            Err(error) => {
                self.notify_error(ctx, &error).await;
                self.notify_stream_close(ctx, StreamCloseReason::Error)
                    .await;
                return Err(error);
            }
        };
        for callback in self.callbacks {
            match callback.after_decode_request(&mut input, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    emit(merge_ctx_headers(response, ctx));
                    self.notify_stream_close(ctx, StreamCloseReason::Done).await;
                    return Ok(StreamTermination::Done);
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            }
        }

        // The backend stream borrows its context for its whole lifetime, so
        // it gets a snapshot; the callback chain keeps the live context —
        // `after_predict` takes it by `&mut` between chunks.
        let stream_ctx = ctx.clone();
        let mut stream = self.backend.stream(input, &stream_ctx);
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
                    self.notify_stream_close(ctx, StreamCloseReason::Cancel)
                        .await;
                    return Ok(StreamTermination::Cancelled);
                }
                _ = wait_for_deadline(&ctx.meta) => {
                    // A spent deadline is an abnormal termination (Python
                    // parity): the caller emits the deadline stream error
                    // frame; the close reason is `Error`, and the on_error
                    // hooks stay silent (no exception was raised).
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Ok(StreamTermination::Deadline);
                }
            };
            let Some(item) = item else {
                break;
            };
            if ctx.is_cancelled() {
                self.notify_stream_close(ctx, StreamCloseReason::Cancel)
                    .await;
                return Ok(StreamTermination::Cancelled);
            }
            let output = match item {
                Ok(output) => output,
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            };
            match self.process_chunk(output, ctx).await {
                Ok(ChunkOutcome::Emit(response)) => emit(response),
                Ok(ChunkOutcome::Early(response)) => {
                    // The early response is the final chunk: the stream ends
                    // cleanly with one Done and later chunks never ship.
                    emit(response);
                    self.notify_stream_close(ctx, StreamCloseReason::Done).await;
                    return Ok(StreamTermination::Done);
                }
                Err(error) => {
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            }
            if deadline_passed(&ctx.meta) {
                self.notify_stream_close(ctx, StreamCloseReason::Error)
                    .await;
                return Ok(StreamTermination::Deadline);
            }
        }
        self.notify_stream_close(ctx, StreamCloseReason::Done).await;
        Ok(StreamTermination::Done)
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

    /// Decode each item, run one batched predict, then unbatch and encode.
    ///
    /// A per-item decode/encode failure only fails that item; a batch-level
    /// failure fails every item that reached it.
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
            let mut short_circuit = None;
            for callback in self.callbacks {
                match callback.before_decode_request(&mut request, ctx).await {
                    Ok(CallbackFlow::Continue) => {}
                    Ok(CallbackFlow::Respond(response)) => {
                        short_circuit = Some(Ok(merge_ctx_headers(response, ctx)));
                        break;
                    }
                    Err(error) => {
                        self.notify_error(ctx, &error).await;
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
                Ok(mut input) => {
                    let mut rejected = None;
                    for callback in self.callbacks {
                        match callback.after_decode_request(&mut input, ctx).await {
                            Ok(CallbackFlow::Continue) => {}
                            Ok(CallbackFlow::Respond(response)) => {
                                rejected = Some(Ok(merge_ctx_headers(response, ctx)));
                                break;
                            }
                            Err(error) => {
                                self.notify_error(ctx, &error).await;
                                rejected = Some(Err(error));
                                break;
                            }
                        }
                    }
                    match rejected {
                        Some(result) => results[index] = Some(result),
                        None => {
                            indices.push(index);
                            inputs.push(input);
                        }
                    }
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    results[index] = Some(Err(error));
                }
            }
        }

        if inputs.is_empty() {
            return finish_batch(results);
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
            match self.backend.batch(inputs, &batch_ctx).await {
                Ok(batched) => batched,
                Err(error) => return self.fail_batch(results, &indices, ctxs, error).await,
            }
        };
        for callback in self.callbacks {
            if let Err(error) = callback.after_batch(ctxs, &mut batched).await {
                return self.fail_batch(results, &indices, ctxs, error).await;
            }
        }

        let batched_output = {
            let batch_ctx = BatchContext {
                requests: ctxs,
                metrics: self.metrics,
                cancellation: &fallback_cancellation,
            };
            match self.backend.predict_batch(batched, &batch_ctx).await {
                Ok(output) => output,
                Err(error) => return self.fail_batch(results, &indices, ctxs, error).await,
            }
        };
        let mut outputs = {
            let batch_ctx = BatchContext {
                requests: ctxs,
                metrics: self.metrics,
                cancellation: &fallback_cancellation,
            };
            match self.backend.unbatch(batched_output, &batch_ctx).await {
                Ok(outputs) => outputs,
                Err(error) => return self.fail_batch(results, &indices, ctxs, error).await,
            }
        };
        if outputs.len() != indices.len() {
            return self
                .fail_batch(
                    results,
                    &indices,
                    ctxs,
                    BackendError::internal(format!(
                        "unbatch returned {} outputs for {} inputs",
                        outputs.len(),
                        indices.len()
                    )),
                )
                .await;
        }

        for callback in self.callbacks {
            if let Err(error) = callback.after_unbatch(ctxs, &mut outputs).await {
                return self.fail_batch(results, &indices, ctxs, error).await;
            }
        }

        for (index, output) in indices.into_iter().zip(outputs) {
            let encoded = self.backend.encode_response(output, &ctxs[index]).await;
            // Python `_handle_batch` parity: a per-item encode failure drives
            // on_error on that item's ctx only.
            if let Err(error) = &encoded {
                self.notify_error(&ctxs[index], error).await;
            }
            results[index] = Some(encoded);
        }

        finish_batch(results)
    }

    /// Batch-level failure (Python `batch_predict` exception parity): one
    /// `on_error` per item that reached the batch stage, each on its own ctx
    /// in item order, then every such item fails with the same error. Items
    /// that already failed (or short-circuited) before the batch stage keep
    /// their result and are not notified again.
    async fn fail_batch(
        &self,
        results: Vec<Option<Result<WorkerResponse, BackendError>>>,
        indices: &[usize],
        ctxs: &[RequestContext],
        error: BackendError,
    ) -> Vec<Result<WorkerResponse, BackendError>> {
        for index in indices {
            self.notify_error(&ctxs[*index], &error).await;
        }
        fail_at_indices(results, indices, error)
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

fn fail_at_indices(
    mut results: Vec<Option<Result<WorkerResponse, BackendError>>>,
    indices: &[usize],
    error: BackendError,
) -> Vec<Result<WorkerResponse, BackendError>> {
    for index in indices {
        if results[*index].is_none() {
            results[*index] = Some(Err(error.clone()));
        }
    }
    finish_batch(results)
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
}
