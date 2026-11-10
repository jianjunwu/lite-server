//! Request pipeline execution shared by every dispatch shape.
//!
//! One implementation owns the order of backend calls and the callback chain,
//! so unary, batch, and streaming cannot drift in callback semantics.

use std::sync::Arc;

use crate::backend::Backend;
use crate::callback::{Callback, CallbackFlow, StreamCloseReason};
use crate::context::{BatchContext, RequestContext};
use crate::error::BackendError;
use crate::metrics::MetricsHandle;
use crate::wire::{InboundRequest, WorkerResponse};

/// Result of decoding a model-controlled stream request.
pub(crate) enum DecodedStream<B: Backend> {
    Input(B::Input),
    /// A callback short-circuited with a ready response.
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
            Ok(response) => merge_ctx_headers(response, ctx),
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        let mut response = response;
        for callback in self.callbacks {
            if let Err(error) = callback.after_encode_response(&mut response, ctx).await {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        }
        Ok(response)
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

        let mut output = match self.backend.predict(input, ctx).await {
            Ok(output) => output,
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        for callback in self.callbacks {
            match callback.after_predict(&mut output, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => return Ok(merge_ctx_headers(response, ctx)),
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    return Err(error);
                }
            }
        }

        let response = match self.backend.encode_response(output, ctx).await {
            Ok(response) => merge_ctx_headers(response, ctx),
            Err(error) => {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        };
        let mut response = response;
        for callback in self.callbacks {
            if let Err(error) = callback.after_encode_response(&mut response, ctx).await {
                self.notify_error(ctx, &error).await;
                return Err(error);
            }
        }
        Ok(response)
    }

    /// Decode → stream → encode each yielded output.
    ///
    /// Every terminal path fires `on_stream_close` exactly once: `Done` after
    /// the stream is exhausted, `Cancel` when the cancellation token flips,
    /// and `Error` on a failure. A cancelled stream emits no terminal frame.
    pub(crate) async fn run_stream<F>(
        &self,
        mut request: InboundRequest,
        ctx: &mut RequestContext,
        mut emit: F,
    ) -> Result<(), BackendError>
    where
        F: FnMut(WorkerResponse),
    {
        for callback in self.callbacks {
            match callback.before_decode_request(&mut request, ctx).await {
                Ok(CallbackFlow::Continue) => {}
                Ok(CallbackFlow::Respond(response)) => {
                    emit(merge_ctx_headers(response, ctx));
                    self.notify_stream_close(ctx, StreamCloseReason::Done).await;
                    return Ok(());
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
                    return Ok(());
                }
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            }
        }

        let mut stream = self.backend.stream(input, ctx);
        use futures::StreamExt;
        while let Some(item) = stream.next().await {
            if ctx.is_cancelled() {
                self.notify_stream_close(ctx, StreamCloseReason::Cancel)
                    .await;
                return Ok(());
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
            match self.backend.encode_response(output, ctx).await {
                Ok(response) => emit(merge_ctx_headers(response, ctx)),
                Err(error) => {
                    self.notify_error(ctx, &error).await;
                    self.notify_stream_close(ctx, StreamCloseReason::Error)
                        .await;
                    return Err(error);
                }
            }
        }
        self.notify_stream_close(ctx, StreamCloseReason::Done).await;
        Ok(())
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
                Err(error) => return fail_at_indices(results, &indices, error),
            }
        };
        for callback in self.callbacks {
            if let Err(error) = callback.after_batch(ctxs, &mut batched).await {
                return fail_at_indices(results, &indices, error);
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
                Err(error) => return fail_at_indices(results, &indices, error),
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
                Err(error) => return fail_at_indices(results, &indices, error),
            }
        };
        if outputs.len() != indices.len() {
            return fail_at_indices(
                results,
                &indices,
                BackendError::internal(format!(
                    "unbatch returned {} outputs for {} inputs",
                    outputs.len(),
                    indices.len()
                )),
            );
        }

        for callback in self.callbacks {
            if let Err(error) = callback.after_unbatch(ctxs, &mut outputs).await {
                return fail_at_indices(results, &indices, error);
            }
        }

        for (index, output) in indices.into_iter().zip(outputs) {
            results[index] = Some(self.backend.encode_response(output, &ctxs[index]).await);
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
