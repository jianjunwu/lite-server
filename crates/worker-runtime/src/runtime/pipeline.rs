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

        let mut stream = self.backend.stream(input, ctx);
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
            match self.backend.encode_response(output, ctx).await {
                Ok(response) => emit(merge_ctx_headers(response, ctx)),
                Err(error) => {
                    self.notify_error(ctx, &error).await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use futures::stream::BoxStream;
    use serde_json::{json, Value};
    use worker_protocol::CapabilitySet;

    use worker_backend::callback::CallbackFlow;
    use worker_sdk::context::RequestContext;
    use worker_sdk::metrics::MetricsHandle;
    use worker_sdk::wire::{InboundPayload, InboundRequest, RequestMeta, WorkerResponse};

    #[derive(Default)]
    struct Echo;

    impl Backend for Echo {
        type Input = Value;
        type Output = Value;
        type BatchedInput = ();
        type BatchedOutput = ();
        const CAPABILITIES: CapabilitySet = CapabilitySet::none();

        async fn decode_request(
            &self,
            request: InboundRequest,
            _ctx: &RequestContext,
        ) -> Result<Self::Input, BackendError> {
            Ok(match request.payload {
                InboundPayload::Json(value) => value,
                _ => Value::Null,
            })
        }

        async fn predict(
            &self,
            input: Self::Input,
            _ctx: &RequestContext,
        ) -> Result<Self::Output, BackendError> {
            if input.get("fail").and_then(Value::as_bool).unwrap_or(false) {
                return Err(BackendError::model_error(
                    422,
                    "rejected",
                    "rejected by model",
                    Default::default(),
                ));
            }
            Ok(input)
        }

        async fn encode_response(
            &self,
            output: Self::Output,
            _ctx: &RequestContext,
        ) -> Result<WorkerResponse, BackendError> {
            WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
        }

        fn stream<'a>(
            &'a self,
            _input: Self::Input,
            _ctx: &'a RequestContext,
        ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
            Box::pin(futures::stream::iter([Ok(json!({"chunk": 1}))]))
        }
    }

    /// Records hook order and mutates data hooks.
    struct Recorder {
        events: Arc<Mutex<Vec<&'static str>>>,
        short_circuit: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl Callback<Echo> for Recorder {
        async fn before_decode_request(
            &self,
            _request: &mut InboundRequest,
            _ctx: &mut RequestContext,
        ) -> Result<CallbackFlow, BackendError> {
            self.events.lock().unwrap().push("before_decode_request");
            if self.short_circuit == Some("before_decode_request") {
                let response = WorkerResponse::json(&json!({"short": "circuit"}))
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                return Ok(CallbackFlow::Respond(response));
            }
            Ok(CallbackFlow::Continue)
        }

        async fn after_decode_request(
            &self,
            input: &mut Value,
            _ctx: &mut RequestContext,
        ) -> Result<CallbackFlow, BackendError> {
            self.events.lock().unwrap().push("after_decode_request");
            if let Some(object) = input.as_object_mut() {
                object.insert("decoded_by".to_string(), json!("callback"));
            }
            Ok(CallbackFlow::Continue)
        }

        async fn after_predict(
            &self,
            output: &mut Value,
            ctx: &mut RequestContext,
        ) -> Result<CallbackFlow, BackendError> {
            self.events.lock().unwrap().push("after_predict");
            if let Some(object) = output.as_object_mut() {
                object.insert("predicted_by".to_string(), json!("callback"));
            }
            ctx.response_headers
                .insert("x-callback".to_string(), "1".to_string());
            Ok(CallbackFlow::Continue)
        }

        async fn after_encode_response(
            &self,
            response: &mut WorkerResponse,
            _ctx: &RequestContext,
        ) -> Result<(), BackendError> {
            self.events.lock().unwrap().push("after_encode_response");
            response.headers.insert("x-encoded", "1");
            Ok(())
        }

        async fn on_error(&self, _ctx: &RequestContext, _error: &BackendError) {
            self.events.lock().unwrap().push("on_error");
        }

        async fn on_stream_close(&self, _ctx: &RequestContext, _reason: StreamCloseReason) {
            self.events.lock().unwrap().push("on_stream_close");
        }
    }

    fn request(payload: Value) -> InboundRequest {
        InboundRequest {
            payload: InboundPayload::Json(payload),
            meta: RequestMeta::default(),
        }
    }

    fn recorder(
        events: &Arc<Mutex<Vec<&'static str>>>,
        short: Option<&'static str>,
    ) -> Arc<Recorder> {
        Arc::new(Recorder {
            events: Arc::clone(events),
            short_circuit: short,
        })
    }

    #[tokio::test]
    async fn unary_runs_hooks_in_order_and_merges_their_outputs() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![recorder(&events, None)];
        let backend = Echo;
        let metrics = MetricsHandle::new();
        let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
        let mut ctx = RequestContext::default();

        let response = pipeline
            .run_unary(request(json!({"input": 21})), &mut ctx)
            .await
            .expect("unary");
        let body: Value = serde_json::from_slice(&response.data).unwrap();
        assert_eq!(body["input"], json!(21));
        assert_eq!(body["decoded_by"], json!("callback"));
        assert_eq!(body["predicted_by"], json!("callback"));
        assert_eq!(response.headers.get("x-encoded"), Some("1"));
        assert_eq!(
            response.headers.get("x-callback"),
            Some("1"),
            "ctx headers merge into the response"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "before_decode_request",
                "after_decode_request",
                "after_predict",
                "after_encode_response"
            ]
        );
    }

    #[tokio::test]
    async fn a_respond_hook_short_circuits_the_pipeline() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let callbacks: Vec<Arc<dyn Callback<Echo>>> =
            vec![recorder(&events, Some("before_decode_request"))];
        let backend = Echo;
        let metrics = MetricsHandle::new();
        let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
        let mut ctx = RequestContext::default();

        let response = pipeline
            .run_unary(request(json!({"input": 1})), &mut ctx)
            .await
            .expect("short circuit");
        let body: Value = serde_json::from_slice(&response.data).unwrap();
        assert_eq!(body, json!({"short": "circuit"}));
        assert_eq!(*events.lock().unwrap(), vec!["before_decode_request"]);
    }

    #[tokio::test]
    async fn a_predict_error_fires_on_error_and_no_encode_hook() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![recorder(&events, None)];
        let backend = Echo;
        let metrics = MetricsHandle::new();
        let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
        let mut ctx = RequestContext::default();

        let error = pipeline
            .run_unary(request(json!({"fail": true})), &mut ctx)
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(422));
        assert_eq!(
            *events.lock().unwrap(),
            vec!["before_decode_request", "after_decode_request", "on_error"]
        );
    }

    #[tokio::test]
    async fn streaming_fires_on_stream_close_exactly_once() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![recorder(&events, None)];
        let backend = Echo;
        let metrics = MetricsHandle::new();
        let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
        let mut ctx = RequestContext::default();
        let mut chunks = Vec::new();

        pipeline
            .run_stream(request(json!({"input": 1})), &mut ctx, |response| {
                chunks.push(response)
            })
            .await
            .expect("stream");

        assert_eq!(chunks.len(), 1);
        assert_eq!(
            events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| **event == "on_stream_close")
                .count(),
            1
        );
    }
}
