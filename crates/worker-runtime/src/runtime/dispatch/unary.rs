//! Unary inference and custom-route dispatch.

use super::*;

impl<B: Backend> RuntimeState<B> {
    pub(super) async fn handle_single(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        single: pb::SingleRequest,
    ) -> pb::Response {
        let meta = request_meta(&self.config, meta);
        let ctx_meta = meta.clone();

        // The server has already returned to the client at the deadline;
        // running the backend now only burns compute whose result nobody can
        // receive. Python `_handle_request_async` parity: this 504 precedes
        // everything, including the health probe — a probe whose deadline
        // already passed answers 504, not a synthetic Ok.
        if deadline_passed(&meta) {
            return error_response(
                uid,
                &BackendError::deadline_exceeded("request deadline elapsed before dispatch"),
            );
        }

        if meta.is_health_probe() {
            return ok_response(
                uid,
                worker_sdk::wire::WorkerResponse::json(&serde_json::json!({})).unwrap_or_else(
                    |_| worker_sdk::wire::WorkerResponse::new(Bytes::from_static(b"{}"), 200),
                ),
                None,
            );
        }

        // Register before any user code runs so a Cancel frame racing the
        // pipeline finds the uid; the guard reclaims the entry on every exit.
        let cancellation = self.register_inflight(&uid);
        let _registration = InflightRegistration::new(self, &uid);

        if let Some(operation) = meta.operation.clone() {
            if matches!(operation.as_str(), "chat" | "completions" | "embeddings") {
                return self
                    .handle_openai_unary(uid, &operation, single.data, meta, cancellation)
                    .await;
            }
        }

        // The ctx exists before the body parse so a malformed body can still
        // drive on_error with the request's own context (Python parity).
        let mut ctx = self.request_context(ctx_meta);
        ctx.cancellation = cancellation.clone();
        let payload = match inbound_payload(single.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => {
                // Python parity (`Pipeline.run_single`): the body parse sits
                // inside the pipeline's try, so a malformed body still drives
                // on_error before the error frame ships — and an `on_error`
                // override replaces that frame with the hook's response.
                let backend = self.backend.read().await;
                let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
                if let Some(replacement) = pipeline.notify_error(&ctx, &error).await {
                    return ok_response(uid, replacement, pb_metrics(&self.metrics));
                }
                return error_response_with_ctx(uid, &error, &ctx);
            }
        };
        let request = InboundRequest { payload, meta };

        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        // A cancel drops the pipeline future; async backends must therefore be
        // cancel-safe at their await points (a running synchronous call inside
        // a backend cannot be interrupted).
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(BackendError::cancelled()),
            result = pipeline.run_unary(request, &mut ctx) => result,
        };
        match result {
            Ok(response) => ok_response(uid, response, pb_metrics(&self.metrics)),
            Err(error) => error_response_with_ctx(uid, &error, &ctx),
        }
    }

    /// Dispatch one typed OpenAI unary request through the registered adapter.
    pub(super) async fn handle_openai_unary(
        &self,
        uid: String,
        operation: &str,
        data: Bytes,
        meta: RequestMeta,
        cancellation: Cancellation,
    ) -> pb::Response {
        let Some(adapter) = self.openai.as_ref() else {
            return error_response(uid, &BackendError::not_implemented("the OpenAI surface"));
        };
        let mut ctx = self.request_context(meta);
        ctx.cancellation = cancellation.clone();
        let invalid = |error: serde_json::Error| {
            BackendError::bad_request(format!("invalid {operation} request: {error}"))
        };
        // The typed adapter call is one await; race it so a cancel arriving
        // before or during it is honored without changing the response shape.
        let response = tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(BackendError::cancelled()),
            response = async {
                match operation {
                    "chat" => match serde_json::from_slice::<ChatRequest>(&data) {
                        Ok(request) => adapter.chat(request, &ctx).await.and_then(|response| {
                            encode_with_usage(
                                &ctx,
                                &response,
                                response.usage.as_ref().map(|usage| usage.prompt_tokens),
                                response.usage.as_ref().map(|usage| usage.completion_tokens),
                                "chat",
                            )
                        }),
                        Err(error) => Err(invalid(error)),
                    },
                    "completions" => match serde_json::from_slice::<CompletionRequest>(&data) {
                        Ok(request) => adapter
                            .completion(request, &ctx)
                            .await
                            .and_then(|response| {
                                encode_with_usage(
                                    &ctx,
                                    &response,
                                    response.usage.as_ref().map(|usage| usage.prompt_tokens),
                                    response.usage.as_ref().map(|usage| usage.completion_tokens),
                                    "completion",
                                )
                            }),
                        Err(error) => Err(invalid(error)),
                    },
                    "embeddings" => match serde_json::from_slice::<EmbeddingRequest>(&data) {
                        Ok(request) => adapter
                            .embeddings(request, &ctx)
                            .await
                            .and_then(|response| {
                                encode_with_usage(
                                    &ctx,
                                    &response,
                                    response.usage.as_ref().map(|usage| usage.prompt_tokens),
                                    None,
                                    "embedding",
                                )
                            }),
                        Err(error) => Err(invalid(error)),
                    },
                    other => Err(BackendError::not_implemented(other)),
                }
            } => response,
        };
        match response {
            Ok(bytes) => ok_response(
                uid,
                worker_sdk::wire::WorkerResponse::new(Bytes::from(bytes), 200),
                pb_metrics(&self.metrics),
            ),
            Err(error) => error_response(uid, &error),
        }
    }

    /// Handle a custom-route call.
    ///
    /// Python `Pipeline.run_route` parity: the body is decoded (JSON by
    /// default, raw for a declared non-JSON content type), the
    /// `before_decode_request` chain runs with mutation and short-circuit
    /// semantics, the handler runs, and a unary response passes through
    /// `after_encode_response` exactly once — a streaming route never does,
    /// and its chunks ship verbatim. `on_error` fires on callback and
    /// handler failures; `after_decode_request`/`after_predict` never run
    /// for routes.
    ///
    /// A unary reply goes back as one `SingleResponse`; a streaming reply is
    /// rendered as `StreamStart` (metadata from the first encoded response),
    /// chunk frames, and a terminal `StreamDone`. The core keys stream frames
    /// by `stream_id`, which the route path sets to the request uid.
    pub(super) async fn handle_route(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        route: pb::SingleRequest,
        outbound: &Outbound,
    ) -> Outcome {
        use futures::StreamExt;

        let meta = request_meta(&self.config, meta);
        // Python parity (`_handle_request_async`): the pre-dispatch deadline
        // 504 precedes body parsing, the callback chain, and the handler, and
        // no on_error fires — the pipeline is never entered.
        if deadline_passed(&meta) {
            return Outcome::Reply(error_response(
                uid,
                &BackendError::deadline_exceeded("request deadline elapsed before dispatch"),
            ));
        }
        // Unary `Cancel` frames address the request uid, so register it before
        // any user code; the same token also backs the route stream's
        // `StreamCancel` registration below. The guard reclaims it on every
        // exit path.
        let cancellation = self.register_inflight(&uid);
        let _registration = InflightRegistration::new(self, &uid);
        // The socket thread marks a route call in flight under its uid before
        // this task runs. The guard reclaims that mark on every exit before
        // the route registers its stream (the registration consumes it).
        let _opening = OpeningRegistration::new(self, &uid);
        // Body decoding precedes every callback (Python parity): a malformed
        // JSON body is a 400 with no callback involvement.
        let payload = match route_payload(&route.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => return Outcome::Reply(error_response(uid, &error)),
        };
        let original = payload.clone();
        let request = InboundRequest {
            payload,
            meta: meta.clone(),
        };
        let mut ctx = self.request_context(meta.clone());
        // Python parity: `@route` contexts carry `mode=None`, so callbacks
        // that skip streaming chunks still validate complete route responses.
        ctx.mode = RequestMode::Route;

        // A route stream is keyed by the request uid (the core's stream id
        // for routes) and must be cancellable before the first frame: the
        // core can cancel on its first-frame timeout while the handler is
        // still running. Reuse the in-flight token registered above, and let
        // an RAII guard reclaim the stream entry on every exit, including a
        // panic.
        ctx.cancellation = cancellation.clone();
        // A StreamCancel can win the race against this registration (the
        // receive loop handles it inline while this route call runs in its
        // own task). Abandon quietly in that case: the core already dropped
        // the stream, so no handler, callbacks, or reply run.
        if !self.register_stream(
            &uid,
            ActiveStream::Route {
                cancellation: cancellation.clone(),
            },
        ) {
            return Outcome::Consumed;
        }
        let _registration = RouteRegistration {
            state: self,
            uid: uid.clone(),
        };

        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);

        let request = match pipeline.route_before_decode(request, &mut ctx).await {
            Ok(RouteDecoded::Request(request)) => request,
            Ok(RouteDecoded::Early(response)) => {
                return Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
            }
            Err(error) => return Outcome::Reply(error_response_with_ctx(uid, &error, &ctx)),
        };

        // Callback mutations ride back into the raw body; an untouched
        // payload keeps the original bytes so the handler sees the exact
        // client body.
        let body = if request.payload == original {
            route.data
        } else {
            match encode_route_body(&request.payload) {
                Ok(body) => body,
                Err(error) => {
                    if let Some(replacement) = pipeline.notify_error(&ctx, &error).await {
                        return Outcome::Reply(ok_response(
                            uid,
                            replacement,
                            pb_metrics(&self.metrics),
                        ));
                    }
                    return Outcome::Reply(error_response_with_ctx(uid, &error, &ctx));
                }
            }
        };

        // Dispatch-relevant fields come from the pre-callback meta (Python:
        // the handler is looked up before the hooks run); only the body is
        // hook-mutable.
        let route_request = worker_sdk::route::RouteRequest {
            method: meta.method,
            path: meta.route.clone(),
            path_params: meta.path_params.clone(),
            query: meta.query.clone(),
            headers: meta.headers.clone(),
            body,
            meta: meta.clone(),
        };
        let server = server_proxy(&self.config, &meta);
        let route_ctx = worker_sdk::route::RouteContext {
            meta,
            path_params: route_request.path_params.clone(),
            query: route_request.query.clone(),
            headers: route_request.headers.clone(),
            server,
            metrics: self.metrics.clone(),
            cancellation: cancellation.clone(),
            state: ctx.state.clone(),
        };

        // A cancel may arrive before the handler is entered or while it runs;
        // the biased select observes an already-flipped token first. Dropping
        // the handler future requires cancel safety at its await points.
        let handler_result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                return Outcome::Reply(error_response_with_ctx(
                    uid,
                    &BackendError::cancelled(),
                    &ctx,
                ));
            }
            result = backend.handle_route(route_request, &route_ctx) => result,
        };
        match handler_result {
            Ok(worker_sdk::route::RouteResponse::Unary(response)) => {
                match pipeline.route_after_encode(response, &mut ctx).await {
                    Ok(response) => {
                        Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
                    }
                    Err(error) => Outcome::Reply(error_response_with_ctx(uid, &error, &ctx)),
                }
            }
            Ok(worker_sdk::route::RouteResponse::Stream(mut stream)) => {
                let mut started = false;
                loop {
                    // A cancel stops iteration between items: the core owns
                    // the terminal, so no Done/Error ships; the close hook
                    // observes Cancel and the RAII guard reclaims the
                    // registration when this returns.
                    let item = tokio::select! {
                        _ = cancellation.cancelled() => {
                            drop(stream);
                            pipeline
                                .notify_stream_close(&ctx, StreamCloseReason::Cancel)
                                .await;
                            return Outcome::Consumed;
                        }
                        item = stream.next() => item,
                    };
                    let Some(item) = item else {
                        break;
                    };
                    match item {
                        Ok(response) => {
                            if !started {
                                outbound
                                    .send(route_start_frame(&uid, &response, &ctx).encode_to_vec());
                                started = true;
                            }
                            outbound.send(stream_chunk_frame(&uid, response).encode_to_vec());
                        }
                        Err(error) => {
                            outbound
                                .send(stream_error_response(uid.clone(), &error).encode_to_vec());
                            // Python parity: a mid-iteration route stream
                            // error skips on_error but still closes the
                            // stream with the error reason.
                            pipeline
                                .notify_stream_close(&ctx, StreamCloseReason::Error)
                                .await;
                            return Outcome::Consumed;
                        }
                    }
                }
                // An empty stream still needs a start frame so the server can
                // build a response instead of waiting for the first chunk.
                if !started {
                    outbound.send(default_route_start_frame(&uid, &ctx).encode_to_vec());
                }
                // Python `_send_route_stream` parity: a streaming route ends
                // with a metrics-free Done; custom metrics stay buffered for
                // the next inference response.
                outbound.send(stream_done_frame(&uid, None).encode_to_vec());
                pipeline
                    .notify_stream_close(&ctx, StreamCloseReason::Done)
                    .await;
                Outcome::Consumed
            }
            Err(error) => {
                // Python `Pipeline.run_route` parity: an on_error hook that
                // returns a response replaces the error reply.
                if let Some(replacement) = pipeline.notify_error(&ctx, &error).await {
                    return Outcome::Reply(ok_response(
                        uid,
                        replacement,
                        pb_metrics(&self.metrics),
                    ));
                }
                Outcome::Reply(error_response_with_ctx(uid, &error, &ctx))
            }
        }
    }
}

/// Removes an in-flight open mark on drop for a route call that exits before
/// registering its stream (deadline, malformed body, or a panic).
struct OpeningRegistration<'a, B: Backend> {
    state: &'a RuntimeState<B>,
    uid: String,
}

impl<'a, B: Backend> OpeningRegistration<'a, B> {
    fn new(state: &'a RuntimeState<B>, uid: &str) -> Self {
        Self {
            state,
            uid: uid.to_string(),
        }
    }
}

impl<B: Backend> Drop for OpeningRegistration<'_, B> {
    fn drop(&mut self) {
        self.state.remove_opening(&self.uid);
    }
}

/// Reclaims a custom route's cancellation registration on every exit path
/// (unary reply, stream end, cancel, or a panic in user code).
struct RouteRegistration<'a, B: Backend> {
    state: &'a RuntimeState<B>,
    uid: String,
}

impl<B: Backend> Drop for RouteRegistration<'_, B> {
    fn drop(&mut self) {
        self.state.remove_stream(&self.uid);
    }
}

/// Build the loopback proxy for a route handler.
///
/// Without `--server-http` there is no core address to dial: hand the handler
/// an explicitly unavailable proxy that fails fast with an actionable error,
/// not an empty base that only fails once a request is attempted. The proxy
/// carries the current request's correlation context so cross-model loopback
/// calls join the originating trace and request id.
fn server_proxy(
    config: &worker_sdk::context::WorkerConfig,
    meta: &worker_sdk::wire::RequestMeta,
) -> worker_sdk::server_proxy::ServerProxy {
    let proxy = match config.server_http_base.as_deref() {
        Some(base) => worker_sdk::server_proxy::ServerProxy::new(base),
        None => worker_sdk::server_proxy::ServerProxy::unavailable(),
    };
    proxy
        .for_model(config.model.clone(), config.version.clone())
        .with_propagation(propagation_headers(meta))
}

/// Correlation headers forwarded onto a route handler's loopback calls. Both
/// request-id names carry the resolved id (matching Python); the W3C context
/// comes from the wire headers the core already injected for the active span.
fn propagation_headers(meta: &worker_sdk::wire::RequestMeta) -> Vec<(String, String)> {
    let mut headers = Vec::with_capacity(4);
    if !meta.request_id.is_empty() {
        let request_id = meta.request_id.clone();
        headers.push(("x-request-id".to_string(), request_id.clone()));
        headers.push(("x-client-request-id".to_string(), request_id));
    }
    for name in ["traceparent", "tracestate"] {
        if let Some(value) = meta.headers.get(name) {
            headers.push((name.to_string(), value.to_string()));
        }
    }
    headers
}

/// Serialize a typed OpenAI response and mirror its exact token usage into
/// the shared metrics channel, so the core can record model-reported counts
/// instead of estimates. Reporting after a successful encode keeps a failed
/// response from leaving usage buffered for the next request. Python's chat
/// adapters report usage at the same assembly point.
fn encode_with_usage<T: serde::Serialize>(
    ctx: &RequestContext,
    response: &T,
    prompt_tokens: Option<u32>,
    completion_tokens: Option<u32>,
    label: &str,
) -> Result<Vec<u8>, BackendError> {
    let bytes = serde_json::to_vec(response)
        .map_err(|error| BackendError::internal(format!("serialize {label} response: {error}")))?;
    ctx.metrics.report_token_usage(
        prompt_tokens.map(u64::from),
        completion_tokens.map(u64::from),
    );
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    include!("route_callback_tests.rs");
    include!("route_batch_tests.rs");
    include!("route_cancel_tests.rs");
    include!("route_server_proxy_tests.rs");

    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use worker_backend::StageOutcome;
    use worker_protocol::CapabilitySet;
    use worker_sdk::wire::WorkerResponse;

    struct Probe(Arc<AtomicBool>);

    impl Backend for Probe {
        type Input = ();
        type Output = ();
        type BatchedInput = ();
        type BatchedOutput = ();
        const CAPABILITIES: CapabilitySet = CapabilitySet::none();

        async fn decode_request(
            &self,
            _request: InboundRequest,
            _ctx: &RequestContext,
        ) -> Result<StageOutcome<Self::Input>, BackendError> {
            Ok(StageOutcome::Value(()))
        }

        async fn predict(
            &self,
            _input: Self::Input,
            _ctx: &RequestContext,
        ) -> Result<StageOutcome<Self::Output>, BackendError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(StageOutcome::Value(()))
        }

        async fn encode_response(
            &self,
            _output: Self::Output,
            _ctx: &RequestContext,
        ) -> Result<WorkerResponse, BackendError> {
            WorkerResponse::json(&serde_json::json!({}))
                .map_err(|error| BackendError::internal(error.to_string()))
        }
    }

    fn state(called: Arc<AtomicBool>) -> RuntimeState<Probe> {
        RuntimeState {
            backend: Arc::new(tokio::sync::RwLock::new(Probe(called))),
            callbacks: Arc::new(Vec::new()),
            metrics: MetricsHandle::default(),
            config: worker_sdk::context::WorkerConfig::default(),
            streams: std::sync::Mutex::new(HashMap::new()),
            inflight: std::sync::Mutex::new(HashMap::new()),
            cancel_tombstones: Default::default(),
            pending_commands: std::sync::Mutex::new(HashMap::new()),
            opening: std::sync::Mutex::new(std::collections::HashMap::new()),
            grace_tasks: Default::default(),
            cb: tokio::sync::Mutex::new(None),
            openai: None,
        }
    }

    #[tokio::test]
    async fn expired_deadline_skips_the_backend() {
        let called = Arc::new(AtomicBool::new(false));
        let state = state(called.clone());
        let meta = pb::RequestMeta {
            request_id: "deadline-test".to_string(),
            deadline_unix_ns: Some(1),
            ..Default::default()
        };
        let response = state
            .handle_single(
                "deadline-test".to_string(),
                Some(&meta),
                pb::SingleRequest {
                    data: Bytes::from_static(b"{}"),
                },
            )
            .await;

        assert!(
            !called.load(Ordering::SeqCst),
            "an expired request must not run the backend"
        );
        let Some(pb::response::Payload::Single(single)) = response.payload else {
            panic!("expected a single response");
        };
        assert_eq!(single.status_code, 504);
        assert_eq!(
            single.status.as_ref().map(|s| s.message.as_str()),
            Some("504")
        );
    }

    #[tokio::test]
    async fn expired_deadline_precedes_the_health_probe() {
        let called = Arc::new(AtomicBool::new(false));
        let state = state(called.clone());
        let meta = pb::RequestMeta {
            request_id: "probe-deadline".to_string(),
            deadline_unix_ns: Some(1),
            headers: [(
                worker_sdk::wire::HEALTH_PROBE_HEADER.to_string(),
                worker_sdk::wire::HEALTH_PROBE_VALUE.to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let response = state
            .handle_single(
                "probe-deadline".to_string(),
                Some(&meta),
                pb::SingleRequest { data: Bytes::new() },
            )
            .await;

        assert!(
            !called.load(Ordering::SeqCst),
            "an expired probe must not run the backend"
        );
        let Some(pb::response::Payload::Single(single)) = response.payload else {
            panic!("expected a single response");
        };
        assert_eq!(
            single.status_code, 504,
            "Python parity: the pre-dispatch deadline 504 precedes the health \
             probe shortcut"
        );
    }

    #[tokio::test]
    async fn health_probe_without_a_deadline_answers_ok() {
        let called = Arc::new(AtomicBool::new(false));
        let state = state(called.clone());
        let meta = pb::RequestMeta {
            request_id: "probe-live".to_string(),
            headers: [(
                worker_sdk::wire::HEALTH_PROBE_HEADER.to_string(),
                worker_sdk::wire::HEALTH_PROBE_VALUE.to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let response = state
            .handle_single(
                "probe-live".to_string(),
                Some(&meta),
                pb::SingleRequest { data: Bytes::new() },
            )
            .await;

        assert!(!called.load(Ordering::SeqCst));
        let Some(pb::response::Payload::Single(single)) = response.payload else {
            panic!("expected a single response");
        };
        assert_eq!(single.status_code, 200);
        assert_eq!(single.data.as_ref(), b"{}");
    }

    #[tokio::test]
    async fn unary_error_override_replaces_the_error_response() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let h = error_override_harness(&events, serde_json::json!({"custom": "unary"}));

        let response = h
            .state
            .handle_single(
                "unary-uid".to_string(),
                Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
                pb::SingleRequest {
                    data: Bytes::from_static(b"{\"fail\": true}"),
                },
            )
            .await;

        let single = single_of(Outcome::Reply(response));
        assert_eq!(single.status_code, 200);
        assert_eq!(single.status.as_ref().map(|s| s.code.as_str()), Some("Ok"));
        assert_eq!(single_body(&single), serde_json::json!({"custom": "unary"}));
        assert_eq!(
            recorded_route(&events),
            vec!["on_error:"],
            "on_error still fires exactly once before the override"
        );
    }

    #[tokio::test]
    async fn unary_invalid_json_error_override_replaces_the_error_response() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let h = error_override_harness(&events, serde_json::json!({"custom": "parse"}));

        let response = h
            .state
            .handle_single(
                "unary-uid".to_string(),
                Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
                pb::SingleRequest {
                    data: Bytes::from_static(b"{oops"),
                },
            )
            .await;

        let single = single_of(Outcome::Reply(response));
        assert_eq!(single.status_code, 200);
        assert_eq!(single_body(&single), serde_json::json!({"custom": "parse"}));
    }

    #[tokio::test]
    async fn route_handler_error_override_replaces_the_error_response() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let h = error_override_harness(&events, serde_json::json!({"custom": "route"}));

        let single = single_of(drive_route(&h, "GET", "/probe/fail", b"", &[]).await);

        assert_eq!(single.status_code, 200);
        assert_eq!(single_body(&single), serde_json::json!({"custom": "route"}));
        assert_eq!(
            recorded_route(&events),
            vec!["handler:/probe/fail", "on_error:"]
        );
    }

    #[tokio::test]
    async fn batch_item_error_override_is_observed_but_not_used() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let h = error_override_harness(&events, serde_json::json!({"custom": "item"}));

        let batch = drive_batch(
            &h,
            vec![
                batch_item("item-ok", br#"{"id": "ok"}"#),
                batch_item("item-bad", br#"{"id": "bad", "fail_encode": true}"#),
                batch_item("item-ok2", br#"{"id": "ok2"}"#),
            ],
        )
        .await;

        assert_eq!(batch.items[0].status_code, 0);
        assert_eq!(batch.items[1].status_code, 500);
        assert_eq!(batch.items[2].status_code, 0);
        let body: Value = serde_json::from_slice(&batch.items[1].data).unwrap();
        assert_eq!(body["error"]["message"], "encode failed");
        assert_eq!(
            recorded_route(&events),
            vec!["on_error:item-bad"],
            "Python still runs the hook but discards its batch-item replacement"
        );
    }

    #[tokio::test]
    async fn batch_level_error_override_is_observed_but_not_used() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let h = route_harness(
            &events,
            vec![Arc::new(ErrorProbe {
                events: Arc::clone(&events),
                fail_after_batch: true,
                override_body: Some(serde_json::json!({"custom": "batch"})),
            })],
        );

        let batch = drive_batch(
            &h,
            vec![
                batch_item("item-a", br#"{"id": "a"}"#),
                batch_item("item-b", br#"{"id": "b"}"#),
            ],
        )
        .await;

        for item in &batch.items {
            assert_eq!(item.status_code, 500);
            let body: Value = serde_json::from_slice(&item.data).unwrap();
            assert_eq!(body["error"]["message"], "after_batch rejected");
        }
        assert_eq!(
            recorded_route(&events),
            vec!["on_error:item-a", "on_error:item-b"],
            "one notification per item, in item order"
        );
    }
}
