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

        if meta.is_health_probe() {
            return ok_response(
                uid,
                worker_sdk::wire::WorkerResponse::json(&serde_json::json!({})).unwrap_or_else(
                    |_| worker_sdk::wire::WorkerResponse::new(Bytes::from_static(b"{}"), 200),
                ),
                None,
            );
        }

        // The server has already returned to the client at the deadline;
        // running the backend now only burns compute whose result nobody can
        // receive.
        if deadline_passed(&meta) {
            return error_response(
                uid,
                &BackendError::deadline_exceeded("request deadline elapsed before dispatch"),
            );
        }

        if let Some(operation) = meta.operation.clone() {
            if matches!(operation.as_str(), "chat" | "completions" | "embeddings") {
                return self
                    .handle_openai_unary(uid, &operation, single.data, meta)
                    .await;
            }
        }

        let payload = match inbound_payload(single.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => return error_response(uid, &error),
        };
        let request = InboundRequest { payload, meta };

        let mut ctx = self.request_context(ctx_meta);
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        match pipeline.run_unary(request, &mut ctx).await {
            Ok(response) => ok_response(uid, response, pb_metrics(&self.metrics)),
            Err(error) => error_response(uid, &error),
        }
    }

    /// Dispatch one typed OpenAI unary request through the registered adapter.
    pub(super) async fn handle_openai_unary(
        &self,
        uid: String,
        operation: &str,
        data: Bytes,
        meta: RequestMeta,
    ) -> pb::Response {
        let Some(adapter) = self.openai.as_ref() else {
            return error_response(uid, &BackendError::unsupported("the OpenAI surface"));
        };
        let ctx = self.request_context(meta);
        let invalid = |error: serde_json::Error| {
            BackendError::invalid_request(format!("invalid {operation} request: {error}"))
        };
        let response = match operation {
            "chat" => match serde_json::from_slice::<ChatRequest>(&data) {
                Ok(request) => adapter.chat(request, &ctx).await.and_then(|response| {
                    serde_json::to_vec(&response).map_err(|error| {
                        BackendError::internal(format!("serialize chat response: {error}"))
                    })
                }),
                Err(error) => Err(invalid(error)),
            },
            "completions" => match serde_json::from_slice::<CompletionRequest>(&data) {
                Ok(request) => adapter
                    .completion(request, &ctx)
                    .await
                    .and_then(|response| {
                        serde_json::to_vec(&response).map_err(|error| {
                            BackendError::internal(format!(
                                "serialize completion response: {error}"
                            ))
                        })
                    }),
                Err(error) => Err(invalid(error)),
            },
            "embeddings" => match serde_json::from_slice::<EmbeddingRequest>(&data) {
                Ok(request) => adapter
                    .embeddings(request, &ctx)
                    .await
                    .and_then(|response| {
                        serde_json::to_vec(&response).map_err(|error| {
                            BackendError::internal(format!("serialize embedding response: {error}"))
                        })
                    }),
                Err(error) => Err(invalid(error)),
            },
            other => Err(BackendError::unsupported(other)),
        };
        match response {
            Ok(bytes) => ok_response(
                uid,
                worker_sdk::wire::WorkerResponse::new(Bytes::from(bytes), 200),
                None,
            ),
            Err(error) => error_response(uid, &error),
        }
    }

    /// Handle a custom-route call.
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
        let request = worker_sdk::routes::RouteRequest {
            method: meta.method,
            path: meta.route.clone(),
            path_params: meta.path_params.clone(),
            query: meta.query.clone(),
            headers: meta.headers.clone(),
            body: route.data,
            meta: meta.clone(),
        };
        let ctx = worker_sdk::routes::RouteContext {
            meta: meta.clone(),
            path_params: request.path_params.clone(),
            query: request.query.clone(),
            headers: request.headers.clone(),
            server: worker_sdk::routes::ServerProxy::new(
                self.config.server_http_base.clone().unwrap_or_default(),
            )
            .for_model(self.config.model.clone(), self.config.version.clone()),
            metrics: self.metrics.clone(),
            cancellation: Cancellation::default(),
        };

        let backend = self.backend.read().await;
        match backend.handle_route(request, &ctx).await {
            Ok(worker_sdk::routes::RouteResponse::Unary(response)) => {
                Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
            }
            Ok(worker_sdk::routes::RouteResponse::Stream(mut stream)) => {
                let mut started = false;
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(response) => {
                            if !started {
                                outbound.send(route_start_frame(&uid, &response).encode_to_vec());
                                started = true;
                            }
                            outbound.send(stream_chunk_frame(&uid, response).encode_to_vec());
                        }
                        Err(error) => {
                            outbound
                                .send(stream_error_response(uid.clone(), &error).encode_to_vec());
                            return Outcome::Consumed;
                        }
                    }
                }
                // An empty stream still needs a start frame so the server can
                // build a response instead of waiting for the first chunk.
                if !started {
                    outbound.send(default_route_start_frame(&uid).encode_to_vec());
                }
                outbound.send(stream_done_frame(&uid, pb_metrics(&self.metrics)).encode_to_vec());
                Outcome::Consumed
            }
            Err(error) => Outcome::Reply(error_response(uid, &error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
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
        ) -> Result<Self::Input, BackendError> {
            Ok(())
        }

        async fn predict(
            &self,
            _input: Self::Input,
            _ctx: &RequestContext,
        ) -> Result<Self::Output, BackendError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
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
            pending_commands: std::sync::Mutex::new(HashMap::new()),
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
}
