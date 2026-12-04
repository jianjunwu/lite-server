//! Streaming dispatch: SSE/decoupled/bidi frames and stream commands.

use super::*;

impl<B: Backend> RuntimeState<B> {
    pub(super) async fn handle_stream(
        self: &Arc<Self>,
        stream: pb::StreamRequest,
        outbound: &Outbound,
    ) -> Outcome {
        let stream_id = stream.stream_id.clone();
        match stream.action {
            Some(pb::stream_request::Action::Open(open)) => {
                self.open_stream(stream_id, open, outbound).await;
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Cancel(cancel)) => {
                // grace_ms (proto3 optional presence): a value > 0 asks the
                // worker to let the model wrap up and end the stream itself
                // within the window; absent or 0 keeps the legacy immediate
                // cancel.
                match cancel.grace_ms.filter(|grace| *grace > 0) {
                    Some(grace_ms) => self.grace_cancel_stream(&stream_id, grace_ms),
                    None => self.cancel_stream(&stream_id),
                }
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Close(_)) => {
                // The socket thread already queued this close in stream order.
                // A bidi session consumes it; every other stream shape treats
                // close as a cancel. An absent session means the open is still
                // in flight, so the queue keeps the close for it.
                let bidi_or_opening = {
                    let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
                    matches!(
                        streams.get(&stream_id),
                        Some(ActiveStream::Bidi { .. }) | None
                    )
                };
                if bidi_or_opening {
                    self.flush_pending_commands(&stream_id);
                } else {
                    self.cancel_stream(&stream_id);
                }
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Chunk(_)) => {
                // Queued in receive order by the socket thread; deliver it to
                // a live session now, or let a still-opening session drain it.
                self.flush_pending_commands(&stream_id);
                Outcome::Consumed
            }
            None => Outcome::Reply(stream_error_response(
                stream_id,
                &BackendError::invalid_request("empty stream frame"),
            )),
        }
    }

    pub(super) fn cancel_stream(&self, stream_id: &str) {
        if let Some(stream) = self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id)
        {
            stream.cancellation().cancel();
        }
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id);
    }

    /// Defer the hard cancel of a stream by `grace_ms` (rolling-recycle
    /// eviction): the stream keeps running so the model can finish and close
    /// itself — the client then sees a normal Done. The expiry runs the
    /// regular cancel path, which is a no-op once the stream is gone, so a
    /// clean close inside the window disarms the eviction and a repeated
    /// grace cancel cannot fire the teardown twice.
    pub(super) fn grace_cancel_stream(self: &Arc<Self>, stream_id: &str, grace_ms: u32) {
        {
            let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            // Python parity: a grace cancel never touches a bidi session; the
            // core evicts those client-side after the window.
            if matches!(streams.get(stream_id), Some(ActiveStream::Bidi { .. })) {
                return;
            }
        }
        let state = Arc::clone(self);
        let stream_id = stream_id.to_string();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(u64::from(grace_ms))).await;
            {
                let streams = state.streams.lock().unwrap_or_else(|e| e.into_inner());
                // The kind check repeats at expiry: the open may have
                // registered after the cancel frame (each frame runs in its
                // own task), and a bidi session that appeared meanwhile keeps
                // the same exemption.
                if !matches!(
                    streams.get(&stream_id),
                    Some(ActiveStream::Uni { .. } | ActiveStream::Decoupled { .. })
                ) {
                    return;
                }
            }
            state.cancel_stream(&stream_id);
        });
    }

    /// Append one chunk/close frame to a stream's ordered queue.
    ///
    /// This runs on the socket thread, before any per-frame task is spawned,
    /// so frames keep the order the worker received them in. The open drains
    /// the queue once its session exists; later frames are flushed by their
    /// own handler.
    pub(crate) fn enqueue_stream_action(&self, request: &pb::Request) {
        let Some(pb::request::Payload::Stream(stream)) = &request.payload else {
            return;
        };
        let command = match &stream.action {
            Some(pb::stream_request::Action::Chunk(chunk)) => BidiCommand::Chunk(BidiChunk {
                data: chunk.data.clone(),
            }),
            Some(pb::stream_request::Action::Close(_)) => BidiCommand::Close,
            _ => return,
        };
        let mut pending = self
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let queue = pending.entry(stream.stream_id.clone()).or_default();
        // A buffered frame is only a reordering artifact; cap the queue so a
        // malformed client cannot grow it without bound.
        if queue.len() < 64 {
            queue.push(command);
        }
    }

    /// Deliver buffered frames to a session that registered after they were
    /// queued (no-op while no session exists yet).
    pub(super) fn flush_pending_commands(&self, stream_id: &str) {
        let commands = {
            let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            match streams.get(stream_id) {
                Some(ActiveStream::Bidi { commands, .. }) => Some(commands.clone()),
                _ => None,
            }
        };
        let Some(commands) = commands else {
            return;
        };
        for command in self.take_pending_commands(stream_id) {
            let _ = commands.try_send(command);
        }
    }

    pub(super) fn take_pending_commands(&self, stream_id: &str) -> Vec<BidiCommand> {
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id)
            .unwrap_or_default()
    }

    pub(super) fn remove_stream(&self, stream_id: &str) {
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id);
    }

    pub(super) async fn open_stream(
        self: &Arc<Self>,
        stream_id: String,
        open: pb::StreamOpen,
        outbound: &Outbound,
    ) {
        let meta = request_meta(&self.config, open.meta.as_ref());
        if let Some(operation) = meta.operation.clone() {
            if matches!(operation.as_str(), "chat" | "completions") {
                self.open_openai_stream(stream_id, operation, open.data, meta, outbound)
                    .await;
                return;
            }
        }
        let payload = match inbound_payload(open.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => {
                outbound.send(stream_error_response(stream_id, &error).encode_to_vec());
                return;
            }
        };
        let request = InboundRequest { payload, meta };

        if !open.bidi.unwrap_or(false) {
            // Chunk frames are only meaningful for a bidi session; anything
            // buffered for a uni or decoupled open is dropped.
            self.take_pending_commands(&stream_id);
        }
        if open.decoupled.unwrap_or(false) {
            self.open_decoupled(stream_id, request, outbound).await;
            return;
        }
        if open.bidi.unwrap_or(false) {
            self.open_bidi(stream_id, request, outbound).await;
            return;
        }

        let cancellation = Cancellation::default();
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                stream_id.clone(),
                ActiveStream::Uni {
                    cancellation: cancellation.clone(),
                },
            );

        let mut ctx = self.request_context(request.meta.clone());
        ctx.cancellation = cancellation.clone();

        // The stream borrows the backend for its lifetime, so it holds the
        // read guard until the last chunk is emitted.
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        let out = outbound.clone();
        let sid = stream_id.clone();
        let result = pipeline
            .run_stream(request, &mut ctx, |response| {
                out.send(stream_chunk_frame(&sid, response).encode_to_vec());
            })
            .await;
        drop(backend);

        match result {
            Ok(()) if !cancellation.is_cancelled() => {
                let metrics = pb_metrics(&self.metrics);
                outbound.send(stream_done_frame(&stream_id, metrics).encode_to_vec());
            }
            // A cancelled stream ends without a terminal frame: the server
            // already closed its side (python parity).
            Ok(()) => {}
            Err(error) => {
                outbound.send(stream_error_response(stream_id.clone(), &error).encode_to_vec());
            }
        }
        self.remove_stream(&stream_id);
    }

    /// Open a typed OpenAI stream (`chat_stream` or `completion_stream`).
    pub(super) async fn open_openai_stream(
        self: &Arc<Self>,
        stream_id: String,
        operation: String,
        data: Bytes,
        meta: RequestMeta,
        outbound: &Outbound,
    ) {
        let Some(adapter) = self.openai.clone() else {
            outbound.send(
                stream_error_response(stream_id, &BackendError::unsupported("the OpenAI surface"))
                    .encode_to_vec(),
            );
            return;
        };
        let cancellation = Cancellation::default();
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                stream_id.clone(),
                ActiveStream::Uni {
                    cancellation: cancellation.clone(),
                },
            );
        let mut ctx = self.request_context(meta);
        ctx.cancellation = cancellation.clone();
        let out = outbound.clone();
        let sid = stream_id.clone();

        match operation.as_str() {
            "chat" => match serde_json::from_slice::<ChatRequest>(&data) {
                Ok(request) => {
                    let mut stream = adapter.chat_stream(request, &ctx);
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(chunk) => match serde_json::to_vec(&chunk) {
                                Ok(bytes) => {
                                    out.send(stream_chunk_bytes(&sid, bytes).encode_to_vec())
                                }
                                Err(error) => {
                                    out.send(
                                        stream_error_response(
                                            sid.clone(),
                                            &BackendError::internal(format!(
                                                "serialize chat chunk: {error}"
                                            )),
                                        )
                                        .encode_to_vec(),
                                    );
                                    break;
                                }
                            },
                            Err(error) => {
                                out.send(
                                    stream_error_response(sid.clone(), &error).encode_to_vec(),
                                );
                                break;
                            }
                        }
                    }
                }
                Err(error) => out.send(
                    stream_error_response(
                        sid.clone(),
                        &BackendError::invalid_request(format!("invalid chat request: {error}")),
                    )
                    .encode_to_vec(),
                ),
            },
            "completions" => match serde_json::from_slice::<CompletionRequest>(&data) {
                Ok(request) => {
                    let mut stream = adapter.completion_stream(request, &ctx);
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(chunk) => match serde_json::to_vec(&chunk) {
                                Ok(bytes) => {
                                    out.send(stream_chunk_bytes(&sid, bytes).encode_to_vec())
                                }
                                Err(error) => {
                                    out.send(
                                        stream_error_response(
                                            sid.clone(),
                                            &BackendError::internal(format!(
                                                "serialize completion chunk: {error}"
                                            )),
                                        )
                                        .encode_to_vec(),
                                    );
                                    break;
                                }
                            },
                            Err(error) => {
                                out.send(
                                    stream_error_response(sid.clone(), &error).encode_to_vec(),
                                );
                                break;
                            }
                        }
                    }
                }
                Err(error) => out.send(
                    stream_error_response(
                        sid.clone(),
                        &BackendError::invalid_request(format!(
                            "invalid completion request: {error}"
                        )),
                    )
                    .encode_to_vec(),
                ),
            },
            other => out.send(
                stream_error_response(sid.clone(), &BackendError::unsupported(other))
                    .encode_to_vec(),
            ),
        }

        if !cancellation.is_cancelled() {
            let metrics = pb_metrics(&self.metrics);
            outbound.send(stream_done_frame(&stream_id, metrics).encode_to_vec());
        }
        self.remove_stream(&stream_id);
    }

    /// Open a model-controlled 1:N stream (`predict_decoupled`).
    ///
    /// The model pushes through [`DecoupledSender`]; the runtime encodes every
    /// pushed output and emits it as a chunk. `close()` ends the stream with
    /// Done; returning without closing leaves it open for background pushing
    /// until the server reclaims it.
    pub(super) async fn open_decoupled(
        self: &Arc<Self>,
        stream_id: String,
        request: InboundRequest,
        outbound: &Outbound,
    ) {
        let cancellation = Cancellation::default();
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                stream_id.clone(),
                ActiveStream::Decoupled {
                    cancellation: cancellation.clone(),
                },
            );

        let state = Arc::clone(self);
        let out = outbound.clone();
        tokio::spawn(async move {
            let sid = stream_id.clone();
            let mut ctx = state.request_context(request.meta.clone());
            ctx.cancellation = cancellation.clone();

            let decoded = {
                let backend = state.backend.read().await;
                let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
                pipeline.decode_stream(request, &mut ctx).await
            };
            let input = match decoded {
                Ok(DecodedStream::Input(input)) => input,
                Ok(DecodedStream::Early(response)) => {
                    out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                    out.send(stream_done_frame(&sid, pb_metrics(&state.metrics)).encode_to_vec());
                    notify_stream_close(&state, &ctx, StreamCloseReason::Done).await;
                    state.remove_stream(&sid);
                    return;
                }
                Err(error) => {
                    out.send(stream_error_response(sid.clone(), &error).encode_to_vec());
                    notify_stream_close(&state, &ctx, StreamCloseReason::Error).await;
                    state.remove_stream(&sid);
                    return;
                }
            };

            let (tx, mut rx) = mpsc::channel::<DecoupledEvent<B::Output>>(16);
            let sender = DecoupledSender::new(tx, cancellation.clone());

            let predict_state = Arc::clone(&state);
            let predict_ctx = ctx.clone();
            let mut predict = tokio::spawn(async move {
                let backend = predict_state.backend.read().await;
                backend.predict_decoupled(input, &predict_ctx, sender).await
            });

            let mut reason = StreamCloseReason::Done;
            let mut error: Option<BackendError> = None;
            let mut predict_done = false;
            // # Cancel Safety
            //
            // Every arm wakes on the cancellation token, so a cancel reclaims
            // the session even when the model holds a sender clone and stops
            // pushing. A cancelled stream emits no terminal frame; `predict`
            // is aborted after the loop, which releases the model's own
            // sender clones. Chunks queued behind a terminal decision are
            // dropped.
            loop {
                if cancellation.is_cancelled() {
                    reason = StreamCloseReason::Cancel;
                    break;
                }
                tokio::select! {
                    _ = cancellation.cancelled() => {
                        reason = StreamCloseReason::Cancel;
                        break;
                    }
                    result = &mut predict, if !predict_done => {
                        predict_done = true;
                        match result {
                            Ok(Err(predict_error)) => {
                                error = Some(predict_error);
                                reason = StreamCloseReason::Error;
                                break;
                            }
                            Ok(Ok(())) => {
                                // Keep draining: the model may still hold a
                                // clone of the sender for background pushing.
                            }
                            Err(join_error) => {
                                error = Some(BackendError::internal(format!(
                                    "predict_decoupled task failed: {join_error}"
                                )));
                                reason = StreamCloseReason::Error;
                                break;
                            }
                        }
                    }
                    event = rx.recv() => {
                        match event {
                            Some(DecoupledEvent::Item(output)) => {
                                if cancellation.is_cancelled() {
                                    reason = StreamCloseReason::Cancel;
                                    break;
                                }
                                match encode_stream_output(&state, output, &ctx).await {
                                    Ok(response) => {
                                        out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                                    }
                                    Err(encode_error) => {
                                        error = Some(encode_error);
                                        reason = StreamCloseReason::Error;
                                        break;
                                    }
                                }
                            }
                            Some(DecoupledEvent::Close) => break,
                            Some(DecoupledEvent::Error(event_error)) => {
                                error = Some(event_error);
                                reason = StreamCloseReason::Error;
                                break;
                            }
                            None => {
                                // Every sender clone is gone. When the token
                                // flipped first this is the reclaim (the
                                // model's failing send/close dropped its
                                // sender), not a clean end — a cancelled
                                // stream emits no terminal frame.
                                if cancellation.is_cancelled() {
                                    reason = StreamCloseReason::Cancel;
                                }
                                break;
                            }
                        }
                    }
                }
            }

            // The model must not keep streaming after a terminal decision.
            predict.abort();
            if reason == StreamCloseReason::Cancel {
                // A cancelled stream emits no terminal frame.
            } else if let Some(error) = &error {
                out.send(stream_error_response(sid.clone(), error).encode_to_vec());
            } else {
                out.send(stream_done_frame(&sid, pb_metrics(&state.metrics)).encode_to_vec());
            }
            notify_stream_close(&state, &ctx, reason).await;
            state.remove_stream(&sid);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use futures::stream::BoxStream;
    use serde_json::{json, Value};
    use tokio::sync::mpsc::UnboundedReceiver;
    use tokio::sync::Notify;
    use worker_protocol::CapabilitySet;
    use worker_sdk::sender::BidiSession;
    use worker_sdk::wire::WorkerResponse;

    /// Grace-cancel probe: gated streams emit one chunk, park until the test
    /// releases them (or the cancellation token fires), then try one more
    /// chunk — the wire shape of a model wrapping up inside a grace window.
    struct Probe {
        release: Arc<Notify>,
    }

    impl Backend for Probe {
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
            input: Self::Input,
            ctx: &'a RequestContext,
        ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
            let gate = input
                .get("gate")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let release = self.release.clone();
            let token = ctx.cancellation.clone();
            Box::pin(futures::stream::unfold(
                (0u8, gate, release, token),
                |(step, gate, release, token)| async move {
                    match step {
                        0 => Some((Ok(json!({ "chunk": 0 })), (1, gate, release, token))),
                        1 if gate == "release" => {
                            tokio::select! {
                                _ = release.notified() => {}
                                _ = token.cancelled() => {}
                            }
                            Some((Ok(json!({ "chunk": 1 })), (2, gate, release, token)))
                        }
                        1 if gate == "token" => {
                            token.cancelled().await;
                            // Yield once more so the runtime loop observes the
                            // flipped token; this chunk must never reach the wire.
                            Some((Ok(json!({ "chunk": 1 })), (2, gate, release, token)))
                        }
                        _ => None,
                    }
                },
            ))
        }

        async fn predict_decoupled(
            &self,
            input: Self::Input,
            ctx: &RequestContext,
            sender: DecoupledSender<Self::Output>,
        ) -> Result<(), BackendError> {
            let gate = input
                .get("gate")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            sender.send(json!({ "chunk": 0 })).await?;
            match gate.as_str() {
                "release" => {
                    tokio::select! {
                        _ = self.release.notified() => {}
                        _ = ctx.cancellation.cancelled() => {}
                    }
                }
                "token" => ctx.cancellation.cancelled().await,
                _ => {}
            }
            // Best-effort tail: after a forced cancel the sender is closed and
            // both calls fail without emitting.
            let _ = sender.send(json!({ "chunk": 1 })).await;
            let _ = sender.close().await;
            Ok(())
        }

        fn bidi(
            &self,
            _ctx: &RequestContext,
        ) -> Result<Box<dyn BidiSession<Self::Output>>, BackendError> {
            Ok(Box::new(ProbeBidi))
        }
    }

    struct ProbeBidi;

    #[async_trait::async_trait]
    impl BidiSession<Value> for ProbeBidi {
        async fn on_chunk(
            &mut self,
            _chunk: BidiChunk,
            out: &BidiSender<Value>,
        ) -> Result<(), BackendError> {
            out.send(json!({ "echo": true })).await
        }
    }

    /// Forwards `on_stream_close` reasons to the test.
    struct CloseRecorder(tokio::sync::mpsc::UnboundedSender<StreamCloseReason>);

    #[async_trait::async_trait]
    impl Callback<Probe> for CloseRecorder {
        async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
            let _ = self.0.send(reason);
        }
    }

    struct Harness {
        state: Arc<RuntimeState<Probe>>,
        outbound: Outbound,
        frames: mpsc::Receiver<Vec<u8>>,
        closes: UnboundedReceiver<StreamCloseReason>,
        release: Arc<Notify>,
        _zmq: zmq::Context,
    }

    fn harness() -> Harness {
        let release = Arc::new(Notify::new());
        let (close_tx, closes) = tokio::sync::mpsc::unbounded_channel();
        let state = Arc::new(RuntimeState {
            backend: Arc::new(tokio::sync::RwLock::new(Probe {
                release: release.clone(),
            })),
            callbacks: Arc::new(vec![Arc::new(CloseRecorder(close_tx))]),
            metrics: MetricsHandle::default(),
            config: worker_sdk::context::WorkerConfig::default(),
            streams: Mutex::new(HashMap::new()),
            pending_commands: Mutex::new(HashMap::new()),
            cb: tokio::sync::Mutex::new(None),
            openai: None,
        });
        let (tx, frames) = mpsc::channel(64);
        // The wake socket only pokes the socket thread's poll loop; the tests
        // read frames straight off the channel, so it stays unconnected (its
        // DONTWAIT send fails and is ignored).
        let zmq_context = zmq::Context::new();
        let wake = zmq_context.socket(zmq::PAIR).expect("wake socket");
        Harness {
            state,
            outbound: Outbound {
                tx,
                wake: Arc::new(std::sync::Mutex::new(wake)),
            },
            frames,
            closes,
            release,
            _zmq: zmq_context,
        }
    }

    fn stream_request(stream_id: &str, action: pb::stream_request::Action) -> pb::StreamRequest {
        pb::StreamRequest {
            stream_id: stream_id.to_string(),
            action: Some(action),
        }
    }

    fn open_action(data: Value, decoupled: bool, bidi: bool) -> pb::stream_request::Action {
        pb::stream_request::Action::Open(pb::StreamOpen {
            data: Bytes::from(serde_json::to_vec(&data).unwrap()),
            meta: Some(pb::RequestMeta::default()),
            decoupled: decoupled.then_some(true),
            bidi: bidi.then_some(true),
        })
    }

    fn cancel_action(grace_ms: Option<u32>) -> pb::stream_request::Action {
        pb::stream_request::Action::Cancel(pb::StreamCancel {
            reason: Some("recycle".to_string()),
            grace_ms,
        })
    }

    /// Spawn an open frame the way the socket loop does (one task per frame).
    fn spawn_open(h: &Harness, stream_id: &str, data: Value, decoupled: bool) {
        let state = h.state.clone();
        let outbound = h.outbound.clone();
        let request = stream_request(stream_id, open_action(data, decoupled, false));
        tokio::spawn(async move {
            state.handle_stream(request, &outbound).await;
        });
    }

    /// Mimic the socket thread for chunk/close frames: queue, then dispatch.
    async fn drive(h: &Harness, request: pb::StreamRequest) {
        let frame = pb::Request {
            uid: String::new(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(request.clone())),
        };
        h.state.enqueue_stream_action(&frame);
        h.state.handle_stream(request, &h.outbound).await;
    }

    async fn recv_frame(frames: &mut mpsc::Receiver<Vec<u8>>) -> pb::Response {
        let bytes = tokio::time::timeout(Duration::from_secs(5), frames.recv())
            .await
            .expect("timed out waiting for a worker frame")
            .expect("outbound channel closed");
        pb::Response::decode(bytes.as_slice()).expect("decode worker frame")
    }

    async fn recv_chunk(frames: &mut mpsc::Receiver<Vec<u8>>) -> Value {
        match recv_frame(frames).await.payload {
            Some(pb::response::Payload::Stream(stream)) => match stream.payload {
                Some(pb::stream_response::Payload::Chunk(chunk)) => {
                    serde_json::from_slice(&chunk.data).expect("chunk JSON")
                }
                other => panic!("expected a chunk frame, got {other:?}"),
            },
            other => panic!("expected a stream frame, got {other:?}"),
        }
    }

    async fn recv_done(frames: &mut mpsc::Receiver<Vec<u8>>) {
        let response = recv_frame(frames).await;
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame, got {:?}", response.payload);
        };
        assert!(
            matches!(stream.payload, Some(pb::stream_response::Payload::Done(_))),
            "expected a Done frame, got {:?}",
            stream.payload
        );
    }

    async fn recv_close(closes: &mut UnboundedReceiver<StreamCloseReason>) -> StreamCloseReason {
        tokio::time::timeout(Duration::from_secs(5), closes.recv())
            .await
            .expect("timed out waiting for on_stream_close")
            .expect("close recorder dropped")
    }

    /// Assert nothing else reaches the wire. The bounded wait only guards
    /// this negative check; every positive signal above is event-driven.
    async fn assert_no_frame(frames: &mut mpsc::Receiver<Vec<u8>>) {
        if let Ok(frame) = tokio::time::timeout(Duration::from_millis(200), frames.recv()).await {
            panic!("unexpected frame after the terminal decision: {frame:?}");
        }
    }

    fn registered(h: &Harness, stream_id: &str) -> bool {
        h.state
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(stream_id)
    }

    #[tokio::test]
    async fn uni_grace_cancel_lets_the_stream_finish_inside_the_window() {
        let mut h = harness();
        spawn_open(&h, "s1", json!({"gate": "release"}), false);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        // A long window: expiry must not interfere with the wrap-up.
        h.state
            .handle_stream(
                stream_request("s1", cancel_action(Some(30_000))),
                &h.outbound,
            )
            .await;
        assert!(
            registered(&h, "s1"),
            "a grace cancel must not reclaim the stream inside the window"
        );

        h.release.notify_one();
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
        recv_done(&mut h.frames).await;
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    }

    #[tokio::test]
    async fn uni_grace_cancel_forces_cancellation_at_expiry() {
        let mut h = harness();
        spawn_open(&h, "s1", json!({"gate": "token"}), false);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        h.state
            .handle_stream(stream_request("s1", cancel_action(Some(60))), &h.outbound)
            .await;
        assert!(
            registered(&h, "s1"),
            "a grace cancel must not reclaim the stream before the window expires"
        );

        // The model never wraps up: the hard cancel fires at expiry, with no
        // terminal frame on the wire.
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
        assert!(!registered(&h, "s1"));
        assert_no_frame(&mut h.frames).await;
    }

    #[tokio::test]
    async fn decoupled_grace_cancel_lets_the_model_close_inside_the_window() {
        let mut h = harness();
        spawn_open(&h, "s1", json!({"gate": "release"}), true);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        h.state
            .handle_stream(
                stream_request("s1", cancel_action(Some(30_000))),
                &h.outbound,
            )
            .await;
        assert!(
            registered(&h, "s1"),
            "a grace cancel must not reclaim the stream inside the window"
        );

        // The sender stays usable inside the window: the model pushes one
        // more chunk and ends the stream with a normal Done.
        h.release.notify_one();
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
        recv_done(&mut h.frames).await;
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    }

    #[tokio::test]
    async fn decoupled_grace_cancel_forces_cancellation_at_expiry() {
        let mut h = harness();
        spawn_open(&h, "s1", json!({"gate": "token"}), true);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        h.state
            .handle_stream(stream_request("s1", cancel_action(Some(60))), &h.outbound)
            .await;
        assert!(
            registered(&h, "s1"),
            "a grace cancel must not reclaim the stream before the window expires"
        );

        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
        assert!(!registered(&h, "s1"));
        assert_no_frame(&mut h.frames).await;
    }

    #[tokio::test]
    async fn cancel_without_grace_stays_immediate() {
        let mut h = harness();
        for (stream_id, grace_ms) in [("s-absent", None), ("s-zero", Some(0))] {
            spawn_open(&h, stream_id, json!({"gate": "token"}), false);
            assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
            h.state
                .handle_stream(
                    stream_request(stream_id, cancel_action(grace_ms)),
                    &h.outbound,
                )
                .await;
            assert!(
                !registered(&h, stream_id),
                "grace_ms {grace_ms:?} must cancel immediately"
            );
            assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
        }
    }

    #[tokio::test]
    async fn bidi_grace_cancel_is_a_no_op() {
        let mut h = harness();
        h.state
            .handle_stream(
                stream_request("b1", open_action(json!({}), false, true)),
                &h.outbound,
            )
            .await;

        // Python parity: a grace cancel never touches a bidi session (the
        // core evicts those client-side after the window).
        h.state
            .handle_stream(stream_request("b1", cancel_action(Some(60))), &h.outbound)
            .await;
        assert!(
            registered(&h, "b1"),
            "a grace cancel must not touch a bidi session"
        );

        // The session still answers chunks and a client close ends it.
        drive(
            &h,
            stream_request(
                "b1",
                pb::stream_request::Action::Chunk(pb::StreamChunk {
                    data: Bytes::from_static(b"{}"),
                }),
            ),
        )
        .await;
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
        drive(
            &h,
            stream_request("b1", pb::stream_request::Action::Close(pb::StreamClose {})),
        )
        .await;
        recv_done(&mut h.frames).await;
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    }

    #[tokio::test]
    async fn grace_cancel_that_beats_the_open_still_expires() {
        let mut h = harness();
        // The cancel frame is handled before the open task registered its
        // stream (each frame runs in its own task).
        h.state
            .handle_stream(stream_request("s1", cancel_action(Some(250))), &h.outbound)
            .await;
        spawn_open(&h, "s1", json!({"gate": "token"}), false);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        // The deferred hard cancel still reclaims the stream at expiry.
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
        assert!(!registered(&h, "s1"));
    }

    #[tokio::test]
    async fn repeated_grace_cancels_reclaim_the_stream_once() {
        let mut h = harness();
        spawn_open(&h, "s1", json!({"gate": "token"}), false);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        for _ in 0..2 {
            h.state
                .handle_stream(stream_request("s1", cancel_action(Some(60))), &h.outbound)
                .await;
        }
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
        // Both timers expire; the later one finds the stream already
        // reclaimed and must not fire on_stream_close a second time.
        assert!(
            tokio::time::timeout(Duration::from_millis(300), h.closes.recv())
                .await
                .is_err(),
            "on_stream_close must fire exactly once"
        );
    }

    #[tokio::test]
    async fn immediate_cancel_inside_the_grace_window_wins() {
        let mut h = harness();
        spawn_open(&h, "s1", json!({"gate": "token"}), false);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

        h.state
            .handle_stream(stream_request("s1", cancel_action(Some(200))), &h.outbound)
            .await;
        assert!(registered(&h, "s1"));
        h.state
            .handle_stream(stream_request("s1", cancel_action(None)), &h.outbound)
            .await;
        assert!(
            !registered(&h, "s1"),
            "an immediate cancel inside the window terminates now"
        );

        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
        // The pending grace timer expires against an already-reclaimed
        // stream and must not fire a second close.
        assert!(
            tokio::time::timeout(Duration::from_millis(500), h.closes.recv())
                .await
                .is_err(),
            "on_stream_close must fire exactly once"
        );
    }
}
