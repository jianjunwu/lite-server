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
            Some(pb::stream_request::Action::Cancel(_)) => {
                self.cancel_stream(&stream_id);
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
                            None => break,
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
