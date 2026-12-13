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
                // A bidi session consumes it; while the open is still in
                // flight the queue keeps the close for it. Every other active
                // stream shape treats close as a cancel, and a close for an
                // unknown stream is a quiet no-op (Python parity). A close
                // that observes an overflowed buffer reports the one explicit
                // error; the poison stays until the open reclaims it.
                match self.frame_target(&stream_id) {
                    StreamFrameTarget::Bidi => self.flush_pending_or_overflow(&stream_id, outbound),
                    StreamFrameTarget::Opening => {
                        self.report_pending_overflow(&stream_id, outbound);
                    }
                    StreamFrameTarget::Active => self.cancel_stream(&stream_id),
                    StreamFrameTarget::Unknown => {
                        self.take_pending_commands(&stream_id);
                    }
                }
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Chunk(_)) => {
                // Queued in receive order by the socket thread; deliver it to
                // a live session now, or let a still-opening session drain it.
                // A chunk for a stream that is not (or no longer) a bidi
                // session is an explicit error, never a silent buffer
                // (Python `_handle_stream_chunk_async` parity). An overflowed
                // buffer ends the stream instead of executing a truncated
                // conversation: one error, then the session (if any) is
                // reclaimed like a cancel.
                match self.frame_target(&stream_id) {
                    StreamFrameTarget::Bidi => self.flush_pending_or_overflow(&stream_id, outbound),
                    StreamFrameTarget::Opening => {
                        self.report_pending_overflow(&stream_id, outbound);
                    }
                    StreamFrameTarget::Active | StreamFrameTarget::Unknown => {
                        self.take_pending_commands(&stream_id);
                        outbound.send(bidi_stream_not_found_frame(&stream_id).encode_to_vec());
                    }
                }
                Outcome::Consumed
            }
            None => Outcome::Reply(stream_error_response(
                stream_id,
                &BackendError::bad_request("empty stream frame"),
            )),
        }
    }

    pub(super) fn cancel_stream(&self, stream_id: &str) {
        let stream = {
            // Registration order is `streams` then `opening` (also in
            // `frame_target`); cancel takes both together so the open cannot
            // register between "no session" and "mark the open cancelled". A
            // cancel that loses the race finds the session and flips its
            // token, which the open checks right after registering.
            let mut streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            let stream = streams.remove(stream_id);
            let mut opening = self.opening.lock().unwrap_or_else(|e| e.into_inner());
            if stream.is_some() {
                opening.remove(stream_id);
            } else if let Some(mark) = opening.get_mut(stream_id) {
                // The open task has not registered yet: leave the cancel for
                // it to observe atomically with registration instead of
                // letting the session start after the pending queue is gone.
                *mark = OpeningMark::Cancelled;
            }
            stream
        };
        if let Some(stream) = stream {
            stream.cancellation().cancel();
        }
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id);
    }

    /// Flush buffered frames and settle an overflow in one place: the first
    /// observer ships the one explicit error, and the session (if any) is
    /// reclaimed like a cancel — a stream whose buffer could not be
    /// delivered never continues with a truncated conversation. The error
    /// goes out after the buffers are settled, never under their locks
    /// (`Outbound::send` can block).
    fn flush_pending_or_overflow(&self, stream_id: &str, outbound: &Outbound) {
        if let FlushPending::Overflowed { send_error } = self.flush_pending_commands(stream_id) {
            self.cancel_stream(stream_id);
            if send_error {
                outbound.send(
                    stream_error_response(
                        stream_id.to_string(),
                        &BackendError::internal(PENDING_OVERFLOW_MESSAGE),
                    )
                    .encode_to_vec(),
                );
            }
        }
    }

    /// Where a chunk/close frame goes. The streams map and the opening set
    /// are read under one lock hold (streams first, the consistent order) so
    /// a session registering concurrently cannot be misclassified.
    fn frame_target(&self, stream_id: &str) -> StreamFrameTarget {
        let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        match streams.get(stream_id) {
            Some(ActiveStream::Bidi { .. }) => StreamFrameTarget::Bidi,
            Some(_) => StreamFrameTarget::Active,
            None => {
                let opening = self.opening.lock().unwrap_or_else(|e| e.into_inner());
                // A cancelled-before-registration open is dead: treat it like
                // any unknown id so a later chunk reports the explicit error
                // instead of queueing behind a marker that will never
                // register.
                // Only a bidi open buffers chunk/close frames. A pending
                // non-bidi open keeps the unknown-id behavior: its queued
                // chunk still reports the explicit error and its close is a
                // quiet no-op, matching the pre-registration order.
                if matches!(
                    opening.get(stream_id),
                    Some(OpeningMark::Pending { bidi: true })
                ) {
                    StreamFrameTarget::Opening
                } else {
                    StreamFrameTarget::Unknown
                }
            }
        }
    }

    /// Register an active session for `stream_id` unless a cancel already won
    /// the race against the open.
    ///
    /// Every open shape registers through here in one critical section under
    /// the runtime's lock order (`streams` then `opening`), the same order
    /// [`Self::cancel_stream`] and `frame_target` use. The socket thread marks
    /// every open in flight before the per-frame tasks race, so this is the
    /// point where the open either claims its session or observes an earlier
    /// cancel. Returns `false` when the open must abandon without running
    /// backend code; the mark is consumed either way.
    pub(super) fn register_stream(&self, stream_id: &str, stream: ActiveStream) -> bool {
        let mut streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        let mut opening = self.opening.lock().unwrap_or_else(|e| e.into_inner());
        let cancelled = matches!(opening.remove(stream_id), Some(OpeningMark::Cancelled));
        if cancelled {
            return false;
        }
        streams.insert(stream_id.to_string(), stream);
        true
    }

    /// Consume an in-flight open mark without registering a session. Used by
    /// opens that never enter the stream table (the predict-once fallback).
    pub(super) fn take_opening(&self, stream_id: &str) -> Option<OpeningMark> {
        self.opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id)
    }

    /// Forget an in-flight open mark: the open resolved to a shape that never
    /// registers, failed before registering, or its session registered (the
    /// stream table is the liveness signal from then on).
    pub(super) fn remove_opening(&self, stream_id: &str) {
        self.opening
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
        let task = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(u64::from(grace_ms))).await;
            state.expire_grace_cancel(&stream_id).await;
        });
        // Track the sleep so a stop can abort it; it holds a state clone for
        // the whole window otherwise. Finished handles are dropped eagerly so
        // a long-lived worker does not accumulate them.
        let mut tasks = self.grace_tasks.lock().unwrap_or_else(|e| e.into_inner());
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
    }

    /// Apply a grace cancel once its window has elapsed.
    ///
    /// A bidi session that appeared during the window keeps the exemption; a
    /// session of any other shape is cancelled now. If no session registered
    /// yet but a non-bidi open is still in flight, mark that open cancelled so
    /// it abandons when it reaches the table — a slow open must not survive a
    /// grace cancel that expired first. Anything else (a stream that already
    /// finished) is a late cancel and does nothing.
    pub(super) async fn expire_grace_cancel(&self, stream_id: &str) {
        let active = {
            let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            match streams.get(stream_id) {
                Some(ActiveStream::Bidi { .. }) => return,
                Some(_) => true,
                None => false,
            }
        };
        if active {
            self.cancel_stream(stream_id);
            return;
        }
        let pending_non_bidi = {
            let opening = self.opening.lock().unwrap_or_else(|e| e.into_inner());
            matches!(
                opening.get(stream_id),
                Some(OpeningMark::Pending { bidi: false })
            )
        };
        if pending_non_bidi {
            // Flips the mark to `Cancelled`; the open observes it atomically
            // with registration and never starts the backend.
            self.cancel_stream(stream_id);
        }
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
                // A typed operation never becomes a bidi session: drop any
                // buffered frames. The in-flight mark stays until the typed
                // open registers (consuming it) or rejects without one.
                self.take_pending_commands(&stream_id);
                self.open_openai_stream(stream_id, operation, open.data, meta, outbound)
                    .await;
                return;
            }
        }
        let payload = match stream_open_payload(open.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => {
                self.take_pending_commands(&stream_id);
                self.remove_opening(&stream_id);
                // The predict fallback ships its only chunk with is_final set
                // (Python run_single's return path); every other shape ships
                // an override through `_send_stream_early` (a plain chunk).
                let predict_fallback = !open.decoupled.unwrap_or(false)
                    && !open.bidi.unwrap_or(false)
                    && !B::CAPABILITIES.stream;
                self.fail_stream_open(&stream_id, meta, &error, predict_fallback, outbound)
                    .await;
                return;
            }
        };
        let request = InboundRequest { payload, meta };

        if !open.bidi.unwrap_or(false) {
            // Chunk frames are only meaningful for a bidi session; anything
            // buffered for a uni or decoupled open is dropped. The in-flight
            // mark stays until the shape either registers (consuming it) or
            // resolves without a session (the fallback consumes it) — deleting
            // it here would let an earlier cancel be missed.
            self.take_pending_commands(&stream_id);
        }
        if open.decoupled.unwrap_or(false) {
            // Python parity (`not pipe.has_predict_decoupled`): a model that
            // does not implement the decoupled push API answers the open with
            // one explicit terminal error. Routing it through the shared
            // open-failure tail (rather than the backend's default
            // `predict_decoupled` error, whose event can lose a race against
            // the sender drop) guarantees the error frame and exactly one
            // `on_stream_close("error")`. A cancel that beat the open still
            // wins and stays silent.
            if !B::CAPABILITIES.decoupled {
                if matches!(self.take_opening(&stream_id), Some(OpeningMark::Cancelled)) {
                    return;
                }
                self.fail_stream_open(
                    &stream_id,
                    request.meta,
                    &BackendError::not_implemented("predict_decoupled"),
                    false,
                    outbound,
                )
                .await;
                return;
            }
            self.open_decoupled(stream_id, request, outbound).await;
            return;
        }
        if open.bidi.unwrap_or(false) {
            self.open_bidi(stream_id, request, outbound).await;
            return;
        }

        if !B::CAPABILITIES.stream {
            // Python parity (`not pipe.has_stream_predict`): a backend that
            // does not declare streaming serves the open through the
            // predict-once fallback instead of `Backend::stream_predict`. A backend
            // that declares streaming but ships the unsupported default is
            // advertised-but-broken — that error must surface, not fall
            // back.
            //
            // The fallback never registers a session, so consume the mark
            // here; an earlier cancel must suppress the run entirely.
            if matches!(self.take_opening(&stream_id), Some(OpeningMark::Cancelled)) {
                return;
            }
            self.open_predict_fallback(stream_id, request, outbound)
                .await;
            return;
        }

        let cancellation = Cancellation::default();
        if !self.register_stream(
            &stream_id,
            ActiveStream::Uni {
                cancellation: cancellation.clone(),
            },
        ) {
            return;
        }

        let mut terminal = StreamTerminal::default();
        let mut ctx = self.request_context(request.meta.clone());
        ctx.mode = RequestMode::Stream;
        ctx.cancellation = cancellation.clone();
        let run = {
            let state = Arc::clone(self);
            let out = outbound.clone();
            let cancellation = cancellation.clone();
            let sid = stream_id.clone();
            let terminal = &mut terminal;
            let ctx = &mut ctx;
            std::panic::AssertUnwindSafe(async move {
                // The stream borrows the backend for its lifetime, so it holds the
                // read guard until the last chunk is emitted.
                let backend = state.backend.read().await;
                let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
                let result = pipeline
                    .run_stream_tracked(
                        request,
                        ctx,
                        |response| {
                            out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                        },
                        terminal,
                    )
                    .await;
                drop(backend);

                match result {
                    Ok(outcome) => match outcome.termination {
                        StreamTermination::Done if cancellation.is_cancelled() => {}
                        StreamTermination::Done => {
                            let metrics =
                                pb_stream_metrics(&state.metrics, outcome.tokens_generated);
                            out.send(stream_done_frame(&sid, metrics).encode_to_vec());
                            terminal.frame_sent = true;
                        }
                        // A cancelled stream ends without a terminal frame: the server
                        // already closed its side (python parity).
                        StreamTermination::Cancelled => {}
                        StreamTermination::Deadline => {
                            out.send(stream_deadline_error_frame(&sid).encode_to_vec());
                            terminal.frame_sent = true;
                        }
                    },
                    Err(error) => {
                        out.send(stream_error_response(sid.clone(), &error).encode_to_vec());
                        terminal.frame_sent = true;
                    }
                }
                state.remove_stream(&sid);
            })
        };
        if run.catch_unwind().await.is_err() {
            // Panic containment, the inline twin of the spawned-task
            // containment in the bidi/decoupled shapes: reclaim the stream
            // like a cancel, ship the terminal the panic interrupted — unless
            // one already went out or the core cancelled first — and fire
            // the close hooks exactly once. The close re-drive runs behind
            // its own containment: a hook that panics again must not escape
            // into the socket loop's request boundary and ship a second
            // error frame.
            let cancelled = cancellation.is_cancelled();
            self.cancel_stream(&stream_id);
            if !terminal.frame_sent && !cancelled {
                outbound.send(
                    stream_error_response(
                        stream_id.clone(),
                        &BackendError::internal("backend panicked"),
                    )
                    .encode_to_vec(),
                );
            }
            if !terminal.close_notified {
                let notify = std::panic::AssertUnwindSafe(notify_stream_close(
                    self,
                    &ctx,
                    StreamCloseReason::Error,
                ))
                .catch_unwind();
                if notify.await.is_err() {
                    tracing::warn!(stream_id = %stream_id, "on_stream_close hook panicked during panic containment");
                }
            }
        }
    }

    /// Terminal handling for a stream open whose body failed to parse
    /// (Python `_handle_stream_open_async` parity): the parse sits inside
    /// the open handler's try, so a malformed payload still drives the
    /// on_error hooks — an `on_error` replacement ships as the final chunk
    /// followed by Done with zero tokens, otherwise the structured stream
    /// error frame goes out — and close hooks observe Error. No session
    /// ever registers for a failed open, so no bidi `on_close` runs (Python
    /// calls the quiet close only to balance a completed `on_open`). The
    /// bidi factory rejection reuses this tail for the same reason.
    pub(super) async fn fail_stream_open(
        &self,
        stream_id: &str,
        meta: RequestMeta,
        error: &BackendError,
        predict_fallback: bool,
        outbound: &Outbound,
    ) {
        let mut ctx = self.request_context(meta);
        ctx.mode = RequestMode::Stream;
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        match pipeline.notify_error(&ctx, error).await {
            Some(replacement) => {
                let frame = if predict_fallback {
                    stream_final_chunk_frame(stream_id, replacement)
                } else {
                    stream_chunk_frame(stream_id, replacement)
                };
                outbound.send(frame.encode_to_vec());
                outbound.send(
                    stream_done_frame(stream_id, pb_stream_metrics(&self.metrics, 0))
                        .encode_to_vec(),
                );
            }
            None => {
                outbound.send(stream_error_response(stream_id.to_string(), error).encode_to_vec());
            }
        }
        pipeline
            .notify_stream_close(&ctx, StreamCloseReason::Error)
            .await;
    }

    /// Predict-once fallback for a backend without the stream capability
    /// (Python `stream_predict` fallback parity): the full unary pipeline
    /// runs once, the response ships as a single `is_final` chunk, and Done
    /// follows. The stream never registers as active — Python runs the
    /// fallback inline in the open handler — but the request deadline still
    /// applies: a spent deadline cuts before any backend work, and a deadline
    /// that elapses mid-predict drops the inline future to abort it. Either
    /// cut emits the same terminal deadline frame as the uni/typed shapes and
    /// fires the Deadline close hook exactly once. A `on_error`-overridden
    /// response still ships chunk + Done, but close hooks observe `Error`
    /// (Python `ctx.error_overridden`).
    pub(super) async fn open_predict_fallback(
        &self,
        stream_id: String,
        request: InboundRequest,
        outbound: &Outbound,
    ) {
        let mut ctx = self.request_context(request.meta.clone());
        // Python parity: the predict fallback tags its ctx `mode="stream"`,
        // so per-chunk output hooks treat it like any other stream.
        ctx.mode = RequestMode::Stream;
        // Clone the meta: the inline pipeline holds `&mut ctx`, so the
        // deadline wait cannot borrow it concurrently.
        let meta = ctx.meta.clone();
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);

        if deadline_passed(&meta) {
            outbound.send(stream_deadline_error_frame(&stream_id).encode_to_vec());
            pipeline
                .notify_stream_close(&ctx, StreamCloseReason::Deadline)
                .await;
            return;
        }

        // Boxed so dropping the future after a deadline cut ends its `&mut
        // ctx` borrow and actually aborts the inline predict.
        let mut run = Box::pin(pipeline.run_unary_tracked(request, &mut ctx));
        let outcome = tokio::select! {
            biased;
            _ = wait_for_deadline(&meta) => None,
            result = &mut run => Some(result),
        };
        drop(run);

        let Some(outcome) = outcome else {
            outbound.send(stream_deadline_error_frame(&stream_id).encode_to_vec());
            pipeline
                .notify_stream_close(&ctx, StreamCloseReason::Deadline)
                .await;
            return;
        };
        match outcome {
            Ok(outcome) => {
                let (response, reason) = match outcome {
                    UnaryOutcome::Clean(response) => (response, StreamCloseReason::Done),
                    UnaryOutcome::Overridden(response) => (response, StreamCloseReason::Error),
                };
                outbound.send(stream_final_chunk_frame(&stream_id, response).encode_to_vec());
                // Python passes the unary metrics straight through: custom
                // metrics ride the Done, the token count stays zero.
                outbound.send(
                    stream_done_frame(&stream_id, pb_stream_metrics(&self.metrics, 0))
                        .encode_to_vec(),
                );
                pipeline.notify_stream_close(&ctx, reason).await;
            }
            Err(error) => {
                outbound.send(stream_error_response(stream_id.clone(), &error).encode_to_vec());
                pipeline
                    .notify_stream_close(&ctx, StreamCloseReason::Error)
                    .await;
            }
        }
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
            // No session will ever register: consume the in-flight mark.
            self.remove_opening(&stream_id);
            outbound.send(
                stream_error_response(
                    stream_id,
                    &BackendError::not_implemented("the OpenAI surface"),
                )
                .encode_to_vec(),
            );
            return;
        };
        let cancellation = Cancellation::default();
        if !self.register_stream(
            &stream_id,
            ActiveStream::Uni {
                cancellation: cancellation.clone(),
            },
        ) {
            return;
        }
        let mut terminal = StreamTerminal::default();
        let mut ctx = self.request_context(meta);
        ctx.mode = RequestMode::Stream;
        ctx.cancellation = cancellation.clone();
        let run = {
            let adapter = adapter.clone();
            let out = outbound.clone();
            let cancellation = cancellation.clone();
            let sid = stream_id.clone();
            let terminal = &mut terminal;
            let ctx = &ctx;
            std::panic::AssertUnwindSafe(async move {
                let end = match operation.as_str() {
                    "chat" => match serde_json::from_slice::<ChatRequest>(&data) {
                        Ok(request) => {
                            let stream = adapter.chat_stream(request, ctx);
                            drive_openai_stream(stream, ctx, &sid, &out, "chat chunk").await
                        }
                        Err(error) => {
                            out.send(
                                stream_error_response(
                                    sid.clone(),
                                    &BackendError::bad_request(format!(
                                        "invalid chat request: {error}"
                                    )),
                                )
                                .encode_to_vec(),
                            );
                            OpenAiStreamEnd::Failed
                        }
                    },
                    "completions" => match serde_json::from_slice::<CompletionRequest>(&data) {
                        Ok(request) => {
                            let stream = adapter.completion_stream(request, ctx);
                            drive_openai_stream(stream, ctx, &sid, &out, "completion chunk").await
                        }
                        Err(error) => {
                            out.send(
                                stream_error_response(
                                    sid.clone(),
                                    &BackendError::bad_request(format!(
                                        "invalid completion request: {error}"
                                    )),
                                )
                                .encode_to_vec(),
                            );
                            OpenAiStreamEnd::Failed
                        }
                    },
                    other => {
                        out.send(
                            stream_error_response(
                                sid.clone(),
                                &BackendError::not_implemented(other),
                            )
                            .encode_to_vec(),
                        );
                        OpenAiStreamEnd::Failed
                    }
                };

                // Python parity for the typed loops: a chunk error is followed by
                // Done, while a cancelled or deadline-cut stream emits nothing more.
                // The Done carries whatever the stream reported (usage is mirrored
                // from the chunks, custom metrics drain the shared handle), so the
                // core can record exact counts.
                if matches!(end, OpenAiStreamEnd::Completed | OpenAiStreamEnd::Failed)
                    && !cancellation.is_cancelled()
                {
                    out.send(
                        stream_done_frame(&sid, pb_stream_metrics(&self.metrics, 0))
                            .encode_to_vec(),
                    );
                    terminal.frame_sent = true;
                }
                // The deadline cut already put its terminal error frame on the
                // wire inside `drive_openai_stream`; record it so a panicking
                // `on_stream_close` cannot make containment ship a second
                // terminal. A cancelled stream stays silent and unmarked.
                if matches!(end, OpenAiStreamEnd::DeadlineCut) {
                    terminal.frame_sent = true;
                }
                // Python `_consume_chat_stream` / `_consume_completion_stream`
                // parity: `on_stream_close` fires exactly once on every exit
                // of a started typed stream (the parse sits inside the
                // consumer's try, so an invalid body observes Error too).
                // Marked before the hooks run so a panicking close hook is
                // never re-driven by the panic containment below.
                let reason = match end {
                    OpenAiStreamEnd::Completed => StreamCloseReason::Done,
                    OpenAiStreamEnd::Failed => StreamCloseReason::Error,
                    OpenAiStreamEnd::Cancelled => StreamCloseReason::Cancel,
                    OpenAiStreamEnd::DeadlineCut => StreamCloseReason::Deadline,
                };
                terminal.close_notified = true;
                notify_stream_close(self, ctx, reason).await;
                self.remove_stream(&sid);
            })
        };
        if run.catch_unwind().await.is_err() {
            // Panic containment, the typed twin of the uni-stream containment
            // above: reclaim the stream like a cancel, ship the interrupted
            // terminal unless the core cancelled first, and fire the close
            // hooks exactly once behind their own containment. Normal typed
            // exits mark close_notified before driving their hooks, so a
            // panicking hook is never re-driven here.
            let cancelled = cancellation.is_cancelled();
            self.cancel_stream(&stream_id);
            if !terminal.frame_sent && !cancelled {
                outbound.send(
                    stream_error_response(
                        stream_id.clone(),
                        &BackendError::internal("backend panicked"),
                    )
                    .encode_to_vec(),
                );
            }
            if !terminal.close_notified {
                let notify = std::panic::AssertUnwindSafe(notify_stream_close(
                    self,
                    &ctx,
                    StreamCloseReason::Error,
                ))
                .catch_unwind();
                if notify.await.is_err() {
                    tracing::warn!(stream_id = %stream_id, "on_stream_close hook panicked during panic containment");
                }
            }
        }
    }

    /// Open a model-controlled 1:N stream (`predict_decoupled`).
    ///
    /// The model pushes through [`ResponseSender`]; the runtime encodes every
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
        if !self.register_stream(
            &stream_id,
            ActiveStream::Decoupled {
                cancellation: cancellation.clone(),
            },
        ) {
            return;
        }

        let state = Arc::clone(self);
        let out = outbound.clone();
        // The predict subtask handle only exists once the body survived the
        // decode stage; the slot lets the panic containment abort the
        // subtask no matter where the driver task panicked.
        let predict_abort: Arc<Mutex<Option<tokio::task::AbortHandle>>> =
            Arc::new(Mutex::new(None));
        tokio::spawn(async move {
            let sid = stream_id.clone();
            let mut terminal = StreamTerminal::default();
            let mut ctx = state.request_context(request.meta.clone());
            ctx.mode = RequestMode::Decoupled;
            ctx.cancellation = cancellation.clone();
            let run = {
                let state = Arc::clone(&state);
                let out = out.clone();
                let cancellation = cancellation.clone();
                let sid = sid.clone();
                let predict_abort = Arc::clone(&predict_abort);
                let terminal = &mut terminal;
                let ctx = &mut ctx;
                std::panic::AssertUnwindSafe(async move {
                    let decoded = {
                        let backend = state.backend.read().await;
                        let pipeline =
                            Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
                        pipeline.decode_stream(request, ctx).await
                    };
                    let input = match decoded {
                        Ok(DecodedStream::Input(input)) => input,
                        Ok(DecodedStream::Early(response)) => {
                            out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                            // Python counts the preprocess-early response as the
                            // stream's only chunk.
                            out.send(
                                stream_done_frame(&sid, pb_stream_metrics(&state.metrics, 1))
                                    .encode_to_vec(),
                            );
                            terminal.frame_sent = true;
                            terminal.close_notified = true;
                            notify_stream_close(&state, ctx, StreamCloseReason::Done).await;
                            state.remove_stream(&sid);
                            return;
                        }
                        Ok(DecodedStream::Recovered(response)) => {
                            out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                            // The recovered-error path passes no tokens (Python parity).
                            out.send(
                                stream_done_frame(&sid, pb_stream_metrics(&state.metrics, 0))
                                    .encode_to_vec(),
                            );
                            terminal.frame_sent = true;
                            terminal.close_notified = true;
                            notify_stream_close(&state, ctx, StreamCloseReason::Error).await;
                            state.remove_stream(&sid);
                            return;
                        }
                        Err(error) => {
                            out.send(stream_error_response(sid.clone(), &error).encode_to_vec());
                            terminal.frame_sent = true;
                            terminal.close_notified = true;
                            notify_stream_close(&state, ctx, StreamCloseReason::Error).await;
                            state.remove_stream(&sid);
                            return;
                        }
                    };

                    let (tx, mut rx) = mpsc::channel::<DecoupledEvent<B::Output>>(16);
                    let sender = ResponseSender::new(tx, cancellation.clone());

                    let predict_state = Arc::clone(&state);
                    let predict_ctx = (*ctx).clone();
                    let mut predict = tokio::spawn(async move {
                        let backend = predict_state.backend.read().await;
                        backend.predict_decoupled(input, &predict_ctx, sender).await
                    });
                    *predict_abort.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some(predict.abort_handle());

                    let mut reason = StreamCloseReason::Done;
                    let mut error: Option<BackendError> = None;
                    let mut predict_done = false;
                    // A spent deadline ends the stream with the same terminal
                    // error frame the uni/typed shapes emit; the model may
                    // keep pushing (even ignoring cancellation), so the loop
                    // itself must enforce it.
                    let mut deadline_cut = false;
                    // Per-stream emitted-chunk count for the Done metrics (never the
                    // shared handle — concurrent streams must not misattribute).
                    let mut tokens_generated = 0u64;
                    // # Cancel Safety
                    //
                    // Every arm wakes on the cancellation token, so a cancel reclaims
                    // the session even when the model holds a sender clone and stops
                    // pushing. A cancelled stream emits no terminal frame; `predict`
                    // is aborted after the loop, which releases the model's own
                    // sender clones. Chunks queued behind a terminal decision are
                    // dropped.
                    loop {
                        if deadline_passed(&ctx.meta) {
                            deadline_cut = true;
                            reason = StreamCloseReason::Deadline;
                            break;
                        }
                        if cancellation.is_cancelled() {
                            reason = StreamCloseReason::Cancel;
                            break;
                        }
                        tokio::select! {
                            _ = cancellation.cancelled() => {
                                reason = StreamCloseReason::Cancel;
                                break;
                            }
                            _ = wait_for_deadline(&ctx.meta) => {
                                deadline_cut = true;
                                reason = StreamCloseReason::Deadline;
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
                                        match process_stream_output(&state, output, ctx).await {
                                            Ok(ChunkOutcome::Emit(response)) => {
                                                out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                                                tokens_generated += 1;
                                            }
                                            Ok(ChunkOutcome::Early(response)) => {
                                                // The early response is the final
                                                // chunk: the stream ends cleanly with
                                                // one Done; chunks queued behind it
                                                // (including model-held sender
                                                // clones) never ship. An early frame
                                                // counts as one chunk (Python parity).
                                                out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                                                tokens_generated += 1;
                                                break;
                                            }
                                            Ok(ChunkOutcome::Recovered(response)) => {
                                                out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                                                // The recovered-error path passes no
                                                // tokens (Python parity).
                                                tokens_generated = 0;
                                                reason = StreamCloseReason::Error;
                                                break;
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
                                            break;
                                        }
                                        // The sender drop races the predict task's
                                        // completion. Join a task that has already
                                        // finished so a returned error surfaces as
                                        // the terminal error frame instead of a
                                        // spurious Done (the order is otherwise
                                        // random in `select!`).
                                        if !predict_done && predict.is_finished() {
                                            match (&mut predict).await {
                                                Ok(Err(predict_error)) => {
                                                    error = Some(predict_error);
                                                    reason = StreamCloseReason::Error;
                                                }
                                                Ok(Ok(())) => {}
                                                Err(join_error) => {
                                                    error = Some(BackendError::internal(
                                                        format!(
                                                            "predict_decoupled task failed: {join_error}"
                                                        ),
                                                    ));
                                                    reason = StreamCloseReason::Error;
                                                }
                                            }
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                    }

                    // The model must not keep streaming after a terminal decision.
                    if deadline_cut {
                        // Release any model-held sender clone the same way a
                        // cancel does; the predict task is aborted below.
                        cancellation.cancel();
                    }
                    predict.abort();
                    if deadline_cut {
                        out.send(stream_deadline_error_frame(&sid).encode_to_vec());
                        terminal.frame_sent = true;
                    } else if reason == StreamCloseReason::Cancel {
                        // A cancelled stream emits no terminal frame.
                    } else if let Some(error) = &error {
                        out.send(stream_error_response(sid.clone(), error).encode_to_vec());
                        terminal.frame_sent = true;
                    } else {
                        out.send(
                            stream_done_frame(
                                &sid,
                                pb_stream_metrics(&state.metrics, tokens_generated),
                            )
                            .encode_to_vec(),
                        );
                        terminal.frame_sent = true;
                    }
                    // Mark before the hooks run: containment must never re-drive a
                    // panicking on_stream_close.
                    terminal.close_notified = true;
                    notify_stream_close(&state, ctx, reason).await;
                    state.remove_stream(&sid);
                })
            };
            if run.catch_unwind().await.is_err() {
                // Panic containment, the stream twin of the request-boundary
                // containment in the socket loop: reclaim the stream before
                // shipping anything (abort the predict subtask, flip the
                // token, drop the entry and any queued frames), then emit
                // the terminal the panic interrupted — unless the core
                // cancelled first, which already settled the stream.
                let cancelled = cancellation.is_cancelled();
                if let Some(handle) = predict_abort
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                {
                    handle.abort();
                }
                state.cancel_stream(&sid);
                if !terminal.frame_sent && !cancelled {
                    out.send(
                        stream_error_response(
                            sid.clone(),
                            &BackendError::internal("backend panicked"),
                        )
                        .encode_to_vec(),
                    );
                }
                if !terminal.close_notified {
                    notify_stream_close(&state, &ctx, StreamCloseReason::Error).await;
                }
            }
        });
    }
}

/// Where a chunk/close frame goes: a live bidi session, an active non-bidi
/// stream, an open still in flight, or nowhere.
enum StreamFrameTarget {
    Bidi,
    /// Uni/decoupled: chunks are a protocol error, close cancels.
    Active,
    /// The open frame arrived but its session has not registered yet;
    /// queued frames wait for the open to drain them.
    Opening,
    Unknown,
}

/// Python `_make_stream_error(stream_id, "bidi stream not found")` parity:
/// the message rides the StreamError verbatim (no structured JSON body).
fn bidi_stream_not_found_frame(stream_id: &str) -> pb::Response {
    pb::Response {
        uid: format!("stream-error-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                message: "bidi stream not found".to_string(),
            })),
        })),
    }
}

const BIDI_FRAMING_CONTENT_TYPE: &str = "application/x-lite-bidi";

/// Python `_payload_content_type` parity: the bidi framing content type
/// names the LPM transport wrapper, not the payload, so payload dispatch
/// treats it as absent — the JSON default applies. Any other value (or a
/// missing header) is the payload's own content type.
pub(super) fn stream_payload_content_type(headers: &Headers) -> &str {
    match headers.get("content-type") {
        Some(value)
            if value
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case(BIDI_FRAMING_CONTENT_TYPE) =>
        {
            "application/json"
        }
        Some(value) => value,
        None => "application/json",
    }
}

/// Stream-open payload decoding: identical to [`inbound_payload`] except the
/// bidi framing content type keeps the JSON default (Python
/// `_handle_stream_open_async` applies `_payload_content_type` on every
/// stream open).
fn stream_open_payload(data: Bytes, headers: &Headers) -> Result<InboundPayload, BackendError> {
    let Some(declared) = headers.get("content-type") else {
        return inbound_payload(data, headers);
    };
    if stream_payload_content_type(headers) == declared {
        return inbound_payload(data, headers);
    }
    // The framing type mapped to the JSON default; Headers::get returns the
    // first match, so the mapped value must replace the entry, not shadow it.
    let mapped = Headers::from_pairs(headers.iter().map(|(name, value)| {
        if name.eq_ignore_ascii_case("content-type") {
            (name.to_string(), "application/json".to_string())
        } else {
            (name.to_string(), value.to_string())
        }
    }));
    inbound_payload(data, &mapped)
}

/// Terminal state of a typed OpenAI stream loop.
enum OpenAiStreamEnd {
    /// The backend stream ran to exhaustion; Done still goes out.
    Completed,
    /// A terminal error frame is already on the wire; Python follows a
    /// chunk error with Done, so the caller still sends it.
    Failed,
    /// A cancel flipped mid-stream; the wire stays silent.
    Cancelled,
    /// The deadline error frame is already on the wire and is terminal.
    DeadlineCut,
}

/// Exact token usage a typed OpenAI chunk may carry.
trait ChunkUsage {
    fn usage(&self) -> Option<&worker_protocol::ChatUsage>;
}

impl ChunkUsage for worker_protocol::ChatChunk {
    fn usage(&self) -> Option<&worker_protocol::ChatUsage> {
        self.usage.as_ref()
    }
}

impl ChunkUsage for worker_protocol::CompletionChunk {
    fn usage(&self) -> Option<&worker_protocol::ChatUsage> {
        self.usage.as_ref()
    }
}

/// Drive one typed OpenAI chunk stream (`chat`/`completions`).
///
/// Cancellation and the deadline are checked between chunks, and the wait
/// for the next chunk is interruptible so a parked backend stream cannot
/// outlive either. `biased` keeps the outcome deterministic when a chunk and
/// a terminal condition are ready together: the chunk is taken first, then
/// the checks decide whether it may ship (a cancelled stream never ships;
/// the chunk that crosses the deadline ships before the cut).
///
/// Usage attached to any chunk (providers usually put it on the terminal
/// chunk) is mirrored into the shared handle, so the Done frame reports
/// exact totals; output reports accumulate across chunks.
async fn drive_openai_stream<T: serde::Serialize + ChunkUsage>(
    mut stream: futures::stream::BoxStream<'_, Result<T, BackendError>>,
    ctx: &RequestContext,
    stream_id: &str,
    out: &Outbound,
    chunk_label: &str,
) -> OpenAiStreamEnd {
    loop {
        let item = tokio::select! {
            biased;
            item = stream.next() => item,
            _ = ctx.cancellation.cancelled() => return OpenAiStreamEnd::Cancelled,
            _ = wait_for_deadline(&ctx.meta) => {
                out.send(stream_deadline_error_frame(stream_id).encode_to_vec());
                return OpenAiStreamEnd::DeadlineCut;
            }
        };
        let Some(item) = item else {
            return OpenAiStreamEnd::Completed;
        };
        // A cancel that raced the chunk suppresses it.
        if ctx.is_cancelled() {
            return OpenAiStreamEnd::Cancelled;
        }
        match item {
            Ok(chunk) => match serde_json::to_vec(&chunk) {
                Ok(bytes) => {
                    if let Some(usage) = chunk.usage() {
                        ctx.metrics.report_token_usage(
                            Some(u64::from(usage.prompt_tokens)),
                            Some(u64::from(usage.completion_tokens)),
                        );
                    }
                    out.send(stream_chunk_bytes(stream_id, bytes).encode_to_vec());
                }
                Err(error) => {
                    out.send(
                        stream_error_response(
                            stream_id.to_string(),
                            &BackendError::internal(format!("serialize {chunk_label}: {error}")),
                        )
                        .encode_to_vec(),
                    );
                    return OpenAiStreamEnd::Failed;
                }
            },
            Err(error) => {
                out.send(stream_error_response(stream_id.to_string(), &error).encode_to_vec());
                return OpenAiStreamEnd::Failed;
            }
        }
        // Python parity: the chunk that crosses the deadline still ships;
        // the cut lands between chunks.
        if deadline_passed(&ctx.meta) {
            out.send(stream_deadline_error_frame(stream_id).encode_to_vec());
            return OpenAiStreamEnd::DeadlineCut;
        }
    }
}

#[cfg(test)]
mod tests {
    use worker_backend::StageOutcome;

    include!("stream_tests.rs");
    include!("stream_callback_tests.rs");
    include!("stream_metrics_tests.rs");
    include!("stream_fallback_tests.rs");
    include!("stream_bidi_tests.rs");
    include!("stream_open_parse_tests.rs");
    include!("stream_bidi_open_tests.rs");
    include!("stream_panic_tests.rs");
    include!("stream_overflow_tests.rs");
    include!("stream_cancel_race_tests.rs");
    include!("stream_deadline_tests.rs");
}
