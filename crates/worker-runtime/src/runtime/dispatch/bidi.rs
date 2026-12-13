//! Duplex (bidi) session dispatch.

use super::*;

/// Terminal signal a bidi session raises through its sender: `close()` ends
/// the session cleanly, `error()` fails it. Mirrors `DecoupledEvent`.
enum BidiTerminal {
    Close,
    /// An `after_predict` hook short-circuited: the early response already
    /// shipped as the final chunk, so `on_close` runs quietly (its pushes
    /// are dropped) and the session ends with Done.
    EarlyClose,
    /// An error hook supplied the final chunk; Done still goes out but close
    /// hooks observe Error.
    RecoveredClose,
    Error(BackendError),
    /// The request deadline elapsed while the encoder was waiting; the
    /// session emits the deadline error frame (the drain never ships a
    /// terminal itself).
    Deadline,
}

/// What the session loop waits on: a core command, or a terminal signal from
/// the model side (delivered out of band so the drain never blocks behind an
/// in-flight `on_chunk`).
enum SessionEvent {
    Command(Option<BidiCommand>),
    Terminal(BidiTerminal),
    /// The encoder task ended without a terminal signal.
    DrainEnded,
}

impl<B: Backend> RuntimeState<B> {
    /// Open a bidirectional session (`Backend::bidi_stream`).
    ///
    /// # Cancel Safety
    ///
    /// A cancel (stream removed from the table, token flipped) ends the
    /// session without a terminal frame: the session loop runs `on_close`
    /// once, the drain stops at the token, and model-held sender clones are
    /// released when the session drops — none of them can park the teardown.
    /// The spawned session task always terminates; the panic containment
    /// around it cancels the token, aborts the drain, and joins it before
    /// emitting the error terminal.
    pub(super) async fn open_bidi(
        self: &Arc<Self>,
        stream_id: String,
        request: InboundRequest,
        outbound: &Outbound,
    ) {
        let cancellation = Cancellation::default();
        let mut ctx = self.request_context(request.meta.clone());
        ctx.mode = RequestMode::Bidi;
        ctx.cancellation = cancellation.clone();

        // Register before awaiting the backend so chunk/close frames that
        // overtook the open can find (and enqueue behind) this session. The
        // queue detach below reads the buffer's final state, so a buffer that
        // overflowed any time before the detach — whatever chunk/close frames
        // interleaved with the registration — lands in the one Overflowed
        // branch: reclaim the just-registered entry and surface the single
        // error without starting a session that would execute a truncated
        // conversation.
        let (commands_tx, mut commands_rx) = mpsc::channel::<BidiCommand>(16);
        // Registration and the cancel race serialize on `streams` and then
        // `opening` (the same order `cancel_stream` and `frame_target` use).
        // If a cancel ran first it left a `Cancelled` mark, and the open must
        // not register: the cancel already purged the pending queue, so a
        // session started now would never be reclaimed. If registration wins,
        // the cancel finds the entry and flips the token, which the check
        // below observes before any user code runs.
        if !self.register_stream(
            &stream_id,
            ActiveStream::Bidi {
                cancellation: cancellation.clone(),
                commands: commands_tx.clone(),
            },
        ) {
            // No session ever opened, so no close hooks run either. The
            // cancel already cleared the pending queue; drop the receivers
            // with the abandoned open.
            return;
        }
        // Detach the buffer through the same locked flush later frames use:
        // taking the queue and delivering it must be one critical section,
        // or a concurrent flush could ship a newer frame ahead of the
        // buffered prefix. A prefix that does not fit the session command
        // channel is refused like a buffer overflow — a truncated
        // conversation must never run.
        match self.flush_pending_commands(&stream_id) {
            FlushPending::Overflowed { send_error } => {
                tracing::debug!(stream_id = %stream_id, "bidi session buffer overflowed at open");
                self.cancel_stream(&stream_id);
                if send_error {
                    outbound.send(
                        stream_error_response(
                            stream_id.clone(),
                            &BackendError::internal(PENDING_OVERFLOW_MESSAGE),
                        )
                        .encode_to_vec(),
                    );
                }
                return;
            }
            FlushPending::NoSession | FlushPending::Delivered => {}
        }
        // A cancel that raced the registration (core first-frame timeout)
        // removed the entry and flipped this token; do not start user code
        // for a session the core already abandoned. No terminal frame and no
        // close hook: the session never opened.
        if cancellation.is_cancelled() {
            self.remove_stream(&stream_id);
            return;
        }

        let session = {
            let backend = self.backend.read().await;
            // The factory is synchronous user code: a panic is contained
            // here, inside the stream boundary, so the early registration is
            // reclaimed and the error tail runs instead of leaking the
            // session into the stream table.
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| backend.bidi_stream(&ctx)))
        };
        let mut session = match session {
            Ok(Ok(session)) => session,
            Ok(Err(error)) => {
                // Python `_handle_stream_error` parity for a rejected bidi
                // factory: the on_error hooks run before the
                // terminal frame (an override ships as the final chunk +
                // Done with zero tokens), and close hooks observe Error. No
                // session ever opened, so no on_close runs.
                self.remove_stream(&stream_id);
                self.fail_stream_open(&stream_id, request.meta, &error, false, outbound)
                    .await;
                return;
            }
            Err(_) => {
                // Python `bidi_stream failed` parity for a panicking factory:
                // same tail as a rejection, with the internal panic error.
                self.remove_stream(&stream_id);
                self.fail_stream_open(
                    &stream_id,
                    request.meta,
                    &BackendError::internal("backend panicked"),
                    false,
                    outbound,
                )
                .await;
                return;
            }
        };

        let (output_tx, mut output_rx) = mpsc::channel::<BidiEvent<B::Output>>(16);
        let sender = BidiSender::new(output_tx, cancellation.clone());
        let state = Arc::clone(self);
        let out = outbound.clone();
        // The content type locked at open dispatches every mid-stream chunk
        // (Python `_handle_stream_chunk_async` parity): JSON sessions parse
        // before `on_chunk`, non-JSON sessions keep raw bytes.
        let chunk_is_json =
            is_json_content_type(stream::stream_payload_content_type(&ctx.meta.headers));
        let initial = BidiOpen {
            meta: request.meta.clone(),
            payload: request.payload,
        };
        // Per-session emitted-chunk count for the Done metrics (never the
        // shared handle — concurrent sessions must not misattribute). The
        // drain increments it for counted chunks; `on_open` pushes ship
        // through an uncounted sender clone (Python counts on_chunk and
        // on_close outputs only).
        let tokens_generated = Arc::new(std::sync::atomic::AtomicU64::new(0));

        // The drain runs outside the session body so the panic containment
        // below can abort and join it: a queued chunk must never ship
        // behind the error terminal the containment emits.
        let drain_state = Arc::clone(&state);
        let mut drain_ctx = ctx.clone();
        let drain_out = out.clone();
        let drain_cancel = cancellation.clone();
        let drain_sid = stream_id.clone();
        let drain_tokens = Arc::clone(&tokens_generated);
        let (terminal_tx, mut terminal_rx) = mpsc::channel::<BidiTerminal>(1);
        // The session task signals the exact moment it stops accepting new
        // events (after `on_close` returned and its own sender dropped). The
        // drain then flushes whatever `on_close` queued and exits, so a model
        // that retains a `BidiSender` clone cannot park a clean close: the
        // SDK contract says clones never keep a session alive.
        let (drain_stop_tx, mut drain_stop_rx) = mpsc::channel::<()>(1);
        let mut drain = tokio::spawn(async move {
            // The first terminal signal wins: a close still flushes the
            // on_close balance, and a later error must not cut that
            // flush short by ending the drain.
            let mut terminal_seen = false;
            // Once the session stops, only deliver the already-queued tail;
            // pushes from retained clones after that point are dropped.
            let mut stopping = false;
            loop {
                // # Cancel Safety
                //
                // The recv is raced against the session token: a model
                // that holds a sender clone but stops sending must not
                // park this drain past a cancel — the session task joins
                // this task before it can finish. Events already queued
                // when the cancel lands are dropped (a cancelled session
                // emits no terminal frame). This task owns no cleanup of
                // its own: `on_close` and the close notification run in
                // the session task.
                let event = if stopping {
                    match output_rx.try_recv() {
                        Ok(event) => event,
                        Err(_) => return None,
                    }
                } else {
                    tokio::select! {
                        _ = drain_cancel.cancelled() => return None,
                        _ = wait_for_deadline(&drain_ctx.meta) => {
                            // Hand the terminal decision to the session task,
                            // which owns the single terminal frame. Never
                            // block here: the session may already be leaving.
                            let _ = terminal_tx.try_send(BidiTerminal::Deadline);
                            return None;
                        }
                        _ = drain_stop_rx.recv() => {
                            // Flush the balance queued before the stop on the
                            // next iterations, then end.
                            stopping = true;
                            continue;
                        }
                        event = output_rx.recv() => match event {
                            Some(event) => event,
                            None => return None,
                        },
                    }
                };
                if drain_cancel.is_cancelled() {
                    return None;
                }
                match event {
                    BidiEvent::Item { output, counted } => {
                        match process_stream_output(&drain_state, output, &mut drain_ctx).await {
                            Ok(ChunkOutcome::Emit(response)) => {
                                if counted {
                                    drain_tokens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                }
                                drain_out
                                    .send(stream_chunk_frame(&drain_sid, response).encode_to_vec())
                            }
                            Ok(ChunkOutcome::Early(response)) => {
                                // An early frame counts as one chunk
                                // (Python parity) — but only when the
                                // triggering push was itself counted; an
                                // on_open early reports zero.
                                if counted {
                                    drain_tokens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                }
                                drain_out
                                    .send(stream_chunk_frame(&drain_sid, response).encode_to_vec());
                                // The early response is the final chunk:
                                // stop draining so nothing queued behind
                                // it ships, and ask the session task to
                                // close. try_send because a full buffer
                                // means a terminal is already pending —
                                // blocking here could deadlock the drain
                                // join if the session exits its loop
                                // without consuming it.
                                let _ = terminal_tx.try_send(BidiTerminal::EarlyClose);
                                return None;
                            }
                            Ok(ChunkOutcome::Recovered(response)) => {
                                drain_out
                                    .send(stream_chunk_frame(&drain_sid, response).encode_to_vec());
                                let _ = terminal_tx.try_send(BidiTerminal::RecoveredClose);
                                return None;
                            }
                            Err(encode_error) => return Some(encode_error),
                        }
                    }
                    BidiEvent::Close => {
                        if !terminal_seen {
                            terminal_seen = true;
                            // Keep draining: the `on_close` balance may
                            // still push a final chunk before Done.
                            let _ = terminal_tx.send(BidiTerminal::Close).await;
                        }
                    }
                    BidiEvent::Error(event_error) => {
                        if terminal_seen {
                            continue;
                        }
                        // An error ends the session immediately; chunks
                        // queued behind it are dropped (decoupled parity).
                        let _ = terminal_tx.send(BidiTerminal::Error(event_error)).await;
                        return None;
                    }
                }
            }
        });

        tokio::spawn(async move {
            let sid = stream_id.clone();
            // Terminal ownership shared with the panic containment below:
            // at most one terminal frame and one close notification per
            // session, even when a user hook panics mid-teardown.
            let mut terminal = StreamTerminal::default();
            let run = {
                let state = Arc::clone(&state);
                let out = out.clone();
                let ctx = ctx.clone();
                let cancellation = cancellation.clone();
                let sid = sid.clone();
                let terminal = &mut terminal;
                let terminal_rx = &mut terminal_rx;
                let drain = &mut drain;
                std::panic::AssertUnwindSafe(async move {
                    let mut reason = StreamCloseReason::Done;
                    let mut error: Option<BackendError> = None;
                    // An `on_error` replacement ended the session: Done still goes
                    // out but reports zero tokens (Python parity).
                    let mut recovered = false;
                    // Chunk parse/handler failures use Python's full error sequence:
                    // quiet on_close, then on_error. Other terminal paths
                    // keep their established direct-frame behavior.
                    let mut notify_failure = false;
                    let mut quiet_close = false;
                    // A malformed JSON chunk ended the session before `on_chunk`:
                    // the terminal frame goes through the on_error hook tail.
                    let mut parse_failure: Option<BackendError> = None;
                    // The request deadline elapsed before the session closed;
                    // the terminal frame is the deadline error, not Done.
                    let mut deadline_cut = false;
                    tracing::debug!(stream_id = %sid, "bidi on_open");
                    // Set once the encoder task has been joined inside the loop, so
                    // the shared flush below does not await it twice.
                    let mut drain_joined = false;
                    // `on_open` pushes ship through an uncounted sender: they reach
                    // the wire but do not count toward tokens_generated (Python
                    // counts on_chunk/on_close outputs only). The counting flag is
                    // shared with every clone and switches on after the call.
                    let open_sender = sender.clone().uncounted();
                    let opened = session.on_open(initial, &open_sender).await;
                    // Later sends through any retained clone count toward the stream
                    // total; only outputs produced during on_open are excluded.
                    open_sender.count_tokens();
                    drop(open_sender);
                    if let Err(open_error) = opened {
                        tracing::debug!(stream_id = %sid, error = %open_error, "bidi on_open failed");
                        error = Some(open_error);
                        reason = StreamCloseReason::Error;
                        // Python `_handle_stream_error` parity: a failed on_open runs
                        // the on_error hooks like any other handler
                        // failure, but on_open never completed, so no quiet on_close
                        // balances it (Python passes no extra_cleanup here).
                        notify_failure = true;
                    } else {
                        loop {
                            // A spent deadline ends the session even when the
                            // core keeps sending chunks: check it between
                            // events, and race the recv waits against it so a
                            // parked session cannot outlive the deadline.
                            if deadline_passed(&ctx.meta) {
                                deadline_cut = true;
                                reason = StreamCloseReason::Deadline;
                                cancellation.cancel();
                                break;
                            }
                            let event = if cancellation.is_cancelled() {
                                // The session was removed from the table: the core
                                // cancelled it. Balance on_close without a terminal
                                // frame.
                                SessionEvent::Command(None)
                            } else {
                                tokio::select! {
                                    command = commands_rx.recv() => SessionEvent::Command(command),
                                    terminal = terminal_rx.recv() => match terminal {
                                        Some(terminal) => SessionEvent::Terminal(terminal),
                                        None => SessionEvent::DrainEnded,
                                    },
                                    _ = wait_for_deadline(&ctx.meta) => {
                                        deadline_cut = true;
                                        reason = StreamCloseReason::Deadline;
                                        cancellation.cancel();
                                        break;
                                    }
                                }
                            };
                            match event {
                                SessionEvent::Command(Some(BidiCommand::Chunk(mut chunk))) => {
                                    if chunk_is_json {
                                        // A JSON session parses every chunk before
                                        // `on_chunk`; malformed JSON is terminal,
                                        // never a silent raw chunk (Python parity).
                                        match bidi_chunk_payload(&chunk.data) {
                                            Ok(payload) => chunk.payload = payload,
                                            Err(chunk_parse_error) => {
                                                parse_failure = Some(chunk_parse_error);
                                                notify_failure = true;
                                                quiet_close = true;
                                                break;
                                            }
                                        }
                                    }
                                    if let Err(chunk_error) = session.on_chunk(chunk, &sender).await
                                    {
                                        error = Some(chunk_error);
                                        reason = StreamCloseReason::Error;
                                        notify_failure = true;
                                        quiet_close = true;
                                        break;
                                    }
                                }
                                SessionEvent::Command(Some(BidiCommand::Close))
                                | SessionEvent::Terminal(BidiTerminal::Close) => {
                                    // Client close and model `close()` share the clean
                                    // path: `on_close` runs exactly once, then Done.
                                    if let Err(close_error) = session.on_close(&sender).await {
                                        error = Some(close_error);
                                        reason = StreamCloseReason::Error;
                                    }
                                    break;
                                }
                                SessionEvent::Terminal(BidiTerminal::EarlyClose) => {
                                    // The early chunk is already on the wire; on_close
                                    // stays balanced but quiet (Python parity) and the
                                    // session ends with Done.
                                    let _ = session.on_close(&sender).await;
                                    break;
                                }
                                SessionEvent::Terminal(BidiTerminal::RecoveredClose) => {
                                    let _ = session.on_close(&sender).await;
                                    recovered = true;
                                    reason = StreamCloseReason::Error;
                                    break;
                                }
                                SessionEvent::Terminal(BidiTerminal::Error(event_error)) => {
                                    error = Some(event_error);
                                    reason = StreamCloseReason::Error;
                                    break;
                                }
                                SessionEvent::Terminal(BidiTerminal::Deadline) => {
                                    deadline_cut = true;
                                    reason = StreamCloseReason::Deadline;
                                    cancellation.cancel();
                                    break;
                                }
                                SessionEvent::Command(None) => {
                                    let _ = session.on_close(&sender).await;
                                    if cancellation.is_cancelled() {
                                        reason = StreamCloseReason::Cancel;
                                    }
                                    break;
                                }
                                SessionEvent::DrainEnded => {
                                    drain_joined = true;
                                    let result = match (&mut *drain).await {
                                        Ok(error) => error,
                                        Err(join_error) => Some(BackendError::internal(format!(
                                            "bidi encoder task failed: {join_error}"
                                        ))),
                                    };
                                    if let Some(drain_error) = result {
                                        error = Some(drain_error);
                                        reason = StreamCloseReason::Error;
                                        break;
                                    }
                                    // A clean encoder exit without a signal only
                                    // happens under cancellation: same shape as the
                                    // commands channel closing.
                                    let _ = session.on_close(&sender).await;
                                    if cancellation.is_cancelled() {
                                        reason = StreamCloseReason::Cancel;
                                    }
                                    break;
                                }
                            }
                        }
                    }

                    // Chunk parse/handler failures keep `on_close` balanced but
                    // quiet (Python `_handle_stream_error` extra_cleanup parity):
                    // the close runs on a dead-end sender so its pushes never reach
                    // the wire behind the terminal frame, and a close error is
                    // swallowed exactly like Python's exception-isolated quiet close.
                    if quiet_close {
                        let (quiet_tx, quiet_rx) = mpsc::channel::<BidiEvent<B::Output>>(1);
                        drop(quiet_rx);
                        let quiet = BidiSender::new(quiet_tx, cancellation.clone());
                        let _ = session.on_close(&quiet).await;
                        error = parse_failure.or(error);
                        reason = StreamCloseReason::Error;
                    }

                    // Drop the session before joining the drain: a model that stored
                    // a sender clone (e.g. for background pushes) keeps the output
                    // channel open, and the drain join below would never return.
                    // Dropping the sender lets the encoder task finish flushing.
                    drop(session);
                    drop(sender);
                    // Signal the stop only after `on_close` returned and the
                    // session's own sender dropped: everything it queued is
                    // already in the channel, so the drain flushes that tail
                    // and exits without waiting for retained clones.
                    let _ = drain_stop_tx.try_send(());
                    if !drain_joined {
                        let drain_error = match drain.await {
                            Ok(error) => error,
                            Err(join_error) => Some(BackendError::internal(format!(
                                "bidi encoder task failed: {join_error}"
                            ))),
                        };
                        if let Some(drain_error) = drain_error {
                            error = Some(drain_error);
                            reason = StreamCloseReason::Error;
                        }
                    }
                    if cancellation.is_cancelled() && !deadline_cut {
                        reason = StreamCloseReason::Cancel;
                    }

                    if deadline_cut {
                        // The drain was stopped by the flipped token; ship the
                        // same deadline terminal the other stream shapes use.
                        out.send(stream_deadline_error_frame(&sid).encode_to_vec());
                        terminal.frame_sent = true;
                    } else if reason == StreamCloseReason::Cancel {
                        // A cancelled session emits no terminal frame.
                    } else if let Some(error) = &error {
                        // Python `_handle_stream_error` parity for a chunk parse or
                        // handler failure: `on_error`/`on_error` hooks run first,
                        // and an override ships as the final chunk + Done (zero
                        // tokens) instead of the error frame.
                        let replacement = if notify_failure {
                            let backend = state.backend.read().await;
                            let pipeline = Pipeline::new(
                                &*backend,
                                state.callbacks.as_slice(),
                                &state.metrics,
                            );
                            pipeline.notify_error(&ctx, error).await
                        } else {
                            None
                        };
                        if let Some(response) = replacement {
                            out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                            out.send(
                                stream_done_frame(&sid, pb_stream_metrics(&state.metrics, 0))
                                    .encode_to_vec(),
                            );
                        } else {
                            out.send(stream_error_response(sid.clone(), error).encode_to_vec());
                        }
                        // The terminal frame is on the wire: even if a close hook
                        // panics below, the containment path must not ship a second
                        // one.
                        terminal.frame_sent = true;
                    } else {
                        // The drain was joined above, so every counted chunk is
                        // visible. A recovered error passes no tokens (Python
                        // parity); otherwise the count is the emitted on_chunk and
                        // on_close chunks, including a counted early frame.
                        let tokens = if recovered {
                            0
                        } else {
                            tokens_generated.load(std::sync::atomic::Ordering::Relaxed)
                        };
                        out.send(
                            stream_done_frame(&sid, pb_stream_metrics(&state.metrics, tokens))
                                .encode_to_vec(),
                        );
                        terminal.frame_sent = true;
                    }
                    // Mark before the hooks run: containment must never re-drive a
                    // panicking on_stream_close.
                    terminal.close_notified = true;
                    notify_stream_close(&state, &ctx, reason).await;
                    state.remove_stream(&sid);
                })
            };
            if run.catch_unwind().await.is_err() {
                // Panic containment, the session twin of the request-boundary
                // containment in the socket loop: reclaim the session like a
                // cancel (the token releases the drain and any model-held
                // sender clones, the entry and queued frames drop), stop the
                // drain so no queued chunk ships behind the error terminal,
                // then emit the terminal the panic interrupted — unless the
                // core cancelled first, which already settled the session.
                let cancelled = cancellation.is_cancelled();
                state.cancel_stream(&sid);
                drain.abort();
                let _ = drain.await;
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

/// Python `_parse_request_json` parity for a mid-stream chunk of a JSON
/// session: an empty chunk is `{}`; malformed JSON is a 400
/// `invalid_request_error` with code `invalid_json`.
fn bidi_chunk_payload(data: &Bytes) -> Result<InboundPayload, BackendError> {
    if data.is_empty() {
        return Ok(InboundPayload::Json(serde_json::Value::Object(
            Default::default(),
        )));
    }
    serde_json::from_slice(data)
        .map(InboundPayload::Json)
        .map_err(|error| {
            BackendError::bad_request(format!("invalid JSON in request body: {error}"))
                .with_code("invalid_json")
        })
}
