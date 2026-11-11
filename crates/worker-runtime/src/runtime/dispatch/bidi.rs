//! Duplex (bidi) session dispatch.

use super::*;

impl<B: Backend> RuntimeState<B> {
    /// Open a bidirectional session (`Backend::bidi`).
    pub(super) async fn open_bidi(
        self: &Arc<Self>,
        stream_id: String,
        request: InboundRequest,
        outbound: &Outbound,
    ) {
        let cancellation = Cancellation::default();
        let mut ctx = self.request_context(request.meta.clone());
        ctx.cancellation = cancellation.clone();

        // Register before awaiting the backend so chunk/close frames that
        // overtook the open can find (and enqueue behind) this session.
        let (commands_tx, mut commands_rx) = mpsc::channel::<BidiCommand>(16);
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                stream_id.clone(),
                ActiveStream::Bidi {
                    cancellation: cancellation.clone(),
                    commands: commands_tx.clone(),
                },
            );
        let pending = self.take_pending_commands(&stream_id);
        tracing::debug!(stream_id = %stream_id, pending = pending.len(), "bidi session registered");
        for command in pending {
            let _ = commands_tx.try_send(command);
        }

        let session = {
            let backend = self.backend.read().await;
            backend.bidi(&ctx)
        };
        let mut session = match session {
            Ok(session) => session,
            Err(error) => {
                self.remove_stream(&stream_id);
                outbound.send(stream_error_response(stream_id, &error).encode_to_vec());
                return;
            }
        };

        let (output_tx, mut output_rx) = mpsc::channel::<B::Output>(16);
        let sender = BidiSender::new(output_tx, cancellation.clone());
        let state = Arc::clone(self);
        let out = outbound.clone();
        let initial = BidiOpen {
            meta: request.meta.clone(),
            payload: request.payload,
        };

        tokio::spawn(async move {
            let sid = stream_id.clone();
            let mut reason = StreamCloseReason::Done;
            let mut error: Option<BackendError> = None;

            let drain_state = Arc::clone(&state);
            let drain_ctx = ctx.clone();
            let drain_out = out.clone();
            let drain_cancel = cancellation.clone();
            let drain_sid = sid.clone();
            let drain = tokio::spawn(async move {
                while let Some(output) = output_rx.recv().await {
                    if drain_cancel.is_cancelled() {
                        return None;
                    }
                    match encode_stream_output(&drain_state, output, &drain_ctx).await {
                        Ok(response) => {
                            drain_out.send(stream_chunk_frame(&drain_sid, response).encode_to_vec())
                        }
                        Err(encode_error) => return Some(encode_error),
                    }
                }
                None
            });

            tracing::debug!(stream_id = %sid, "bidi on_open");
            if let Err(open_error) = session.on_open(initial, &sender).await {
                tracing::debug!(stream_id = %sid, error = %open_error, "bidi on_open failed");
                error = Some(open_error);
                reason = StreamCloseReason::Error;
            } else {
                loop {
                    let command = if cancellation.is_cancelled() {
                        // The session was removed from the table: the core
                        // cancelled it. Balance on_close without a terminal
                        // frame.
                        None
                    } else {
                        commands_rx.recv().await
                    };
                    match command {
                        Some(BidiCommand::Chunk(chunk)) => {
                            if let Err(chunk_error) = session.on_chunk(chunk, &sender).await {
                                error = Some(chunk_error);
                                reason = StreamCloseReason::Error;
                                break;
                            }
                        }
                        Some(BidiCommand::Close) => {
                            if let Err(close_error) = session.on_close(&sender).await {
                                error = Some(close_error);
                                reason = StreamCloseReason::Error;
                            }
                            break;
                        }
                        None => {
                            let _ = session.on_close(&sender).await;
                            if cancellation.is_cancelled() {
                                reason = StreamCloseReason::Cancel;
                            }
                            break;
                        }
                    }
                }
            }

            // Drop the sender so the encoder task can finish flushing.
            drop(sender);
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
            if cancellation.is_cancelled() {
                reason = StreamCloseReason::Cancel;
            }

            if reason == StreamCloseReason::Cancel {
                // A cancelled session emits no terminal frame.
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
