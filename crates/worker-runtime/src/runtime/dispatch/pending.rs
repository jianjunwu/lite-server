//! Ordered buffer for chunk/close frames that overtake their stream open.
//!
//! The socket thread appends here in receive order before any per-frame task
//! runs, so a fast client cannot reorder a bidi conversation. The buffer is
//! bounded: past the cap the stream id is poisoned rather than grown, and the
//! open refuses to start a session that would execute a truncated
//! conversation.

use super::*;

/// The cap of buffered chunk/close frames per stream id. The buffer only
/// exists while a bidi open is in flight; past the cap the buffered prefix
/// is discarded and the id is poisoned (an explicit error, never a silent
/// drop behind the client's back).
const MAX_PENDING_STREAM_COMMANDS: usize = 64;

/// The one explicit error a poisoned buffer ships, whichever frame first
/// observes it (open, chunk, or close).
pub(crate) const PENDING_OVERFLOW_MESSAGE: &str = "bidi stream command queue overflowed";

/// What a flush did with a stream's buffered frames.
pub(crate) enum FlushPending {
    /// No live bidi session is registered under this id.
    NoSession,
    /// Every buffered frame reached the session command channel.
    Delivered,
    /// The session command channel could not take every frame. The buffer
    /// is poisoned and the session must be cancelled: a truncated
    /// conversation must never run. `send_error` is true for exactly one
    /// observer of the poison.
    Overflowed { send_error: bool },
}

/// Chunk/close frames buffered for one stream id.
pub(crate) enum PendingCommands {
    /// Frames waiting for the open to register its session.
    Queue(Vec<BidiCommand>),
    /// The buffer hit its cap: the stream is truncated. The open never
    /// starts a session and reclaims any early registration; the first
    /// frame that observes the poison ships one explicit error, tracked by
    /// `error_sent` so later frames stay quiet. Cancel/close/open all
    /// reclaim the entry.
    Overflowed { error_sent: bool },
}

impl Default for PendingCommands {
    fn default() -> Self {
        Self::Queue(Vec::new())
    }
}

impl PendingCommands {
    fn push(&mut self, command: BidiCommand) {
        match self {
            Self::Queue(queue) if queue.len() < MAX_PENDING_STREAM_COMMANDS => queue.push(command),
            // Discarding the buffered prefix alongside the new frame keeps
            // the poisoned entry small; the stream is dead either way.
            Self::Queue(_) => *self = Self::Overflowed { error_sent: false },
            Self::Overflowed { .. } => {}
        }
    }
}

impl<B: Backend> RuntimeState<B> {
    /// Append one chunk/close frame to a stream's ordered queue and mark
    /// every stream open in flight.
    ///
    /// This runs on the socket thread, before any per-frame task is spawned,
    /// so frames keep the order the worker received them in. Marking every
    /// open here is the only in-order point: a cancel that overtakes a
    /// non-bidi open must find the mark and make the open abandon, instead
    /// of being dropped and letting the model run to completion. A chunk that
    /// overtakes a bidi open queues behind it instead of failing as unknown;
    /// the open drains the queue once its session exists and later frames are
    /// flushed by their own handler.
    ///
    /// Route calls register their stream under the request uid, so they are
    /// marked here too: the receive loop dispatches a route call as its own
    /// task while a StreamCancel is handled inline.
    pub(crate) fn enqueue_stream_action(&self, request: &pb::Request) {
        if let Some(pb::request::Payload::RouteCall(_)) = &request.payload {
            // Keep an earlier cancel's mark: a duplicate open for the same
            // id must not revive a session the core already abandoned.
            self.opening
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(request.uid.clone())
                .or_insert(OpeningMark::Pending { bidi: false });
            return;
        }
        let Some(pb::request::Payload::Stream(stream)) = &request.payload else {
            return;
        };
        if let Some(pb::stream_request::Action::Open(open)) = &stream.action {
            let bidi = open.bidi.unwrap_or(false);
            self.opening
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(stream.stream_id.clone())
                .or_insert(OpeningMark::Pending { bidi });
            return;
        }
        let command = match &stream.action {
            Some(pb::stream_request::Action::Chunk(chunk)) => {
                BidiCommand::Chunk(BidiChunk::raw(chunk.data.clone()))
            }
            Some(pb::stream_request::Action::Close(_)) => BidiCommand::Close,
            _ => return,
        };
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(stream.stream_id.clone())
            .or_default()
            .push(command);
    }

    /// Deliver buffered frames to a session that registered after they were
    /// queued (no-op while no session exists yet).
    ///
    /// Take and delivery are one critical section, under the lock order the
    /// rest of the runtime uses (`streams` then `pending_commands`), so two
    /// concurrent flushers cannot interleave their batches and reorder a
    /// conversation the socket thread queued in receive order. Delivery is
    /// `try_send` only: a full channel is an overflow decision, never a
    /// blocking wait that could deadlock the lock holder.
    pub(super) fn flush_pending_commands(&self, stream_id: &str) -> FlushPending {
        let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ActiveStream::Bidi { commands, .. }) = streams.get(stream_id) else {
            return FlushPending::NoSession;
        };
        let mut pending = self
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match pending.remove(stream_id) {
            None => FlushPending::Delivered,
            Some(PendingCommands::Queue(queue)) => {
                for command in queue {
                    match commands.try_send(command) {
                        Ok(()) => {}
                        // The session task dropped its receiver: the entry is
                        // being reclaimed, so drop the tail quietly.
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            return FlushPending::NoSession;
                        }
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            // Poison the id under the lock so a concurrent
                            // frame observes it as already reported and does
                            // not ship a second error.
                            pending.insert(
                                stream_id.to_string(),
                                PendingCommands::Overflowed { error_sent: true },
                            );
                            return FlushPending::Overflowed { send_error: true };
                        }
                    }
                }
                FlushPending::Delivered
            }
            Some(PendingCommands::Overflowed { error_sent }) => {
                let send_error = !error_sent;
                pending.insert(
                    stream_id.to_string(),
                    PendingCommands::Overflowed { error_sent: true },
                );
                FlushPending::Overflowed { send_error }
            }
        }
    }

    pub(super) fn take_pending_commands(&self, stream_id: &str) -> PendingCommands {
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id)
            .unwrap_or_default()
    }

    /// Ship the overflow error exactly once per poisoned id. Returns whether
    /// the id is poisoned, so callers can stop treating the stream as live.
    /// The entry stays in the table: the open must still find the poison and
    /// reclaim its early registration, and only the open/cancel/close paths
    /// reclaim it.
    pub(super) fn report_pending_overflow(&self, stream_id: &str, outbound: &Outbound) -> bool {
        let mut pending = self
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(PendingCommands::Overflowed { error_sent }) = pending.get_mut(stream_id) else {
            return false;
        };
        if *error_sent {
            return true;
        }
        *error_sent = true;
        drop(pending);
        outbound.send(
            stream_error_response(
                stream_id.to_string(),
                &BackendError::internal(PENDING_OVERFLOW_MESSAGE),
            )
            .encode_to_vec(),
        );
        true
    }
}
