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
    /// Append one chunk/close frame to a stream's ordered queue.
    ///
    /// This runs on the socket thread, before any per-frame task is spawned,
    /// so frames keep the order the worker received them in. A bidi open is
    /// marked in flight here too — the only in-order point — so a chunk that
    /// overtakes the open queues behind it instead of failing as unknown.
    /// The open drains the queue once its session exists; later frames are
    /// flushed by their own handler.
    pub(crate) fn enqueue_stream_action(&self, request: &pb::Request) {
        let Some(pb::request::Payload::Stream(stream)) = &request.payload else {
            return;
        };
        if let Some(pb::stream_request::Action::Open(open)) = &stream.action {
            if open.bidi.unwrap_or(false) {
                self.opening
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(stream.stream_id.clone());
            }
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
        let PendingCommands::Queue(pending) = self.take_pending_commands(stream_id) else {
            return;
        };
        for command in pending {
            let _ = commands.try_send(command);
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
                &BackendError::internal("bidi stream command queue overflowed"),
            )
            .encode_to_vec(),
        );
        true
    }
}
