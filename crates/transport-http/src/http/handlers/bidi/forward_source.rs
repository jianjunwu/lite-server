//! Frame sources for the h2 bidi forward loop.
//!
//! Lives outside `bidi.rs` so the already-oversized handler module does not
//! grow further.

use crate::application::stream_port::{StreamRecvElapsed, WorkerStreamSession};
use crate::proto::liteserver as pb;
use crate::streaming;
use tokio::sync::mpsc;

/// One frame source for the bidi forward loop.
///
/// The direct worker path is the application's `WorkerStreamSession`; the
/// ensemble path keeps the DAG executor's receiver. Both yield the same
/// worker frames, so the rendering loop is unchanged.
pub(super) enum BidiSource {
    Direct(Box<dyn WorkerStreamSession>),
    Ensemble(mpsc::Receiver<pb::StreamResponse>),
}

impl BidiSource {
    pub(super) async fn recv(
        &mut self,
        deadline: Option<std::time::Instant>,
        idle: Option<std::time::Duration>,
        first_chunk_deadline: Option<std::time::Instant>,
    ) -> Result<Option<pb::StreamResponse>, StreamRecvElapsed> {
        match self {
            Self::Direct(session) => session.recv(deadline, idle, first_chunk_deadline).await,
            Self::Ensemble(rx) => streaming::recv_chunk(rx, deadline, idle, first_chunk_deadline)
                .await
                .map_err(|elapsed| match elapsed {
                    streaming::RecvElapsed::Deadline => StreamRecvElapsed::Deadline,
                    streaming::RecvElapsed::Idle => StreamRecvElapsed::Idle,
                    streaming::RecvElapsed::FirstChunk => StreamRecvElapsed::FirstChunk,
                }),
        }
    }
}
