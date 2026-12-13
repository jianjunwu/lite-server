//! Receive-side bounds for the UploadModel stream.
//!
//! The stream has no per-message receive timeout on the transport; a client
//! that opens it and stops sending would otherwise pin the staging guard and
//! its staged file until the connection dies. These helpers live outside
//! `admin.rs` so the already-oversized module does not grow.

use super::to_status;
use crate::app::state::AppState;
use crate::error::AppError;
use crate::proto::liteserver as pb;
use std::time::Duration;
use tonic::Status;

/// Per-receive bound for UploadModel streams. `server.request_body_timeout_secs`
/// is the body idle budget and fits "no next chunk"; when it is disabled
/// (0) fall back to the per-request inference budget (`server.timeout`) so a
/// silent upload cannot pin the staging guard and an open staged file
/// indefinitely. Both disabled (0) leaves the receive unbounded.
pub(super) fn receive_timeout(app_state: &AppState) -> Option<Duration> {
    let server = &app_state.config.server;
    let secs = if server.request_body_timeout_secs > 0.0 {
        server.request_body_timeout_secs
    } else {
        server.timeout
    };
    if secs > 0.0 {
        Some(Duration::from_secs_f32(secs))
    } else {
        None
    }
}

/// Receive one UploadModel stream message, bounded by `budget` when set.
/// Expiry maps to `DEADLINE_EXCEEDED` so the caller's staging guard runs its
/// cleanup; transport failures keep the existing `Transport` mapping.
pub(super) async fn recv_message(
    stream: &mut tonic::Streaming<pb::UploadModelRequest>,
    budget: Option<Duration>,
) -> Result<Option<pb::UploadModelRequest>, Status> {
    let recv = stream.message();
    let received = match budget {
        Some(budget) => tokio::time::timeout(budget, recv).await.map_err(|_| {
            Status::deadline_exceeded(
                "UploadModel receive timed out: no message within the configured body timeout",
            )
        })?,
        None => recv.await,
    };
    received.map_err(|e| to_status(AppError::Transport(format!("read upload stream: {e}"))))
}
