//! Ownership and draining of the pipeline chain's per-hop consumer tasks.

use liteserver_proto::liteserver as pb;
use tokio::sync::mpsc;

use crate::error::AppError;

/// Spawn the chain root that owns and drains the per-hop consumer tasks.
/// Keeping the `JoinSet` inside the root makes aborting the root (adapter
/// disconnect / upstream cancel) drop the set, which aborts any consumer
/// still blocked on an upstream channel or a worker open. On normal
/// completion the same set drains to the join-error mapping.
pub(super) fn spawn_chain_consumers(
    mut consumers: tokio::task::JoinSet<Result<(), AppError>>,
    hop_txs: Vec<mpsc::Sender<pb::StreamResponse>>,
) -> tokio::task::JoinHandle<Result<(), AppError>> {
    tokio::spawn(async move {
        // Drop the original inter-hop senders before joining — each
        // consumer owns its clone; holding the originals until join keeps the
        // channels open after the mids exit and hangs the tail's recv.
        drop(hop_txs);
        while let Some(res) = consumers.join_next().await {
            res.map_err(|e| AppError::Internal(format!("chain task join error: {e}")))??;
        }
        Ok(())
    })
}
