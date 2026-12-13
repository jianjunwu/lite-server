//! Chain cancellation teardown: the per-hop consumers are owned by the
//! chain root, so aborting the root must drop them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::error::AppError;

use super::spawn_chain_consumers;

/// Cancelling an ensemble stream aborts only the chain root, so the
/// per-hop consumers must be owned by that root. A consumer parked on an
/// upstream channel (or a worker open) must be dropped when the root is
/// aborted, not stay detached until its next send fails.
#[tokio::test]
async fn aborting_chain_root_aborts_blocked_consumers() {
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let mut consumers: tokio::task::JoinSet<Result<(), AppError>> =
        tokio::task::JoinSet::new();
    let flag = dropped.clone();
    consumers.spawn(async move {
        let _guard = DropFlag(flag);
        // Park forever: only an abort/drop can end this consumer.
        std::future::pending::<()>().await;
        Ok(())
    });
    // Let the consumer start and reach the parked await.
    tokio::task::yield_now().await;

    let root = spawn_chain_consumers(consumers, Vec::new());
    root.abort();

    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect(
        "aborting the chain root must abort the consumers it owns; a leaked \
         consumer stays parked on the upstream channel forever",
    );
}
