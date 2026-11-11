use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// Compute jittered max_requests to prevent thundering herd on worker recycle.
/// When jitter > 0, the actual threshold is `max_requests ± random(0, jitter)`.
/// When max_requests is 0 (disabled) or jitter is 0, returns the original value.
pub fn compute_jittered_max_requests(max_requests: usize, jitter: usize) -> usize {
    if max_requests == 0 || jitter == 0 {
        return max_requests;
    }
    use rand::Rng;
    let offset = rand::thread_rng().gen_range(-(jitter as i64)..=(jitter as i64));
    (max_requests as i64 + offset).max(1) as usize
}

/// Per-slot rolling-recycle budget (max_requests): requests served by this
/// worker since its last recycle, plus the jittered crossing threshold
/// (`compute_jittered_max_requests` per slot at registration, so workers
/// recycle at staggered times instead of in one herd).
pub(super) struct WorkerBudget {
    pub(super) count: AtomicUsize,
    pub(super) threshold: usize, // 0 = disabled
    /// One-shot guard for the "waiting for a recycle ticket" log: set on the
    /// first ticket-exhausted claim refusal of a crossed episode, re-armed
    /// when the claim finally lands (the budget resets).
    pub(super) waiting_logged: AtomicBool,
}

/// G4: per-version stream concurrency cap. Streaming bypasses the queue, so
/// without this a flood of concurrent streams (each = a ZMQ route + mpsc +
/// worker-side generator/thread) has no memory bound — the ensemble DAG
/// semaphore (max_concurrent_streaming_dags) never covered plain streams.
/// limit 0 = unlimited (default, backward compatible).
pub(super) struct StreamConcurrency {
    limit: usize,
    in_use: AtomicUsize,
}

impl StreamConcurrency {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            in_use: AtomicUsize::new(0),
        }
    }

    /// Take one slot. The fetch_add is the single atomic decision point: at
    /// most `limit` callers ever observe prev < limit, so concurrent
    /// acquires cannot overshoot; losers roll back and get None.
    pub(super) fn try_acquire(self: &Arc<Self>) -> Option<StreamPermit> {
        if self.limit > 0 {
            let prev = self.in_use.fetch_add(1, Ordering::Relaxed);
            if prev >= self.limit {
                self.in_use.fetch_sub(1, Ordering::Relaxed);
                return None;
            }
        }
        Some(StreamPermit {
            owner: self.clone(),
        })
    }
}

/// RAII stream-concurrency slot: dropping returns it. Held by
/// [`crate::streaming::StreamInflightGuard`] so every stream-exit shape
/// releases the slot with no call-site bookkeeping.
pub struct StreamPermit {
    owner: Arc<StreamConcurrency>,
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        self.owner.in_use.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Build the per-slot budget table: one independently jittered threshold per
/// worker slot.
pub(super) fn build_worker_budgets(
    num_workers: usize,
    max_requests: usize,
    max_requests_jitter: usize,
) -> Vec<WorkerBudget> {
    (0..num_workers)
        .map(|_| WorkerBudget {
            count: AtomicUsize::new(0),
            threshold: compute_jittered_max_requests(max_requests, max_requests_jitter),
            waiting_logged: AtomicBool::new(false),
        })
        .collect()
}
