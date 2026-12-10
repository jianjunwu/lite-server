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

/// Per-version stream concurrency cap. Streaming bypasses the queue, so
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
    /// acquires cannot overshoot; losers roll back and get None. With
    /// limit 0 nothing is counted (unlimited), and the permit records that
    /// so Drop stays symmetric with acquire.
    pub(super) fn try_acquire(self: &Arc<Self>) -> Option<StreamPermit> {
        let counted = if self.limit > 0 {
            let prev = self.in_use.fetch_add(1, Ordering::Relaxed);
            if prev >= self.limit {
                self.in_use.fetch_sub(1, Ordering::Relaxed);
                return None;
            }
            true
        } else {
            false
        };
        Some(StreamPermit {
            owner: self.clone(),
            counted,
        })
    }
}

/// RAII stream-concurrency slot: dropping returns it. Held by
/// [`crate::streaming::StreamInflightGuard`] so every stream-exit shape
/// releases the slot with no call-site bookkeeping.
pub struct StreamPermit {
    owner: Arc<StreamConcurrency>,
    /// Whether acquire incremented `in_use` (false for the unlimited limit):
    /// drop decrements only what acquire counted, or a limit-0 permit would
    /// underflow the counter.
    counted: bool,
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        if self.counted {
            self.owner.in_use.fetch_sub(1, Ordering::Relaxed);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlimited_acquire_and_drop_keep_in_use_at_zero() {
        let concurrency = Arc::new(StreamConcurrency::new(0));
        {
            let _permit = concurrency
                .try_acquire()
                .expect("an unlimited limit must always grant a permit");
            assert_eq!(
                concurrency.in_use.load(Ordering::Relaxed),
                0,
                "limit 0 never counts: the slot is not a real slot"
            );
        }
        assert_eq!(
            concurrency.in_use.load(Ordering::Relaxed),
            0,
            "dropping a limit-0 permit must not decrement (acquire/drop symmetry)"
        );
    }

    #[test]
    fn limited_acquire_drop_returns_the_slot() {
        let concurrency = Arc::new(StreamConcurrency::new(1));
        let permit = concurrency
            .try_acquire()
            .expect("first acquire within the limit");
        assert_eq!(concurrency.in_use.load(Ordering::Relaxed), 1);
        assert!(
            concurrency.try_acquire().is_none(),
            "the limit is enforced: no second slot"
        );
        drop(permit);
        assert_eq!(
            concurrency.in_use.load(Ordering::Relaxed),
            0,
            "drop returns the only slot"
        );
        assert!(
            concurrency.try_acquire().is_some(),
            "the released slot is acquirable again"
        );
    }
}
