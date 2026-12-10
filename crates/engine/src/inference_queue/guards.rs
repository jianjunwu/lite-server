use super::*;

/// If queue-timeout REJECT is armed and `item` has waited past the deadline,
/// reject it and return `None`; otherwise return `Some(item)`.
/// The reject path releases the item's [`QueueDepthGuard`] with it (the
/// item never reaches the dispatch point, the only other release).
pub(super) fn check_queue_timeout(
    item: QueueItem,
    queue_timeout: Duration,
    action: crate::config::QueueTimeoutAction,
) -> Option<QueueItem> {
    if queue_timeout > Duration::ZERO
        && action == crate::config::QueueTimeoutAction::Reject
        && item.enqueued_at.elapsed() > queue_timeout
    {
        reject_queue_timeout(item);
        None
    } else {
        Some(item)
    }
}

/// Drain queue-timeout-expired items out of a batch, answering each with the
/// queue-timeout 503 reject. Survivors keep their relative order, and the
/// batch Vec is left untouched (no reallocation) when nothing expired, so
/// the common case costs one scan. Used at the dispatch-side waits the
/// collector's dequeue check cannot see — the batch-buffering flush and the
/// replacement-worker wait. Callers pass `Duration::ZERO` once a worker
/// execution has been attempted: from then on request_timeout and the retry
/// policy bound the wait, not the queue deadline.
pub(super) fn reject_expired_batch_items(
    batch: &mut Vec<QueueItem>,
    queue_timeout: Duration,
    action: crate::config::QueueTimeoutAction,
) {
    if queue_timeout == Duration::ZERO
        || action != crate::config::QueueTimeoutAction::Reject
        || batch.is_empty()
        || batch
            .iter()
            .all(|item| item.enqueued_at.elapsed() <= queue_timeout)
    {
        return;
    }
    let mut kept = Vec::with_capacity(batch.len());
    for item in std::mem::take(batch) {
        if let Some(item) = check_queue_timeout(item, queue_timeout, action) {
            kept.push(item);
        }
    }
    *batch = kept;
}

/// Drop an item whose waiter is already gone —
/// the gateway's per-request deadline fired first and dropped `response_rx`
/// (or the client disconnected). Dispatching it would burn worker compute
/// and a batch slot for a result nobody can receive: the same
/// "no compute for dead clients" contract the CbRemove sweep enforces on
/// the ZMQ side. `queue_timeout=Reject` measures enqueue AGE, so any client
/// deadline shorter than it is only caught here. Dropping the item releases
/// its [`QueueDepthGuard`], same as check_queue_timeout.
pub(super) fn drop_if_waiter_gone(item: QueueItem) -> Option<QueueItem> {
    if item.is_abandoned() {
        debug!(uid = %item.uid, "dropping queued item: waiter already gone");
        None
    } else {
        Some(item)
    }
}
