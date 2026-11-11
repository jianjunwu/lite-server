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
