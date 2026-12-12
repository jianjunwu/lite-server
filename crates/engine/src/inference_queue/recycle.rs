use super::{BatchDispatch, QueueItem, RespawnSignal};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

/// Record the final worker selection and attempt index on the item's request
/// span. The transport creates the span with these fields `Empty`; the queue
/// is the only place that knows them.
pub(super) fn record_dispatch_fields(item: &QueueItem, worker_idx: usize, attempt: u32) {
    if let Some(span) = &item.request_span {
        span.record("worker_id", worker_idx as i64);
        span.record("attempt", attempt);
    }
}

/// Rolling recycle of one worker slot (max_requests budget crossed): the slot
/// is already claimed for recycle by the caller; wait for its in-flight
/// batches to finish (bounded — late batches are still served before the stop
/// message, which is FIFO-ordered behind them on the reused PAIR socket),
/// then ask the worker manager for a graceful respawn.
pub(super) async fn recycle_worker(
    dispatch: Arc<BatchDispatch>,
    slot_inflight: Arc<AtomicUsize>,
    worker_idx: usize,
) {
    let wait = async {
        // SeqCst load pairs with the dispatcher's count-then-recheck pair:
        // either this drain observes the new batch, or the dispatcher sees
        // the recycle claim and waits for the replacement.
        while slot_inflight.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(dispatch.recycle_drain_timeout, wait)
        .await
        .is_err()
    {
        warn!(
            model = %dispatch.model_name, version = %dispatch.version, worker_idx,
            "Recycle drain timed out; stopping worker with batches in flight"
        );
    }
    // Streams bypass the queue, so the batch inflight counter above never
    // sees them — wait for the slot's streams separately (the slot state already keeps
    // NEW streams off the recycling slot, so this only drains the ones open
    // at claim time).
    let wait_streams = async {
        while dispatch.outlier.stream_inflight(worker_idx) > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(dispatch.recycle_stream_drain_timeout, wait_streams)
        .await
        .is_err()
    {
        // Negotiated close — before evicting, give the slot's streams a
        // grace window to wrap up and end themselves (client sees a normal
        // Done; the routes stay open so wrap-up output still forwards).
        if dispatch.outlier.stream_inflight(worker_idx) > 0
            && dispatch.recycle_stream_grace > Duration::ZERO
        {
            dispatch.zmq_clients[worker_idx]
                .graceful_cancel_all("recycle", dispatch.recycle_stream_grace.as_millis() as u32);
            let grace_wait = async {
                while dispatch.outlier.stream_inflight(worker_idx) > 0 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            let _ = tokio::time::timeout(dispatch.recycle_stream_grace, grace_wait).await;
        }
        let evicted = dispatch.outlier.stream_inflight(worker_idx);
        if evicted > 0 {
            warn!(
                model = %dispatch.model_name, version = %dispatch.version, worker_idx, evicted,
                "Recycle stream drain timed out; evicting in-flight streams"
            );
            crate::metrics::prometheus::record_recycle_streams_evicted(
                &dispatch.model_name,
                &dispatch.version,
                evicted as u64,
            );
            // Client-visible eviction: every in-flight stream on the slot gets a
            // bounded terminal Error frame (worker-side generators die with the
            // graceful stop that follows). Idempotent when the worker already
            // died (routes are gone).
            dispatch.zmq_clients[worker_idx]
                .fail_all("worker recycling: evicting in-flight streams");
        }
    }
    let Some(tx) = &dispatch.respawn_tx else {
        return; // unreachable: the trigger checked the channel exists
    };
    let signal = RespawnSignal {
        model_name: dispatch.model_name.clone(),
        version: dispatch.version.clone(),
        worker_id: worker_idx as u32,
        reason: "rolling_recycle",
        graceful: true,
        delayed: false,
    };
    if tx.send(signal).await.is_err() {
        // The listener is gone (shutdown or manager drop): no replacement
        // will ever start. Drop the claim so waiters stop deferring and fail
        // fast instead of polling until the replacement window expires.
        warn!(
            model = %dispatch.model_name, version = %dispatch.version, worker_idx,
            "Recycle respawn signal dropped; releasing the claim"
        );
        dispatch.outlier.release_recycle(worker_idx);
    } else {
        crate::metrics::prometheus::record_worker_recycle(
            &dispatch.model_name,
            &dispatch.version,
            "rolling_recycle",
        );
    }
}
