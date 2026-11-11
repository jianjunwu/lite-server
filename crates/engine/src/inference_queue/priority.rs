use super::{QueueError, QueueItem};
use liteserver_proto::liteserver as pb;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tracing::{debug, warn};

// ===== P-FLOW B1 (§4.0.9): priority-aware bounded channel =====
//
// A multi-producer, single-consumer channel that dispatches the HIGHEST-priority
// pending item first (ties broken FIFO by insertion sequence). It is a faithful
// drop-in for the previous `mpsc::channel<QueueItem>`: same `try_send`/`recv`/
// `len`/close surface, so the batch collector is unchanged except for the
// `rx.recv()`/`rx.len()` call sites. With all items at the default priority 0
// (no `x-lite-priority` header) the heap degenerates to plain FIFO, so existing
// behaviour is preserved.

/// A queue item tagged with its scheduling priority and insertion sequence.
struct OrdItem {
    /// Higher value = dispatched first (Triton `priority_levels` semantics;
    /// parsed from the `x-lite-priority` request header, default 0).
    priority: i32,
    /// Monotonic insertion counter — FIFO tiebreak within a priority.
    seq: u64,
    item: QueueItem,
}

impl Ord for OrdItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Higher priority first; equal priority → lower seq (older) first.
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}
impl PartialOrd for OrdItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for OrdItem {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.seq == other.seq
    }
}
impl Eq for OrdItem {}

struct PriorityInner {
    heap: Mutex<BinaryHeap<OrdItem>>,
    cap: usize,
    seq: AtomicU64,
    /// Live sender count; reaching 0 signals close (recv returns `None` once
    /// drained), mirroring `mpsc` so the batch collector self-exits on drain.
    senders: AtomicUsize,
    notify: Notify,
}

/// Producer handle (cloned per `try_submit`, like `mpsc::Sender`).
pub(super) struct PrioritySender {
    inner: Arc<PriorityInner>,
}

/// Consumer handle held by the batch-collector task.
pub(super) struct PriorityReceiver {
    inner: Arc<PriorityInner>,
}

/// Create a bounded priority channel with the given capacity (min 1).
pub(super) fn priority_channel(cap: usize) -> (PrioritySender, PriorityReceiver) {
    let inner = Arc::new(PriorityInner {
        heap: Mutex::new(BinaryHeap::new()),
        cap: cap.max(1),
        seq: AtomicU64::new(0),
        senders: AtomicUsize::new(1),
        notify: Notify::new(),
    });
    (
        PrioritySender {
            inner: inner.clone(),
        },
        PriorityReceiver { inner },
    )
}

impl PrioritySender {
    /// Push `item` at `priority`. Returns `Full` at capacity, mirroring
    /// `mpsc::Sender::try_send`.
    pub(super) fn try_send(&self, item: QueueItem, priority: i32) -> Result<(), QueueError> {
        let mut heap = self.inner.heap.lock().unwrap_or_else(|e| e.into_inner());
        if heap.len() >= self.inner.cap {
            return Err(QueueError::Full);
        }
        let seq = self.inner.seq.fetch_add(1, Ordering::Relaxed);
        heap.push(OrdItem {
            priority,
            seq,
            item,
        });
        drop(heap);
        self.inner.notify.notify_one();
        Ok(())
    }
}

impl Clone for PrioritySender {
    fn clone(&self) -> Self {
        self.inner.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl Drop for PrioritySender {
    fn drop(&mut self) {
        if self.inner.senders.fetch_sub(1, Ordering::Relaxed) == 1 {
            // Last sender gone → wake a parked consumer so it observes close.
            self.inner.notify.notify_one();
        }
    }
}

impl PriorityReceiver {
    /// Pop the highest-priority pending item, or `None` once all senders have
    /// dropped and the queue is drained.
    pub(super) async fn recv(&self) -> Option<QueueItem> {
        loop {
            // Register interest BEFORE checking state so a push or close that
            // happens between the heap check and the await is not lost.
            let notified = self.inner.notify.notified();
            if let Some(ord) = self
                .inner
                .heap
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop()
            {
                return Some(ord.item);
            }
            if self.inner.senders.load(Ordering::Relaxed) == 0 {
                return None;
            }
            notified.await;
        }
    }

    pub(super) fn len(&self) -> usize {
        self.inner
            .heap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

/// Parse the request's scheduling priority from its `x-lite-priority` header
/// (default 0). Consumed here in B1; P8-1 only defined the field.
///
/// The header is client-controlled, so positive values are clamped to 0: a
/// client may only *de*prioritize itself, never preempt default-priority
/// traffic (an unbounded range would be a deterministic starvation
/// primitive). Positive slots stay reserved for server-internal scheduling.
pub(super) fn item_priority(item: &QueueItem) -> i32 {
    item.meta
        .as_ref()
        .and_then(|m| m.headers.get("x-lite-priority"))
        .and_then(|v| v.parse::<i32>().ok())
        .map(|p| p.min(0))
        .unwrap_or(0)
}

/// B3 direct-mode: parse the `x-lite-worker-id` pin off one item's meta headers
/// (malformed values drop to `None` = no pin, hints are best-effort).
pub(super) fn direct_pin(item: &QueueItem) -> Option<usize> {
    item.meta
        .as_ref()
        .and_then(|m| m.headers.get("x-lite-worker-id"))
        .and_then(|v| v.parse::<u32>().ok())
        .map(|v| v as usize)
}

/// Batch-level direct pin: `Some(w)` when every pin-carrying item agrees on
/// worker `w` (items without a pin don't vote). Conflicting pins → `None`
/// (fall back to normal selection — batches are not split for pins).
pub(super) fn batch_direct_pin(batch: &[QueueItem]) -> Option<usize> {
    let mut pins = batch.iter().filter_map(direct_pin);
    let first = pins.next()?;
    if pins.all(|p| p == first) {
        Some(first)
    } else {
        warn!("conflicting x-lite-worker-id pins within one batch — falling back to normal worker selection");
        None
    }
}

/// P-FLOW B1 (§4.0.9): reject a request that waited past `queue_timeout` by
/// replying 503 (numeric `status.message` maps to HTTP 503 / gRPC Unavailable
/// in both handlers) and dropping it. The item's `InflightGuard` decrements the
/// in-flight counter on drop.
pub(super) fn reject_queue_timeout(item: QueueItem) {
    debug!(
        uid = %item.uid,
        waited_secs = item.enqueued_at.elapsed().as_secs_f64(),
        "queue timeout REJECT"
    );
    let _ = item.response_tx.send(pb::Response {
        uid: item.uid.clone(),
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: "503".to_string(),
            }),
            ..Default::default()
        })),
        metrics: None,
    });
}
