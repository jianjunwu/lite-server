//! Request envelope hints.
//!
//! All fields are unauthenticated hints, not an isolation boundary — a client
//! can influence its own routing/landing but cannot cross model or tenant
//! boundaries (those stay enforced by access control and worker model scope).
//! Parsing lives at the transport adapter; this type is shared with the
//! resolved request.

/// Additive scheduling hints an upstream gateway may attach.
///
/// - `priority` feeds the multi-level priority queue;
/// - `affinity_key` is a rendezvous key when no `sequence_id` is present;
/// - `direct_worker_id` pins dispatch to one worker.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RequestHints {
    /// Scheduling priority. Internally a LARGER value dispatches first
    /// (ties FIFO); client-supplied values are clamped to <= 0 at the queue,
    /// so an unauthenticated client can only deprioritize itself behind the
    /// default (0) traffic, never preempt it.
    pub priority: Option<i32>,
    /// Generic content-affinity key. `sequence_id` is its special case; when
    /// both are present the explicit `sequence_id` wins.
    pub affinity_key: Option<String>,
    /// Direct mode: the caller names a specific worker id. Validated at
    /// submit; unknown or ejected workers are rejected.
    pub direct_worker_id: Option<ids::WorkerId>,
}

impl RequestHints {
    /// `true` when no hint was supplied (the common case).
    pub fn is_empty(&self) -> bool {
        self.priority.is_none() && self.affinity_key.is_none() && self.direct_worker_id.is_none()
    }
}
