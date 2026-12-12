//! In-flight unary/batch cancellation registry.
//!
//! Streams already have their own cancel path (`StreamCancel` + the `streams`
//! table). Unary and batch requests are addressed by `Request.uid`, so the
//! runtime keeps a uid → [`Cancellation`] table: a `Cancel` frame flips the
//! token, the in-flight pipeline races against it, and the entry survives
//! until the request itself returns. Keeping the entry after the flip means a
//! cancel that lands just before the request exits is never lost to a race
//! with deregistration.
//!
//! Each frame runs in its own task, so a `Cancel` can execute before the
//! request task reaches `register_inflight`. A cancel for an unregistered uid
//! therefore leaves a bounded tombstone: the registration that follows
//! observes it and starts already cancelled instead of losing the cancel.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use worker_backend::backend::Backend;
use worker_sdk::context::Cancellation;

use super::RuntimeState;

/// How long a cancel for an unregistered uid is remembered, and how many such
/// uids are retained.
///
/// The window only needs to cover the task-scheduling gap between the socket
/// thread dispatching a request and that request's task registering, so it is
/// small. Bounding both age and count keeps cancels for requests that have
/// already finished from growing the map without limit.
const TOMBSTONE_TTL: Duration = Duration::from_secs(60);
const TOMBSTONE_CAPACITY: usize = 1024;

/// Bounded memory of `Cancel` frames that arrived before their request
/// registered.
#[derive(Default)]
pub(crate) struct CancelTombstones {
    entries: HashMap<String, Instant>,
}

impl CancelTombstones {
    fn record(&mut self, uid: &str, now: Instant) {
        self.prune(now);
        if self.entries.len() >= TOMBSTONE_CAPACITY {
            // Evict the oldest record so a burst of unknown uids cannot grow
            // the map past the cap. The scan is bounded by the cap.
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, recorded)| **recorded)
                .map(|(uid, _)| uid.clone())
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(uid.to_string(), now);
    }

    fn take(&mut self, uid: &str, now: Instant) -> bool {
        self.prune(now);
        self.entries.remove(uid).is_some()
    }

    fn prune(&mut self, now: Instant) {
        self.entries
            .retain(|_, recorded| now.saturating_duration_since(*recorded) < TOMBSTONE_TTL);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

impl<B: Backend> RuntimeState<B> {
    /// Register a cancellation token for `uid` and return a clone.
    ///
    /// A cancel that beat this registration left a tombstone; the returned
    /// token is already cancelled in that case so the pipeline exits at its
    /// first stage boundary. Callers must hold an [`InflightRegistration`] for
    /// the request's whole lifetime so the entry is reclaimed on every exit
    /// shape.
    pub(crate) fn register_inflight(&self, uid: &str) -> Cancellation {
        let cancellation = Cancellation::default();
        // Hold both locks together: a cancel that checks `inflight` before the
        // insert must still be recorded as a tombstone before this
        // registration can commit. Taking them in the same `inflight` →
        // tombstone order as `cancel_inflight` keeps the two serialized.
        let mut inflight = self
            .inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut tombstones = self
            .cancel_tombstones
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if tombstones.take(uid, Instant::now()) {
            cancellation.cancel();
        }
        inflight.insert(uid.to_string(), cancellation.clone());
        cancellation
    }

    /// Flip the token for `uid`. Returns whether the uid was in flight.
    ///
    /// An entry that is already in flight is deliberately left in place: the
    /// owning request removes it on drop, so a cancel arriving while the
    /// request is winding down still marks the token instead of vanishing. A
    /// uid that is not registered yet gets a tombstone for the request task to
    /// pick up at registration; cancels for requests that already finished
    /// only leave a bounded tombstone and affect nothing.
    pub(crate) fn cancel_inflight(&self, uid: &str) -> bool {
        let inflight = self
            .inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut tombstones = self
            .cancel_tombstones
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match inflight.get(uid) {
            Some(cancellation) => {
                cancellation.cancel();
                true
            }
            None => {
                tombstones.record(uid, Instant::now());
                false
            }
        }
    }

    fn unregister_inflight(&self, uid: &str) {
        self.inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(uid);
    }
}

/// Removes an in-flight registration on drop, covering success, error, panic
/// containment, and cancellation exits alike.
pub(crate) struct InflightRegistration<'a, B: Backend> {
    state: &'a RuntimeState<B>,
    uid: String,
}

impl<'a, B: Backend> InflightRegistration<'a, B> {
    pub(crate) fn new(state: &'a RuntimeState<B>, uid: &str) -> Self {
        Self {
            state,
            uid: uid.to_string(),
        }
    }
}

impl<B: Backend> Drop for InflightRegistration<'_, B> {
    fn drop(&mut self) {
        self.state.unregister_inflight(&self.uid);
    }
}

#[cfg(test)]
mod tests {
    include!("cancel_tests.rs");
}
