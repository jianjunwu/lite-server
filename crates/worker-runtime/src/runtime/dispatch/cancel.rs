//! In-flight unary/batch cancellation registry.
//!
//! Streams already have their own cancel path (`StreamCancel` + the `streams`
//! table). Unary and batch requests are addressed by `Request.uid`, so the
//! runtime keeps a uid → [`Cancellation`] table: a `Cancel` frame flips the
//! token, the in-flight pipeline races against it, and the entry survives
//! until the request itself returns. Keeping the entry after the flip means a
//! cancel that lands just before the request exits is never lost to a race
//! with deregistration.

use worker_backend::backend::Backend;
use worker_sdk::context::Cancellation;

use super::RuntimeState;

impl<B: Backend> RuntimeState<B> {
    /// Register a fresh cancellation token for `uid` and return a clone.
    ///
    /// Callers must hold an [`InflightRegistration`] for the request's whole
    /// lifetime so the entry is reclaimed on every exit shape.
    pub(crate) fn register_inflight(&self, uid: &str) -> Cancellation {
        let cancellation = Cancellation::default();
        self.inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(uid.to_string(), cancellation.clone());
        cancellation
    }

    /// Flip the token for `uid`. Returns whether the uid was in flight.
    ///
    /// The entry is deliberately left in place: the owning request removes it
    /// on drop, so a cancel arriving while the request is winding down still
    /// marks the token instead of vanishing.
    pub(crate) fn cancel_inflight(&self, uid: &str) -> bool {
        let inflight = self
            .inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match inflight.get(uid) {
            Some(cancellation) => {
                cancellation.cancel();
                true
            }
            None => false,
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
