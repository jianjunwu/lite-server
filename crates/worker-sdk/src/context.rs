//! Typed, borrowed contexts passed to backend methods.
//!
//! No task-local or ambient request state: everything a backend needs is in
//! these values. Mutation happens only through explicit `&mut` callback
//! contexts or senders.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::metrics::MetricsHandle;
use crate::wire::RequestMeta;

/// Worker-level configuration parsed from the launch argv.
#[derive(Clone, Debug, Default)]
pub struct WorkerConfig {
    pub model: String,
    pub version: Option<String>,
    pub device: String,
    pub config_path: Option<PathBuf>,
    pub manifest_path: Option<PathBuf>,
    pub continuous_batching: bool,
    pub server_http_base: Option<String>,
    pub log_level: String,
}

/// Cancellation shared between the runtime and the backend.
#[derive(Clone, Debug, Default)]
pub struct Cancellation(Arc<CancelState>);

#[derive(Debug, Default)]
struct CancelState {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Cancellation {
    pub fn cancel(&self) {
        self.0.flag.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
        // `notify_waiters` does not store a permit; the one-slot permit covers
        // the race where a waiter checks the flag just before the flip.
        self.0.notify.notify_one();
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.flag.load(Ordering::SeqCst)
    }

    /// Resolve once the token flips; returns immediately when already
    /// cancelled. Model-controlled streams select on this so a cancel reclaims
    /// an idle session without waiting for the next pushed chunk.
    ///
    /// # Cancel Safety
    ///
    /// Dropping the returned future is safe: no permit is consumed unless the
    /// token already flipped, and a later call observes the same state.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.0.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
            if self.is_cancelled() {
                return;
            }
        }
    }
}

/// Context for `Backend::setup`.
pub struct SetupContext<'a> {
    pub config: &'a WorkerConfig,
    pub metrics: &'a MetricsHandle,
    pub cancellation: &'a Cancellation,
}

/// Context for `Backend::teardown`.
pub struct TeardownContext<'a> {
    pub config: &'a WorkerConfig,
    pub metrics: &'a MetricsHandle,
}

/// Per-request context.
#[derive(Clone, Debug, Default)]
pub struct RequestContext {
    pub meta: RequestMeta,
    pub path: String,
    pub query: BTreeMap<String, String>,
    pub metrics: MetricsHandle,
    pub cancellation: Cancellation,
    /// Response headers accumulated by callbacks; merged into the response.
    pub response_headers: BTreeMap<String, String>,
}

impl RequestContext {
    pub fn new(meta: RequestMeta) -> Self {
        Self {
            meta,
            ..Self::default()
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }
}

/// Context for batching methods; per-item contexts keep request order.
pub struct BatchContext<'a> {
    pub requests: &'a [RequestContext],
    pub metrics: &'a MetricsHandle,
    pub cancellation: &'a Cancellation,
}

/// Context for `Backend::on_file_changed`.
pub struct ChangeContext<'a> {
    pub changed: &'a [PathBuf],
    pub metrics: &'a MetricsHandle,
    pub cancellation: &'a Cancellation,
}

/// Result of a file-change hook.
///
/// `RestartRequired` is the 0.9.0 behavior for source changes; weight/config
/// hot-swap may return `Reloaded`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeOutcome {
    RestartRequired,
    Reloaded,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_is_shared_across_clones() {
        let cancellation = Cancellation::default();
        let clone = cancellation.clone();
        assert!(!clone.is_cancelled());
        cancellation.cancel();
        assert!(clone.is_cancelled());
    }
}
