//! Typed, borrowed contexts passed to backend methods.
//!
//! No task-local or ambient request state: everything a backend needs is in
//! these values. This is the seam the spike is validating, so the shapes stay
//! close to the proposal even where the field set is reduced.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::metrics::MetricsHandle;
use crate::wire::RequestMeta;

/// Worker-level configuration.
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub model: String,
    pub version: Option<String>,
    pub device: String,
    pub continuous_batching: bool,
    pub server_http_base: Option<String>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            model: "echo".to_string(),
            version: None,
            device: "cpu".to_string(),
            continuous_batching: false,
            server_http_base: None,
        }
    }
}

/// Cancellation shared between the runtime and the backend.
#[derive(Clone, Debug, Default)]
pub struct Cancellation(Arc<AtomicBool>);

impl Cancellation {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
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
}

/// Context for `Backend::on_file_changed`.
pub struct ChangeContext<'a> {
    pub changed: &'a [PathBuf],
    pub metrics: &'a MetricsHandle,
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
