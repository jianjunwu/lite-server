//! Shared server state and the orchestration entry point.
//!
//! [`ShutdownState`] tracks in-flight requests across the HTTP and gRPC
//! adapters; [`LiteServer`] owns startup, hot reload, and graceful shutdown.

use crate::metrics::prometheus;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

mod reconcile;
mod runtime;
mod scanner;
mod tmp_cleanup;
mod watcher;

pub(crate) use crate::application::model_repository::{parse_lenient_semver, pick_latest_version};
pub use runtime::LiteServer;

/// Tracks in-flight requests during graceful shutdown.
#[derive(Clone)]
pub struct ShutdownState {
    pub pending_count: Arc<AtomicUsize>,
    pub start_time: Arc<std::sync::Mutex<Option<Instant>>>,
}

impl ShutdownState {
    pub fn new() -> Self {
        Self {
            pending_count: Arc::new(AtomicUsize::new(0)),
            start_time: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    pub fn mark_start(&self) {
        // 有意的 Mutex poison recovery:即使持锁线程 panic,也要继续记录关停时间,
        // 不属于规范禁止的 unwrap 路径(不会 panic)
        *self.start_time.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
    }

    pub fn elapsed(&self) -> Option<Duration> {
        // 同上:poison recovery,非 panic 路径
        self.start_time
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|t| t.elapsed())
    }

    pub fn inc_pending(&self) {
        self.pending_count.fetch_add(1, Ordering::Relaxed);
        prometheus::SHUTDOWN_PENDING_REQUESTS.inc();
    }

    pub fn dec_pending(&self) {
        self.pending_count.fetch_sub(1, Ordering::Relaxed);
        prometheus::SHUTDOWN_PENDING_REQUESTS.dec();
    }

    /// RN-8 (resource-leak-plan): RAII pending guard. A handler panic unwinds
    /// through the middleware (axum/hyper do not catch_unwind), so a manual
    /// inc/dec pair would leak the count and graceful shutdown would stall on
    /// the backstop timeout. The guard decrements on drop, panic or not.
    pub fn pending_guard(self: &Arc<Self>) -> PendingGuard {
        self.inc_pending();
        PendingGuard {
            state: Arc::clone(self),
        }
    }

    pub fn pending(&self) -> usize {
        self.pending_count.load(Ordering::Relaxed)
    }
}

/// RN-8: see `ShutdownState::pending_guard`.
pub struct PendingGuard {
    state: Arc<ShutdownState>,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.state.dec_pending();
    }
}

impl Default for ShutdownState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pick_latest_version_semver_v_prefix() {
        // The lexicographic bug: "v10" < "v2" as strings.
        let versions = vec!["v2".to_string(), "v10".to_string(), "v1".to_string()];
        assert_eq!(pick_latest_version(&versions), Some("v10".to_string()));
    }

    #[test]
    fn test_pick_latest_version_semver_dotted() {
        let versions = vec!["1.2.0".to_string(), "1.10.0".to_string(), "1.2".to_string()];
        assert_eq!(pick_latest_version(&versions), Some("1.10.0".to_string()));
    }

    #[test]
    fn test_pick_latest_version_fallback_lexicographic_when_mixed() {
        // Any unparseable candidate falls the whole set back to lexicographic.
        let versions = vec!["v2".to_string(), "nightly".to_string()];
        assert_eq!(pick_latest_version(&versions), Some("v2".to_string()));
    }

    #[test]
    fn test_pick_latest_version_empty() {
        assert_eq!(pick_latest_version(&[]), None);
    }

    /// RN-8 (resource-leak-plan): the pending guard must decrement on drop —
    /// including the unwind path (a handler panic must not leak the in-flight
    /// count; graceful shutdown waits on it).
    #[test]
    fn test_rn8_pending_guard_decrements_on_drop_and_unwind() {
        let state = Arc::new(ShutdownState::new());
        {
            let _g = state.pending_guard();
            assert_eq!(state.pending(), 1);
        }
        assert_eq!(state.pending(), 0, "guard drop must decrement");

        let state2 = Arc::clone(&state);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _g = state2.pending_guard();
            panic!("simulated handler panic");
        }));
        assert!(result.is_err());
        assert_eq!(state.pending(), 0, "unwind must still decrement");
    }
}
