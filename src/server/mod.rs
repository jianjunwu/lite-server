//! Shared server state and the orchestration entry point.
//!
//! [`ShutdownState`] tracks in-flight requests across the HTTP and gRPC
//! adapters; [`LiteServer`] owns startup, hot reload, and graceful shutdown.

#[cfg(test)]
use std::sync::Arc;

mod bound_file;
mod listeners;
mod reconcile;
mod runtime;
mod scanner;
mod tmp_cleanup;
mod watcher;

pub(crate) use crate::application::model_repository::pick_latest_version;
pub use runtime::LiteServer;

pub use transport_common::shutdown::{PendingGuard, ShutdownState};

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

    /// The pending guard must decrement on drop —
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
