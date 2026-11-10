//! Compatibility re-export for the composition state.
//!
//! `AppState` moved to the composition root (`app::state`, H2). Internal code
//! keeps importing through this module during the transition; new code should
//! use `crate::app::AppState`. The trait impl stays here because its trait is
//! an HTTP handler concern and must not pull `http` into the root.

pub use crate::app::state::AppState;

impl crate::http::handlers::HasBodyLimit for std::sync::Arc<AppState> {
    fn max_body_bytes(&self) -> usize {
        self.config
            .server
            .max_request_body_bytes
            .unwrap_or(64 * 1024 * 1024)
    }
}
