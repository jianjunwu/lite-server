//! Composition root.
//!
//! `AppState` now lives in `transport-common` so the future `transport-http`
//! and `transport-grpc` crates share one state base; this module keeps the
//! historical `crate::app::state` / `crate::app::AppState` paths working.

pub use transport_common::state;

pub use transport_common::AppState;
