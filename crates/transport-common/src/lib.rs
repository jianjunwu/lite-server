//! Shared composition state for the HTTP and gRPC transport adapters.
//!
//! Owns the [`AppState`] both adapters receive plus the transport-wide
//! admission, rate-limit, and shutdown tracking it composes. This crate
//! depends on `engine`, never the reverse: transports split out of the core
//! on top of this shared base.

pub mod admission;
pub mod log_control;
pub mod rate_limit;
pub mod shutdown;
pub mod state;
pub mod tls;
/// Shared UDS startup hygiene (ownership check + stale-socket cleanup).
#[cfg(unix)]
pub mod uds;

pub use state::{codec_registry, AppState};
