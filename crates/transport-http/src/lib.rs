//! HTTP transport adapter.
//!
//! Owns the axum server stack and its TLS termination. Engine modules are
//! re-exported here so adapter code keeps its `crate::...` paths while the
//! crate graph stays acyclic.

pub use engine::{metrics, net};

pub mod admission;
pub mod tls;
