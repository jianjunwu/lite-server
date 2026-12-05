//! Shared domain vocabulary for the 0.9.0 extension axes.
//!
//! The wire crate [`worker_protocol`] owns the definitions so the
//! core, the worker SDK, and the handshake cannot drift; this module is the
//! stable `lite_server::domain` re-export surface. It is pure: no transport or
//! `axum`/`tonic`/`zmq` dependency (enforced by `tools/check_architecture.py`).

pub use hints::RequestHints;
pub use worker_protocol::{
    BackendKind, CapabilitySet, OpenAiCapabilities, ProtocolCapabilities, TensorMetadata,
    WorkerMetadata,
};

pub mod hints;
