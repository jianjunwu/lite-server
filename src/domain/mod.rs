//! Shared domain vocabulary for the 0.9.0 extension axes.
//!
//! The module is pure: it may not depend on the transport layers or on
//! `axum`/`tonic`/`zmq`/`tower`/`hyper`/`http` (enforced by
//! `tools/check_architecture.py`). The worker handshake, protocol codecs, and
//! `/v2`/`/v1` projections reuse these types instead of defining parallel
//! schemas.

pub mod backend;
pub mod capability;

pub use backend::BackendKind;
pub use capability::{CapabilitySet, OpenAiCapabilities, ProtocolCapabilities};
