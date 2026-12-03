//! Client-protocol boundary IR and codec contract.
//!
//! This is the leaf crate shared by the protocol codecs and the engine. It has
//! no `axum`, `tonic`, `http`, or `zmq` dependency: codecs return neutral
//! values and transport adapters render them.

pub mod error;
pub mod ir;
pub mod render;

pub use error::{ApiProtocol, CanonicalError, CodecError, ErrorStatus, RetryClass};
pub use ir::*;
pub use render::{kserve_error_value, openai_error_value};
pub use worker_protocol::{CapabilitySet, OpenAiCapabilities, ProtocolCapabilities};
