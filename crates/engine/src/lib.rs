//! Transport-neutral inference engine.
//!
//! Owns the application use cases and ports, the model registry, the inference
//! queue, the worker supervisor, ensembles, streaming, and the infrastructure
//! they share (configuration, errors, metrics, telemetry, ZMQ, TLS). It has no
//! HTTP or gRPC dependency; transport adapters depend on this crate.
//!
//! The published `lite_server` crate re-exports these modules, so existing
//! `lite_server::...` paths keep working.

// Inline tests drive real processes and signals; production FFI sites carry
// their own `#[allow(unsafe_code)]` with a safety argument.
#![cfg_attr(test, allow(unsafe_code))]

pub mod access_control;
pub mod application;
pub mod audit;
pub mod callback;
pub mod client_ip;
pub mod config;
pub mod deadline;
pub mod domain;
pub mod ensemble;
pub mod error;
pub mod inference_queue;
pub mod metrics;
pub mod net;
pub mod registry;
pub mod request_context;
mod sealed;
pub mod sequence;
pub mod sequence_lifecycle;
pub mod streaming;
mod task_scope;
pub mod telemetry;
pub mod transport;
pub mod validation;
pub mod worker;

// Crate-root re-exports for the types callers name most often; the module
// paths above stay the canonical homes.
pub use config::{ServerConfig, ServerConfigBuilder};
pub use error::AppError;
pub use ids::{ModelId, RequestId, RetryClass, RouteId, SequenceId, StreamId, VersionId, WorkerId};
