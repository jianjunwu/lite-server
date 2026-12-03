//! Risk probe for the Rust worker SDK trait surface.
//!
//! Scope is defined by the W7 slice in
//! `.agents/notes/implemented/architecture/2026-11-10-rust-worker-sdk-trait-surface.md`
//! and the Phase 0 exit criteria in the 0.9.0 implementation order. This crate
//! is not a production runtime.

pub mod backend;
pub mod callback;
pub mod capability;
pub mod context;
pub mod error;
pub mod metrics;
pub mod routes;
pub mod runtime;
pub mod sender;
pub mod testkit;
pub mod wire;

pub use backend::Backend;
pub use callback::{Callback, CallbackFlow, StreamCloseReason};
pub use capability::CapabilitySet;
pub use context::{
    BatchContext, Cancellation, ChangeContext, ChangeOutcome, RequestContext, SetupContext,
    TeardownContext, WorkerConfig,
};
pub use error::BackendError;
pub use metrics::{AcceleratorReading, MetricId, MetricKind, MetricsHandle};
pub use routes::{ModelInfo, RouteContext, RouteRequest, RouteResponse, RouteSpec, ServerProxy};
pub use sender::{
    ActiveSequence, BidiChunk, BidiOpen, BidiSender, BidiSession, DecoupledSender, SequenceId,
};
pub use wire::{Headers, InboundPayload, InboundRequest, Method, RequestMeta, WorkerResponse};
