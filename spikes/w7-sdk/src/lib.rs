//! Risk probe for the Rust worker SDK trait surface.
//!
//! Scope is defined by the W7 slice in
//! `.agents/notes/proposed/architecture/2026-11-10-rust-worker-sdk-trait-surface.md`
//! and the Phase 0 exit criteria in the 0.9.0 implementation order. This crate
//! is not a production runtime.

pub mod capability;
pub mod error;
pub mod wire;

pub use capability::CapabilitySet;
pub use error::BackendError;
pub use wire::{Headers, InboundPayload, InboundRequest, Method, RequestMeta, WorkerResponse};
