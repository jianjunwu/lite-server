//! Crate-private seal for the engine's internal ports.
//!
//! The internal ports (`WorkerTransport`, `MetricsSink`, `ModelRepository`,
//! and the `WorkerStream*` traits) name this trait as a supertrait, so only
//! code inside the engine crate can implement them. Downstream crates see the
//! traits but cannot satisfy the bound: the module is private, so the seal
//! trait is unnameable outside the crate.
//!
//! `HealthReporter` is the documented exception: its implementation lives in
//! transport-grpc, and sealing it would force the engine to depend on tonic.

/// Supertrait that seals the engine's internal ports. Implementations are
/// added next to each port implementation inside the crate.
pub trait Sealed {}
