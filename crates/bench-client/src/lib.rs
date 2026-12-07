//! Spec-driven load-generation client for lite-server benchmarks.
//!
//! The crate separates the two documents a driver needs: a [`BenchSpec`]
//! describing the target, payloads, and load profile, and a [`BenchResult`]
//! whose serialized shape matches the Python analyzer's
//! `BenchmarkResult.to_dict()` contract so results from either engine can be
//! compared side by side.
//!
//! The execution engine is not part of this crate yet; the CLI validates a
//! spec and reports that execution is pending.

pub mod result;
pub mod spec;

pub use result::{BenchResult, CoCorrectedLatency, LatencyStats};
pub use spec::{
    BenchSpec, BidiOptions, ChunkMetaMode, GrpcMethod, GrpcOptions, PacingMode, PayloadMode,
    RunMode, RunSpec, SpecError, SseOptions, StreamModelType, StreamOptions, Target, TargetKind,
};
