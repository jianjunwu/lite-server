//! Spec-driven load-generation client for lite-server benchmarks.
//!
//! The crate separates the two documents a driver needs: a [`BenchSpec`]
//! describing the target, payloads, and load profile, and a [`BenchResult`]
//! whose serialized shape matches the Python analyzer's
//! `BenchmarkResult.to_dict()` contract so results from either engine can be
//! compared side by side.
//!
//! The unary execution engine lives in [`runner`]; transport adapters plug in
//! by implementing [`UnaryTarget`]. Streaming reuses that engine through
//! [`stream`], where a [`StreamTarget`] is wrapped as a unary request and its
//! per-request records feed [`stream_metrics`]. Aggregation and
//! coordinated-omission correction live in [`stats`].

pub mod result;
pub mod runner;
pub mod spec;
pub mod sse;
pub mod stats;
pub mod stream;
pub mod stream_metrics;
pub mod targets;
pub mod ws;

pub use result::{BenchReport, BenchResult, CoCorrectedLatency, LatencyStats};
pub use runner::{run_spec, RequestError, RunnerError, UnaryTarget};
pub use spec::{
    BenchSpec, BidiOptions, ChunkMetaMode, GrpcMethod, GrpcOptions, PacingMode, PayloadMode,
    RunMode, RunSpec, SpecError, SseOptions, StreamModelType, StreamOptions, Target, TargetKind,
};
pub use sse::SseTarget;
pub use stats::{percentile, LatencyAccumulator};
pub use stream::{run_spec_stream, StreamRecord, StreamTarget};
pub use targets::{build_stream_target, build_unary_target, TargetError};
pub use ws::WsTarget;
