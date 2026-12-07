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
//! per-request records feed [`stream_metrics`]. Session-oriented bidi traffic
//! reuses it through [`bidi`], where one full session is a unary request and
//! its records feed [`bidi_metrics`]. Aggregation and coordinated-omission
//! correction live in [`stats`].

pub mod bidi;
pub mod bidi_grpc;
pub mod bidi_h2;
pub mod bidi_metrics;
pub mod bidi_ws;
pub mod result;
pub mod runner;
pub mod spec;
pub mod sse;
pub mod stats;
pub mod stream;
pub mod stream_metrics;
pub mod targets;
pub mod ws;

pub use bidi::{
    run_bidi_session, run_spec_bidi, BidiFrame, BidiReader, BidiRecord, BidiTransport, BidiWriter,
};
pub use bidi_grpc::BidiGrpcTransport;
pub use bidi_h2::{encode_lpm, BidiH2Transport, LpmDecoder, LpmError, MAX_LPM_FRAME};
pub use bidi_ws::BidiWsTransport;
pub use result::{BenchReport, BenchResult, CoCorrectedLatency, LatencyStats};
pub use runner::{run_spec, RequestError, RunnerError, UnaryTarget};
pub use spec::{
    BenchSpec, BidiOptions, ChunkMetaMode, GrpcMethod, GrpcOptions, PacingMode, PayloadMode,
    RunMode, RunSpec, SpecError, SseOptions, StreamModelType, StreamOptions, Target, TargetKind,
};
pub use sse::SseTarget;
pub use stats::{percentile, LatencyAccumulator};
pub use stream::{run_spec_stream, StreamRecord, StreamTarget};
pub use targets::{build_bidi_target, build_stream_target, build_unary_target, TargetError};
pub use ws::WsTarget;
