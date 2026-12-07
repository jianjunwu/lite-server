//! Declarative description of a benchmark run.
//!
//! A [`BenchSpec`] is transport-agnostic: it names the target, the payloads,
//! and one or more load runs. Drivers translate it into concrete HTTP, SSE,
//! WebSocket, gRPC, or HTTP/2 bidi traffic.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Everything a driver needs to execute a benchmark.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchSpec {
    /// Label identifying the driver that produced a result.
    #[serde(default = "default_engine")]
    pub engine: String,
    /// Connection target shared by every run.
    #[serde(default)]
    pub target: Target,
    /// Request payloads cycled through during load generation.
    #[serde(default)]
    pub payloads: Vec<serde_json::Value>,
    /// Selection strategy for [`BenchSpec::payloads`].
    #[serde(default)]
    pub payload_mode: PayloadMode,
    /// Replace id-like fields before each send, mirroring the Python
    /// `--randomize` flag.
    #[serde(default)]
    pub randomize_fields: bool,
    /// One or more load runs; the result aggregates them.
    #[serde(default)]
    pub runs: Vec<RunSpec>,
    /// Streaming options applied to streaming targets.
    #[serde(default)]
    pub stream: StreamOptions,
    /// Attach raw per-request samples to the result when true.
    #[serde(default)]
    pub report_raw_samples: bool,
}

fn default_engine() -> String {
    String::from("rust")
}

impl Default for BenchSpec {
    fn default() -> Self {
        Self {
            engine: default_engine(),
            target: Target::default(),
            payloads: Vec::new(),
            payload_mode: PayloadMode::default(),
            randomize_fields: false,
            runs: Vec::new(),
            stream: StreamOptions::default(),
            report_raw_samples: false,
        }
    }
}

impl BenchSpec {
    /// Check the spec for internally inconsistent fields.
    ///
    /// # Errors
    ///
    /// Returns [`SpecError`] when the engine label or target URL is empty, when
    /// a timeout is zero, when no runs are declared, or when a run mixes
    /// incompatible limits such as a target rate outside open mode or neither
    /// `duration` nor `requests`.
    pub fn validate(&self) -> Result<(), SpecError> {
        if self.engine.trim().is_empty() {
            return Err(SpecError::EmptyEngine);
        }
        if self.target.url.trim().is_empty() {
            return Err(SpecError::EmptyUrl);
        }
        if self.target.connect_timeout_ms == 0 || self.target.read_timeout_ms == 0 {
            return Err(SpecError::ZeroTimeout);
        }
        if self.target.kind == TargetKind::Grpc && self.target.grpc.model_name.trim().is_empty() {
            return Err(SpecError::MissingGrpcModel);
        }
        if let Some(pace_ms) = self.target.bidi.pace_ms {
            if pace_ms == 0 {
                return Err(SpecError::ZeroPace);
            }
        }
        if let Some(speedup) = self.target.bidi.speedup {
            if !speedup.is_finite() || speedup <= 0.0 {
                return Err(SpecError::InvalidSpeedup);
            }
        }
        if self.target.bidi.min_sessions == Some(0) {
            return Err(SpecError::ZeroMinSessions);
        }
        if self.stream.text_field.is_some() && self.stream.tokenizer_path.is_none() {
            return Err(SpecError::TextFieldWithoutTokenizer);
        }
        if !self.stream.slo_attainment.is_finite()
            || self.stream.slo_attainment <= 0.0
            || self.stream.slo_attainment > 1.0
        {
            return Err(SpecError::InvalidSloAttainment);
        }
        if self.runs.is_empty() {
            return Err(SpecError::NoRuns);
        }
        for (index, run) in self.runs.iter().enumerate() {
            run.validate(index)?;
        }
        Ok(())
    }
}

/// Connection target shared by every run in a spec.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    /// Wire protocol used to reach the server.
    #[serde(default)]
    pub kind: TargetKind,
    /// Absolute endpoint URL.
    #[serde(default)]
    pub url: String,
    /// Extra request headers applied to every call.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// TCP connect timeout in milliseconds.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Per-request read timeout in milliseconds.
    #[serde(default = "default_read_timeout_ms")]
    pub read_timeout_ms: u64,
    /// Options applied when [`Target::kind`] is [`TargetKind::Sse`].
    #[serde(default)]
    pub sse: SseOptions,
    /// Options applied when [`Target::kind`] is [`TargetKind::Grpc`].
    #[serde(default)]
    pub grpc: GrpcOptions,
    /// Options applied when [`Target::kind`] is [`TargetKind::H2Bidi`] or
    /// [`TargetKind::Ws`].
    #[serde(default)]
    pub bidi: BidiOptions,
}

fn default_connect_timeout_ms() -> u64 {
    5_000
}

fn default_read_timeout_ms() -> u64 {
    30_000
}

impl Default for Target {
    fn default() -> Self {
        Self {
            kind: TargetKind::default(),
            url: String::new(),
            headers: BTreeMap::new(),
            connect_timeout_ms: default_connect_timeout_ms(),
            read_timeout_ms: default_read_timeout_ms(),
            sse: SseOptions::default(),
            grpc: GrpcOptions::default(),
            bidi: BidiOptions::default(),
        }
    }
}

/// gRPC call selection for [`TargetKind::Grpc`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcOptions {
    /// Model name sent on the request.
    #[serde(default)]
    pub model_name: String,
    /// Optional model version; empty means the server default.
    #[serde(default)]
    pub version: String,
    /// RPC to invoke.
    #[serde(default)]
    pub method: GrpcMethod,
}

/// gRPC method exposed by the inference service.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrpcMethod {
    /// Unary `Infer`.
    #[default]
    Infer,
    /// Server-streaming `StreamInfer`.
    StreamInfer,
    /// Bidirectional `BidiStream`.
    BidiStream,
}

/// Wire protocol spoken to the target.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    /// Unary HTTP request.
    #[default]
    Http,
    /// HTTP server-sent events.
    Sse,
    /// WebSocket session.
    Ws,
    /// Unary gRPC call.
    Grpc,
    /// Bidirectional HTTP/2 stream.
    H2Bidi,
}

/// Server-sent-events parsing options.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SseOptions {
    /// Sentinel payload that marks the end of the event stream.
    #[serde(default = "default_done_marker")]
    pub done_marker: String,
    /// Where per-chunk metadata is read from, if anywhere.
    #[serde(default)]
    pub chunk_meta: ChunkMetaMode,
}

fn default_done_marker() -> String {
    String::from("[DONE]")
}

impl Default for SseOptions {
    fn default() -> Self {
        Self {
            done_marker: default_done_marker(),
            chunk_meta: ChunkMetaMode::default(),
        }
    }
}

/// Source of per-chunk metadata in a streaming response.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkMetaMode {
    /// Do not read chunk metadata.
    #[default]
    Disabled,
    /// Read metadata from a response or event header.
    Header,
    /// Read metadata from a JSON field on each chunk.
    Json,
}

/// Options for session-oriented (bidi) targets.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BidiOptions {
    /// Run session-oriented bidi workloads instead of the unary stream shape.
    #[serde(default)]
    pub enabled: bool,
    /// How producer frames are paced relative to the consumer.
    #[serde(default)]
    pub pacing: PacingMode,
    /// Optional frame sent when the session opens.
    #[serde(default)]
    pub open_frame: Option<serde_json::Value>,
    /// Optional frame sent when the session closes.
    #[serde(default)]
    pub close_frame: Option<serde_json::Value>,
    /// Expected number of data frames on the consumer side.
    #[serde(default)]
    pub expected_frames: Option<u64>,
    /// Real-time producer cadence in milliseconds.
    #[serde(default)]
    pub pace_ms: Option<u64>,
    /// Speedup factor applied to [`BidiOptions::pace_ms`].
    #[serde(default)]
    pub speedup: Option<f64>,
    /// Minimum completed sessions before percentiles are meaningful.
    #[serde(default)]
    pub min_sessions: Option<u64>,
}

/// Pacing strategy for a bidi producer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PacingMode {
    /// Send the next frame only after consuming one.
    #[default]
    LockStep,
    /// Send frames on the wall-clock schedule of the real input.
    RealTime,
    /// Send frames faster than real time by a fixed factor.
    Speedup,
}

/// How payloads are selected across requests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadMode {
    /// Cycle through payloads in order.
    #[default]
    RoundRobin,
    /// Pick a payload at random for each request.
    Randomize,
}

/// One load run within a spec.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunSpec {
    /// Number of concurrent workers.
    #[serde(default = "default_concurrency")]
    pub concurrency: u32,
    /// Closed-loop or open-loop load generation.
    #[serde(default)]
    pub mode: RunMode,
    /// Target request rate per second; only valid in open mode.
    #[serde(default)]
    pub rate: Option<f64>,
    /// Run duration in seconds; mutually exclusive with [`RunSpec::requests`].
    #[serde(default)]
    pub duration: Option<f64>,
    /// Total request count; mutually exclusive with [`RunSpec::duration`].
    #[serde(default)]
    pub requests: Option<u64>,
    /// Requests discarded before measurement begins.
    #[serde(default)]
    pub warmup: u64,
    /// Seconds to wait for in-flight requests after the run ends.
    #[serde(default = "default_grace")]
    pub grace: f64,
}

fn default_concurrency() -> u32 {
    1
}

fn default_grace() -> f64 {
    30.0
}

impl Default for RunSpec {
    fn default() -> Self {
        Self {
            concurrency: default_concurrency(),
            mode: RunMode::default(),
            rate: None,
            duration: None,
            requests: None,
            warmup: 0,
            grace: default_grace(),
        }
    }
}

impl RunSpec {
    fn validate(&self, index: usize) -> Result<(), SpecError> {
        if self.concurrency == 0 {
            return Err(SpecError::ZeroConcurrency { index });
        }
        match (self.duration, self.requests) {
            (None, None) => return Err(SpecError::MissingLimit { index }),
            (Some(_), Some(_)) => return Err(SpecError::ConflictingLimits { index }),
            _ => {}
        }
        if let Some(duration) = self.duration {
            if !duration.is_finite() || duration <= 0.0 {
                return Err(SpecError::NonPositiveDuration { index });
            }
        }
        if let Some(requests) = self.requests {
            if requests == 0 {
                return Err(SpecError::ZeroRequests { index });
            }
        }
        if let Some(rate) = self.rate {
            if self.mode != RunMode::Open {
                return Err(SpecError::RateOutsideOpenMode { index });
            }
            if !rate.is_finite() || rate <= 0.0 {
                return Err(SpecError::NonPositiveRate { index });
            }
        }
        if !self.grace.is_finite() || self.grace < 0.0 {
            return Err(SpecError::InvalidGrace { index });
        }
        Ok(())
    }
}

/// Load-generation mode for a run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    /// A fixed worker pool sends the next request only after the previous one
    /// completes.
    #[default]
    Closed,
    /// Requests are scheduled against a target rate regardless of completion.
    Open,
}

/// Streaming knobs shared by streaming targets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamOptions {
    /// Kind of stream being measured.
    #[serde(default)]
    pub model_type: StreamModelType,
    /// Service-level objectives keyed by metric name (for example `ttft_ms`).
    #[serde(default)]
    pub slo: BTreeMap<String, f64>,
    /// Tokenizer used for token-count estimates.
    #[serde(default)]
    pub tokenizer_path: Option<PathBuf>,
    /// Field on each chunk's metadata that carries the text to tokenize.
    #[serde(default)]
    pub text_field: Option<String>,
    /// Cancel the stream after this many chunks.
    #[serde(default)]
    pub cancel_after: Option<u64>,
    /// Artificial delay between reads in milliseconds.
    #[serde(default)]
    pub read_delay_ms: Option<u64>,
    /// Goodput attainment target in `(0, 1]`.
    #[serde(default = "default_slo_attainment")]
    pub slo_attainment: f64,
}

fn default_slo_attainment() -> f64 {
    0.95
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            model_type: StreamModelType::default(),
            slo: BTreeMap::new(),
            tokenizer_path: None,
            text_field: None,
            cancel_after: None,
            read_delay_ms: None,
            slo_attainment: default_slo_attainment(),
        }
    }
}

/// Kind of stream, which selects the metric set in a result.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamModelType {
    /// Large-language-model token stream.
    Llm,
    /// Text-to-speech audio stream.
    Tts,
    /// Speech-to-text partial-result stream.
    Stt,
    /// Any other streaming workload.
    #[default]
    Generic,
}

/// Invalid or inconsistent [`BenchSpec`] fields.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SpecError {
    /// [`BenchSpec::engine`] is empty or whitespace.
    #[error("engine label must not be empty")]
    EmptyEngine,
    /// [`Target::url`] is empty or whitespace.
    #[error("target url must not be empty")]
    EmptyUrl,
    /// A target timeout is zero.
    #[error("connect and read timeouts must be greater than zero")]
    ZeroTimeout,
    /// A gRPC target omits the model name.
    #[error("grpc target must declare a model name")]
    MissingGrpcModel,
    /// A bidi target declares a zero pacing interval.
    #[error("bidi pace must be greater than zero milliseconds")]
    ZeroPace,
    /// A bidi target declares a non-positive or non-finite speedup.
    #[error("bidi speedup must be a finite positive number")]
    InvalidSpeedup,
    /// A bidi target declares zero minimum sessions.
    #[error("bidi min_sessions must be greater than zero")]
    ZeroMinSessions,
    /// A stream declares a text field but no tokenizer.
    #[error("stream text_field requires a tokenizer path")]
    TextFieldWithoutTokenizer,
    /// The goodput attainment target is outside `(0, 1]`.
    #[error("stream slo_attainment must be in (0, 1]")]
    InvalidSloAttainment,
    /// [`BenchSpec::runs`] is empty.
    #[error("spec must declare at least one run")]
    NoRuns,
    /// A run declares zero concurrency.
    #[error("run {index}: concurrency must be greater than zero")]
    ZeroConcurrency {
        /// Zero-based run index.
        index: usize,
    },
    /// A run declares neither `duration` nor `requests`.
    #[error("run {index}: set exactly one of duration or requests")]
    MissingLimit {
        /// Zero-based run index.
        index: usize,
    },
    /// A run declares both `duration` and `requests`.
    #[error("run {index}: set only one of duration or requests")]
    ConflictingLimits {
        /// Zero-based run index.
        index: usize,
    },
    /// A run declares a non-positive or non-finite duration.
    #[error("run {index}: duration must be a finite positive number")]
    NonPositiveDuration {
        /// Zero-based run index.
        index: usize,
    },
    /// A run declares zero requests.
    #[error("run {index}: requests must be greater than zero")]
    ZeroRequests {
        /// Zero-based run index.
        index: usize,
    },
    /// A target rate is set outside open mode.
    #[error("run {index}: a target rate requires open mode")]
    RateOutsideOpenMode {
        /// Zero-based run index.
        index: usize,
    },
    /// A run declares a non-positive or non-finite rate.
    #[error("run {index}: target rate must be a finite positive number")]
    NonPositiveRate {
        /// Zero-based run index.
        index: usize,
    },
    /// A run declares a negative or non-finite grace period.
    #[error("run {index}: grace must be a finite non-negative number")]
    InvalidGrace {
        /// Zero-based run index.
        index: usize,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn full_json() -> serde_json::Value {
        json!({
            "engine": "rust",
            "target": {
                "kind": "sse",
                "url": "http://127.0.0.1:8000/v2/models/demo/generate_stream",
                "headers": {"content-type": "application/json"},
                "connect_timeout_ms": 2000,
                "read_timeout_ms": 30000,
                "sse": {"done_marker": "[DONE]", "chunk_meta": "header"},
                "bidi": {
                    "pacing": "lock_step",
                    "close_frame": {"type": "close"},
                    "expected_frames": 4
                }
            },
            "payloads": [{"inputs": []}, {"inputs": [{"name": "x"}]}],
            "payload_mode": "randomize",
            "runs": [
                {
                    "concurrency": 8,
                    "mode": "open",
                    "rate": 100.0,
                    "duration": 10.0,
                    "warmup": 10,
                    "grace": 5.0
                }
            ],
            "stream": {
                "model_type": "llm",
                "slo": {"ttft": 200.0},
                "tokenizer_path": "/tmp/tokenizer.json",
                "cancel_after": 16,
                "read_delay_ms": 5
            },
            "report_raw_samples": true
        })
    }

    fn minimal_spec() -> BenchSpec {
        let mut spec = BenchSpec::default();
        spec.target.url = String::from("http://127.0.0.1:8000/infer");
        spec.runs = vec![RunSpec {
            duration: Some(1.0),
            ..RunSpec::default()
        }];
        spec
    }

    #[test]
    fn round_trips_through_json() {
        let spec: BenchSpec = serde_json::from_value(full_json()).unwrap();
        spec.validate().unwrap();

        let encoded = serde_json::to_value(&spec).unwrap();
        let decoded: BenchSpec = serde_json::from_value(encoded).unwrap();

        assert_eq!(spec, decoded);
    }

    #[test]
    fn rejects_unknown_fields() {
        let value = json!({
            "engine": "rust",
            "target": {"kind": "http", "url": "http://127.0.0.1/infer"},
            "unexpected": true
        });
        assert!(serde_json::from_value::<BenchSpec>(value).is_err());
    }

    #[test]
    fn accepts_minimal_spec() {
        assert_eq!(minimal_spec().validate(), Ok(()));
    }

    #[test]
    fn rejects_empty_engine_and_url() {
        let mut spec = minimal_spec();
        spec.engine = String::from("   ");
        assert_eq!(spec.validate(), Err(SpecError::EmptyEngine));

        let mut spec = minimal_spec();
        spec.target.url = String::new();
        assert_eq!(spec.validate(), Err(SpecError::EmptyUrl));
    }

    #[test]
    fn rejects_zero_timeout() {
        let mut spec = minimal_spec();
        spec.target.read_timeout_ms = 0;
        assert_eq!(spec.validate(), Err(SpecError::ZeroTimeout));
    }

    #[test]
    fn rejects_missing_runs() {
        let mut spec = minimal_spec();
        spec.runs.clear();
        assert_eq!(spec.validate(), Err(SpecError::NoRuns));
    }

    #[test]
    fn rejects_run_without_a_limit() {
        let mut spec = minimal_spec();
        spec.runs[0].duration = None;
        assert_eq!(spec.validate(), Err(SpecError::MissingLimit { index: 0 }));
    }

    #[test]
    fn rejects_conflicting_limits() {
        let mut spec = minimal_spec();
        spec.runs[0].requests = Some(100);
        assert_eq!(
            spec.validate(),
            Err(SpecError::ConflictingLimits { index: 0 })
        );
    }

    #[test]
    fn rejects_rate_in_closed_mode() {
        let mut spec = minimal_spec();
        spec.runs[0].rate = Some(10.0);
        assert_eq!(
            spec.validate(),
            Err(SpecError::RateOutsideOpenMode { index: 0 })
        );
    }

    #[test]
    fn rejects_zero_concurrency_and_warmup_over_request_count() {
        let mut spec = minimal_spec();
        spec.runs[0].concurrency = 0;
        assert_eq!(
            spec.validate(),
            Err(SpecError::ZeroConcurrency { index: 0 })
        );

        let mut spec = minimal_spec();
        spec.runs[0].duration = None;
        spec.runs[0].requests = Some(10);
        spec.runs[0].warmup = 11;
        assert_eq!(spec.validate(), Ok(()));
    }
}
