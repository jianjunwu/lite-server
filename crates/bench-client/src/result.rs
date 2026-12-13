//! Benchmark result document.
//!
//! [`BenchResult`] mirrors the JSON emitted by the Python analyzer's
//! `BenchmarkResult.to_dict()` so both engines produce interchangeable
//! documents. An additive `engine` field identifies the driver. Floating-point
//! values are stored at full precision and rounded to the Python contract's
//! precision only when serialized.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize, Serializer};

/// Outcome of one benchmark run, matching the Python result schema.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchResult {
    /// Driver that produced this result (`python` or `rust`).
    pub engine: String,
    /// Load-generation mode (`closed-loop` or `open-loop`).
    pub load_mode: String,
    /// Requested rate for open-loop runs, omitted when not applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_rate: Option<f64>,
    /// What the latency samples measure; always `service-time`.
    pub latency_basis: String,
    /// Percentile interpolation rule; always `linear`.
    pub percentile_method: String,
    /// Measured requests attempted; warmup requests are excluded.
    pub total_requests: u64,
    /// Requests that completed successfully.
    pub successful: u64,
    /// Requests that failed.
    pub failed: u64,
    /// Failure counts grouped by classified error kind.
    pub error_kinds: BTreeMap<String, u64>,
    /// Successful requests per measured second.
    #[serde(serialize_with = "round2")]
    pub throughput: f64,
    /// Attempted requests per measured second.
    #[serde(serialize_with = "round2")]
    pub achieved_rate: f64,
    /// Wall-clock run duration in seconds.
    #[serde(serialize_with = "round3")]
    pub duration: f64,
    /// First send to last successful response, in seconds.
    #[serde(serialize_with = "round6")]
    pub window: f64,
    /// Requests discarded before measurement.
    pub warmup_requests: u64,
    /// Requests that finished during the grace period.
    pub drained_in_grace: u64,
    /// In-flight requests abandoned when the grace period expired.
    pub dropped_inflight: u64,
    /// Service-time latency percentiles in milliseconds.
    #[serde(rename = "latency_ms")]
    pub latency: LatencyStats,
    /// Coordinated-omission-corrected percentiles in milliseconds.
    #[serde(rename = "latency_co_corrected_ms")]
    pub latency_co_corrected: CoCorrectedLatency,
    /// Human-readable warnings accumulated during the run.
    pub warnings: Vec<String>,
    /// Unclassified error messages, bounded by the engine's retention cap;
    /// `failed` remains the authoritative failure count.
    pub errors: Vec<String>,
    /// Error messages not retained because `errors` reached the cap.
    /// Defaults to zero so documents from engines that predate the field
    /// still deserialize.
    #[serde(default)]
    pub errors_truncated: u64,
    /// Streaming metrics document, when the target streamed.
    pub stream: Option<serde_json::Value>,
    /// Bidi session metrics document, when the target was session-oriented.
    pub bidi: Option<serde_json::Value>,
}

impl BenchResult {
    /// Create an empty result with the Python schema defaults.
    ///
    /// Counters and latencies start at zero, `load_mode` is `closed-loop`,
    /// and the metric basis fields carry their fixed values.
    #[must_use]
    pub fn new(engine: impl Into<String>) -> Self {
        Self {
            engine: engine.into(),
            load_mode: String::from("closed-loop"),
            target_rate: None,
            latency_basis: String::from("service-time"),
            percentile_method: String::from("linear"),
            total_requests: 0,
            successful: 0,
            failed: 0,
            error_kinds: BTreeMap::new(),
            throughput: 0.0,
            achieved_rate: 0.0,
            duration: 0.0,
            window: 0.0,
            warmup_requests: 0,
            drained_in_grace: 0,
            dropped_inflight: 0,
            latency: LatencyStats::default(),
            latency_co_corrected: CoCorrectedLatency::default(),
            warnings: Vec::new(),
            errors: Vec::new(),
            errors_truncated: 0,
            stream: None,
            bidi: None,
        }
    }
}

/// Result document for a complete benchmark run.
///
/// Bundles one [`BenchResult`] per load run with the engine label shared by
/// them, so a spec with several runs still produces a single output document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchReport {
    /// Driver that produced every result (`python` or `rust`).
    pub engine: String,
    /// One result per run, in spec declaration order.
    pub results: Vec<BenchResult>,
}

/// Service-time latency summary in milliseconds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LatencyStats {
    /// Arithmetic mean.
    #[serde(serialize_with = "round2")]
    pub mean: f64,
    /// Sample standard deviation.
    #[serde(serialize_with = "round2")]
    pub stddev: f64,
    /// 50th percentile.
    #[serde(serialize_with = "round2")]
    pub p50: f64,
    /// 90th percentile.
    #[serde(serialize_with = "round2")]
    pub p90: f64,
    /// 95th percentile.
    #[serde(serialize_with = "round2")]
    pub p95: f64,
    /// 99th percentile.
    #[serde(serialize_with = "round2")]
    pub p99: f64,
    /// Minimum sample.
    #[serde(serialize_with = "round2")]
    pub min: f64,
    /// Maximum sample.
    #[serde(serialize_with = "round2")]
    pub max: f64,
}

/// Coordinated-omission-corrected latency percentiles in milliseconds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoCorrectedLatency {
    /// 50th percentile.
    #[serde(serialize_with = "round2")]
    pub p50: f64,
    /// 90th percentile.
    #[serde(serialize_with = "round2")]
    pub p90: f64,
    /// 95th percentile.
    #[serde(serialize_with = "round2")]
    pub p95: f64,
    /// 99th percentile.
    #[serde(serialize_with = "round2")]
    pub p99: f64,
    /// Maximum corrected sample.
    #[serde(serialize_with = "round2")]
    pub max: f64,
}

fn round_to(value: f64, places: i32) -> f64 {
    let factor = 10_f64.powi(places);
    (value * factor).round() / factor
}

fn round2<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_f64(round_to(*value, 2))
}

fn round3<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_f64(round_to(*value, 3))
}

fn round6<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_f64(round_to(*value, 6))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> BenchResult {
        let mut result = BenchResult::new("python");
        result.load_mode = String::from("open-loop");
        result.target_rate = Some(500.0);
        result.total_requests = 1000;
        result.successful = 995;
        result.failed = 5;
        result.error_kinds.insert(String::from("timeout"), 5);
        result.throughput = 99.5;
        result.achieved_rate = 100.0;
        result.duration = 12.345;
        result.window = 10.5;
        result.warmup_requests = 50;
        result.drained_in_grace = 3;
        result.dropped_inflight = 2;
        result.latency = LatencyStats {
            mean: 1.23,
            stddev: 0.45,
            p50: 1.0,
            p90: 1.5,
            p95: 1.75,
            p99: 2.0,
            min: 0.5,
            max: 3.0,
        };
        result.latency_co_corrected = CoCorrectedLatency {
            p50: 1.1,
            p90: 1.6,
            p95: 1.85,
            p99: 2.1,
            max: 3.1,
        };
        result.warnings.push(String::from("low sample count"));
        result.errors.push(String::from("one connection reset"));
        result.errors_truncated = 1;
        result
    }

    #[test]
    fn round_trips_through_json() {
        let result = sample();
        let encoded = serde_json::to_string(&result).unwrap();
        let decoded: BenchResult = serde_json::from_str(&encoded).unwrap();
        assert_eq!(result, decoded);
    }

    #[test]
    fn tolerates_missing_errors_truncated() {
        // Older documents and external engines omit the field; absence must
        // read as zero rather than rejecting the document.
        let mut value = serde_json::to_value(sample()).unwrap();
        value.as_object_mut().unwrap().remove("errors_truncated");

        let decoded: BenchResult = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.errors_truncated, 0);
    }

    #[test]
    fn serializes_python_key_names() {
        let value = serde_json::to_value(sample()).unwrap();
        let object = value.as_object().unwrap();

        assert_eq!(object["engine"], json!("python"));
        assert_eq!(object["load_mode"], json!("open-loop"));
        assert_eq!(object["latency_basis"], json!("service-time"));
        assert_eq!(object["percentile_method"], json!("linear"));
        assert_eq!(object["target_rate"], json!(500.0));
        assert_eq!(object["throughput"], json!(99.5));
        assert_eq!(object["duration"], json!(12.345));
        assert_eq!(object["errors"], json!(["one connection reset"]));
        assert_eq!(object["errors_truncated"], json!(1));

        let latency = object["latency_ms"].as_object().unwrap();
        for key in ["mean", "stddev", "p50", "p90", "p95", "p99", "min", "max"] {
            assert!(latency.contains_key(key), "missing latency_ms.{key}");
        }

        let corrected = object["latency_co_corrected_ms"].as_object().unwrap();
        for key in ["p50", "p90", "p95", "p99", "max"] {
            assert!(
                corrected.contains_key(key),
                "missing latency_co_corrected_ms.{key}"
            );
        }

        assert_eq!(object["stream"], serde_json::Value::Null);
        assert_eq!(object["bidi"], serde_json::Value::Null);
    }

    #[test]
    fn omits_target_rate_when_absent() {
        let value = serde_json::to_value(BenchResult::new("rust")).unwrap();
        assert!(value.get("target_rate").is_none());
    }

    #[test]
    fn defaults_match_python_contract() {
        let result = BenchResult::new("rust");
        assert_eq!(result.engine, "rust");
        assert_eq!(result.load_mode, "closed-loop");
        assert_eq!(result.latency_basis, "service-time");
        assert_eq!(result.percentile_method, "linear");
        assert_eq!(result.throughput, 0.0);
        assert_eq!(result.achieved_rate, 0.0);
        assert_eq!(result.latency, LatencyStats::default());
        assert_eq!(result.latency_co_corrected, CoCorrectedLatency::default());
    }

    #[test]
    fn report_round_trips_through_json() {
        let report = BenchReport {
            engine: String::from("rust"),
            results: vec![sample()],
        };

        let encoded = serde_json::to_string(&report).unwrap();
        let decoded: BenchReport = serde_json::from_str(&encoded).unwrap();
        assert_eq!(report, decoded);
    }

    #[test]
    fn report_serializes_engine_and_results() {
        let report = BenchReport {
            engine: String::from("rust"),
            results: vec![BenchResult::new("rust")],
        };
        let value = serde_json::to_value(report).unwrap();

        assert_eq!(value["engine"], json!("rust"));
        assert_eq!(value["results"].as_array().map(Vec::len), Some(1));
        assert_eq!(value["results"][0]["engine"], json!("rust"));
    }

    #[test]
    fn rounds_only_during_serialization() {
        let mut result = BenchResult::new("rust");
        result.throughput = 1.234_567;
        result.duration = 1.234_567;

        assert_eq!(result.throughput, 1.234_567);

        let value = serde_json::to_value(result).unwrap();
        assert_eq!(value["throughput"], json!(1.23));
        assert_eq!(value["duration"], json!(1.235));
    }

    #[test]
    fn sub_millisecond_window_survives_serialization() {
        let mut result = BenchResult::new("python");
        result.window = 0.0004;

        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(result.window, 0.0004);
        assert_eq!(value["window"], json!(0.0004));
        assert!(value["window"].as_f64().unwrap() > 0.0);
    }
}
