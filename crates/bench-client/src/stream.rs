//! Streaming load generation and per-request stream records.
//!
//! The streaming runner reuses the unary engine: a [`StreamTarget`] is wrapped
//! in an adapter implementing [`UnaryTarget`] that fully consumes one stream
//! per call and stores its timings. Warmup requests are counted down with an
//! atomic so their records never reach the collected samples, matching the
//! Python `run_stream()` adapter.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use serde_json::Value;

use crate::result::BenchResult;
use crate::runner::{self, RequestError, RunnerError, UnaryTarget};
use crate::spec::BenchSpec;
use crate::stream_metrics;

/// Raw measurements for one fully consumed stream.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StreamRecord {
    /// Non-empty chunks observed.
    pub chunk_count: u64,
    /// Total payload bytes (character count) across every chunk.
    pub total_bytes: u64,
    /// First-chunk latency relative to the request send.
    pub ttft_ms: Option<f64>,
    /// Last-chunk latency relative to the request send, when any chunk arrived.
    pub total_ms: Option<f64>,
    /// Gaps between consecutive non-empty chunks.
    pub inter_chunk_ms: Vec<f64>,
    /// Sum of numeric metadata values reported per chunk.
    pub meta_totals: BTreeMap<String, f64>,
    /// Request-level metadata, such as the STT input audio duration.
    pub request_meta: Option<BTreeMap<String, f64>>,
}

/// A streaming request target the streaming runner drives under load.
///
/// Implementations are shared across concurrent requests, so `stream` must be
/// safe to call from multiple in-flight futures at once.
#[async_trait]
pub trait StreamTarget: Send + Sync {
    /// Send one payload and measure the resulting stream.
    async fn stream(&self, payload: &Value) -> Result<StreamRecord, RequestError>;
}

/// Run every load profile in `spec` against a streaming `target`.
///
/// Each [`BenchResult`] gets its `stream` document filled in from the records
/// collected during that run. The Python streaming adapter is reproduced by
/// discarding records for the run's warmup requests.
///
/// # Errors
///
/// Returns [`RunnerError::Spec`] when `spec` is internally inconsistent.
pub async fn run_spec_stream(
    spec: &BenchSpec,
    target: &dyn StreamTarget,
) -> Result<Vec<BenchResult>, RunnerError> {
    spec.validate()?;
    let mut results = Vec::with_capacity(spec.runs.len());
    for run in &spec.runs {
        let records = Mutex::new(Vec::new());
        let warmup_left = AtomicU64::new(run.warmup);
        let wrapper = StreamUnary {
            target,
            records: &records,
            warmup_left: &warmup_left,
        };
        let mut result = runner::run_one(spec, run, &wrapper, None).await;
        let collected = {
            let mut guard = records.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let metrics =
            stream_metrics::compute(&collected, &spec.stream, result.window, result.throughput);
        if let Some(zero) = metrics.get("zero_chunk_requests").and_then(Value::as_u64) {
            if zero > 0 {
                let requests = metrics.get("requests").and_then(Value::as_u64).unwrap_or(0);
                result.warnings.push(format!(
                    "{zero}/{requests} requests received zero chunks — check model output \
                     format or increase stream-read-timeout"
                ));
            }
        }
        if metrics.get("token_count_basis").and_then(Value::as_str) == Some("mixed") {
            result.warnings.push(String::from(
                "Mixed token count basis: some requests reported token_count metadata, others \
                 fell back to chunk_count estimation — token metrics are partially estimated",
            ));
        }
        result.stream = Some(metrics);
        results.push(result);
    }
    Ok(results)
}

/// Adapter that turns a [`StreamTarget`] into a unary request.
struct StreamUnary<'a> {
    target: &'a dyn StreamTarget,
    records: &'a Mutex<Vec<StreamRecord>>,
    warmup_left: &'a AtomicU64,
}

impl StreamUnary<'_> {
    /// Claim one warmup slot, or return `false` once measurement has begun.
    fn claim_warmup(&self) -> bool {
        loop {
            let left = self.warmup_left.load(Ordering::Relaxed);
            if left == 0 {
                return false;
            }
            if self
                .warmup_left
                .compare_exchange_weak(left, left - 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }
}

#[async_trait]
impl UnaryTarget for StreamUnary<'_> {
    async fn send(&self, payload: &Value) -> Result<(), RequestError> {
        let is_warmup = self.claim_warmup();
        let record = self.target.stream(payload).await?;
        if !is_warmup {
            self.records
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(record);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;

    use serde_json::json;

    use super::*;
    use crate::spec::{RunSpec, StreamModelType, Target};

    #[derive(Default)]
    struct MockStreamTarget {
        calls: AtomicU64,
    }

    #[async_trait]
    impl StreamTarget for MockStreamTarget {
        async fn stream(&self, _payload: &Value) -> Result<StreamRecord, RequestError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(StreamRecord {
                chunk_count: 1,
                total_bytes: 1,
                ttft_ms: Some(1.0),
                total_ms: Some(2.0),
                ..StreamRecord::default()
            })
        }
    }

    fn spec(run: RunSpec) -> BenchSpec {
        let mut spec = BenchSpec {
            engine: String::from("rust"),
            target: Target {
                url: String::from("http://127.0.0.1:1/stream"),
                ..Target::default()
            },
            payloads: vec![json!({"prompt": "hi"})],
            runs: vec![run],
            ..BenchSpec::default()
        };
        spec.stream.model_type = StreamModelType::Generic;
        spec
    }

    #[tokio::test]
    async fn warmup_records_are_excluded_from_metrics() {
        let target = MockStreamTarget::default();
        let results = run_spec_stream(
            &spec(RunSpec {
                concurrency: 1,
                requests: Some(5),
                warmup: 3,
                ..RunSpec::default()
            }),
            &target,
        )
        .await
        .unwrap();

        assert_eq!(target.calls.load(Ordering::Relaxed), 8);
        let result = &results[0];
        assert_eq!(result.successful, 5);
        let stream = result.stream.as_ref().unwrap();
        assert_eq!(stream["requests"], json!(5));
        assert_eq!(stream["total_chunks"], json!(5));
    }
}
