// Metric registration is const initialization: a malformed descriptor is a
// programmer error that must fail at startup, not a recoverable runtime path.
#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Per-request statistics series: the outcome-split duration histogram and
//! the last-inference timestamp that back the admin model-statistics facts
//! (Triton parity), plus the worker round-trip / batch-size / queue-wait
//! series the same facts read (moved here from `prometheus.rs` so both the
//! recording points and the readers live beside the series they own).
//!
//! Labels stay on the existing `[model, version]` discipline: `outcome` is
//! the closed `success|fail` enum, and unknown models reach these families
//! only through the callers' `reject_labels` constant-label normalization —
//! no new unbounded label values are introduced.

use lazy_static::lazy_static;
use prometheus::{GaugeVec, HistogramOpts, HistogramVec, Registry};

lazy_static! {
    /// End-to-end request duration split by terminal outcome — the real
    /// count and cumulative sum behind the admin stats `success`/`fail`
    /// blocks (the aggregate `liteserver_request_duration_seconds` cannot
    /// be split honestly). Observed at the same recording point as the
    /// aggregate histogram (`record_request_end`); buckets mirror it so the
    /// two stay comparable.
    pub static ref REQUEST_OUTCOME_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_request_outcome_duration_seconds",
            "End-to-end request latency split by terminal outcome (success|fail)"
        ).buckets(vec![0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0]),
        &["model", "version", "outcome"]
    ).unwrap();

    /// Epoch milliseconds of the most recent request end for the version
    /// (the admin stats `last_inference`). A gauge, not a counter: the value
    /// is a wall-clock timestamp, so a purge/reload resets it to "never".
    pub static ref LAST_INFERENCE_MS: GaugeVec = GaugeVec::new(
        prometheus::Opts::new(
            "liteserver_last_inference_timestamp_millis",
            "Epoch milliseconds of the most recent request end"
        ),
        &["model", "version"]
    ).unwrap();

    /// Queue wait time (submission → first dispatch, including batching wait).
    pub static ref QUEUE_WAIT_SECONDS: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_queue_wait_seconds",
            "Time a request waits in the queue before first dispatch"
        ).buckets(vec![0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5]),
        &["model", "version"]
    ).unwrap();

    /// Worker round-trip latency (queue dispatch → response), per attempt —
    /// a retried request contributes one sample per attempt, so the admin
    /// stats `compute_infer` block reads per-attempt, not per-request.
    pub static ref INFERENCE_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_inference_duration_seconds",
            "Worker round-trip latency (queue dispatch → response)"
        )
        .buckets(vec![
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0
        ]),
        &["model", "version"]
    )
    .unwrap();

    /// Actual batch size processed; the sample count is the admin stats
    /// `execution_count` (one sample per executed batch).
    pub static ref BATCH_SIZE: HistogramVec = HistogramVec::new(
        HistogramOpts::new("liteserver_batch_size", "Actual batch size processed")
            .buckets(vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0]),
        &["model", "version"]
    )
    .unwrap();
}

/// Terminal outcome of a finished request — the closed `outcome` label set
/// of `liteserver_request_outcome_duration_seconds`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOutcome {
    Success,
    Fail,
}

impl RequestOutcome {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            RequestOutcome::Success => "success",
            RequestOutcome::Fail => "fail",
        }
    }
}

/// Status-family → outcome mapping: 2xx/3xx are successes, 4xx/5xx are
/// failures. Any other family records no outcome sample — the label set
/// must stay the closed two-value enum, so an unrecognized family is
/// dropped rather than turned into a new label value.
#[must_use]
pub fn outcome_for_status_family(status_family: &str) -> Option<RequestOutcome> {
    match status_family {
        "2xx" | "3xx" => Some(RequestOutcome::Success),
        "4xx" | "5xx" => Some(RequestOutcome::Fail),
        _ => None,
    }
}

/// Terminal-request recording, called from `record_request_end` (the single
/// recording point shared by unary and stream close/reject paths): observe
/// the outcome-split duration and stamp the last-inference gauge.
pub(crate) fn record_request_outcome(model: &str, version: &str, status: &str, duration_secs: f64) {
    if let Some(outcome) = outcome_for_status_family(status) {
        REQUEST_OUTCOME_DURATION
            .with_label_values(&[model, version, outcome.as_str()])
            .observe(duration_secs);
    }
    LAST_INFERENCE_MS
        .with_label_values(&[model, version])
        .set(now_epoch_millis() as f64);
}

fn now_epoch_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Queue wait time sample (submission → first dispatch).
pub fn observe_queue_wait(model: &str, version: &str, secs: f64) {
    QUEUE_WAIT_SECONDS
        .with_label_values(&[model, version])
        .observe(secs);
}

/// Worker round-trip sample (per attempt — retries observe again).
pub fn observe_inference_duration(model: &str, version: &str, secs: f64) {
    INFERENCE_DURATION
        .with_label_values(&[model, version])
        .observe(secs);
}

pub fn observe_batch_size(model: &str, version: &str, size: usize) {
    BATCH_SIZE
        .with_label_values(&[model, version])
        .observe(size as f64);
}

/// Register the stats-only families with the global registry (the moved
/// queue/inference/batch families stay registered from
/// `prometheus::register_metrics`).
///
/// # Errors
///
/// Returns [`prometheus::Error::AlreadyReg`] when the families were already
/// registered (a second server boot in the same process).
pub(crate) fn register(registry: &Registry) -> Result<(), prometheus::Error> {
    registry.register(Box::new(REQUEST_OUTCOME_DURATION.clone()))?;
    registry.register(Box::new(LAST_INFERENCE_MS.clone()))?;
    Ok(())
}

/// Drop this version's stats series on unload (called from
/// `prometheus::remove_version_metrics`). Both label shapes are fixed, so
/// the series are removed directly without enumerating the gathered
/// registry.
pub(crate) fn purge_version(model: &str, version: &str) {
    for outcome in [RequestOutcome::Success, RequestOutcome::Fail] {
        let _ = REQUEST_OUTCOME_DURATION.remove_label_values(&[model, version, outcome.as_str()]);
    }
    let _ = LAST_INFERENCE_MS.remove_label_values(&[model, version]);
}

/// Read (sample_count, sample_sum) without instantiating a missing series —
/// stats reads must not fabricate empty families in `/metrics`.
fn histogram_totals(hist: &HistogramVec, labels: &[&str]) -> (u64, f64) {
    hist.get_metric_with_label_values(labels)
        .map(|h| (h.get_sample_count(), h.get_sample_sum()))
        .unwrap_or((0, 0.0))
}

/// (count, cumulative seconds) of one outcome series; (0, 0.0) when unseen.
#[must_use]
pub fn outcome_totals(model: &str, version: &str, outcome: RequestOutcome) -> (u64, f64) {
    histogram_totals(
        &REQUEST_OUTCOME_DURATION,
        &[model, version, outcome.as_str()],
    )
}

/// (count, cumulative seconds) of the queue-wait series; (0, 0.0) when unseen.
#[must_use]
pub fn queue_wait_totals(model: &str, version: &str) -> (u64, f64) {
    histogram_totals(&QUEUE_WAIT_SECONDS, &[model, version])
}

/// (count, cumulative seconds) of the worker round-trip series (per
/// attempt); (0, 0.0) when unseen.
#[must_use]
pub fn inference_duration_totals(model: &str, version: &str) -> (u64, f64) {
    histogram_totals(&INFERENCE_DURATION, &[model, version])
}

/// Executed batch count (the batch-size histogram's sample count); 0 when unseen.
#[must_use]
pub fn execution_count(model: &str, version: &str) -> u64 {
    histogram_totals(&BATCH_SIZE, &[model, version]).0
}

/// Epoch milliseconds of the most recent request end; `None` when no
/// request has ended for this version (the gauge series does not exist).
#[must_use]
pub fn last_inference_epoch_millis(model: &str, version: &str) -> Option<u64> {
    LAST_INFERENCE_MS
        .get_metric_with_label_values(&[model, version])
        .ok()
        .map(|g| g.get())
        .filter(|v| *v > 0.0)
        .map(|v| v as u64)
}

/// Seconds → nanoseconds for the admin stats blocks. Saturating and
/// total: negative, NaN, and non-finite inputs collapse to 0 / `u64::MAX`
/// instead of producing a negative duration or a conversion panic, and the
/// f64→u64 cast itself saturates (Rust semantics) so an absurd sum clamps
/// at `u64::MAX`.
#[must_use]
pub fn secs_to_ns_saturating(secs: f64) -> u64 {
    if secs.is_nan() || secs <= 0.0 {
        return 0;
    }
    let ns = secs * 1_000_000_000.0;
    if !ns.is_finite() || ns >= u64::MAX as f64 {
        u64::MAX
    } else {
        ns as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_family_maps_to_the_closed_outcome_enum() {
        assert_eq!(
            outcome_for_status_family("2xx"),
            Some(RequestOutcome::Success)
        );
        assert_eq!(
            outcome_for_status_family("3xx"),
            Some(RequestOutcome::Success)
        );
        assert_eq!(outcome_for_status_family("4xx"), Some(RequestOutcome::Fail));
        assert_eq!(outcome_for_status_family("5xx"), Some(RequestOutcome::Fail));
        // Anything outside the HTTP family set records no outcome — the
        // label set must stay the closed two-value enum.
        assert_eq!(outcome_for_status_family("1xx"), None);
        assert_eq!(outcome_for_status_family(""), None);
        assert_eq!(outcome_for_status_family("success"), None);
    }

    #[test]
    fn record_request_end_observes_outcome_and_stamps_last_inference() {
        let _ = crate::metrics::prometheus::register_metrics();
        let (model, version) = ("rs_outcome_m", "1");
        let before = outcome_totals(model, version, RequestOutcome::Success);
        crate::metrics::prometheus::record_request_end(model, version, "2xx", 0.040);
        let after = outcome_totals(model, version, RequestOutcome::Success);
        assert_eq!(after.0, before.0 + 1, "2xx must observe one success sample");
        assert!(
            after.1 >= before.1 + 0.040,
            "the success sum accumulates the observed duration"
        );

        crate::metrics::prometheus::record_request_end(model, version, "5xx", 0.010);
        let fail = outcome_totals(model, version, RequestOutcome::Fail);
        assert_eq!(fail.0, 1, "5xx must observe exactly one fail sample");

        let now_ms = now_epoch_millis();
        let last = last_inference_epoch_millis(model, version)
            .expect("last_inference must be stamped at request end");
        assert!(
            last > 0 && last <= now_ms && now_ms - last < 60_000,
            "last_inference must be a recent epoch-ms timestamp, got {last}"
        );
    }

    #[test]
    fn secs_to_ns_conversion_is_saturating_and_total() {
        assert_eq!(secs_to_ns_saturating(0.5), 500_000_000);
        assert_eq!(secs_to_ns_saturating(0.0), 0);
        assert_eq!(secs_to_ns_saturating(-1.0), 0, "negative input clamps to 0");
        assert_eq!(secs_to_ns_saturating(f64::NAN), 0, "NaN clamps to 0");
        assert_eq!(
            secs_to_ns_saturating(f64::INFINITY),
            u64::MAX,
            "infinity saturates at u64::MAX"
        );
        assert_eq!(
            secs_to_ns_saturating(1e300),
            u64::MAX,
            "an absurd sum saturates at u64::MAX instead of wrapping"
        );
    }

    #[test]
    fn purge_version_removes_outcome_and_last_inference_series() {
        let _ = crate::metrics::prometheus::register_metrics();
        let (model, version) = ("rs_purge_m", "7");
        crate::metrics::prometheus::record_request_end(model, version, "2xx", 0.010);
        crate::metrics::prometheus::record_request_end(model, version, "4xx", 0.020);
        assert!(last_inference_epoch_millis(model, version).is_some());
        purge_version(model, version);
        assert_eq!(
            outcome_totals(model, version, RequestOutcome::Success),
            (0, 0.0),
            "success series must be purged on unload"
        );
        assert_eq!(
            outcome_totals(model, version, RequestOutcome::Fail),
            (0, 0.0),
            "fail series must be purged on unload"
        );
        assert_eq!(
            last_inference_epoch_millis(model, version),
            None,
            "last_inference series must be purged on unload"
        );
        // The purge must not leak into /metrics via gather either.
        crate::metrics::prometheus::remove_version_metrics(model, version);
        assert_eq!(outcome_totals(model, version, RequestOutcome::Success).0, 0);
    }

    #[test]
    fn moved_families_keep_their_prometheus_paths() {
        // The queue/inference/batch series moved here from prometheus.rs;
        // the re-export must keep the historical `prometheus::` paths alive.
        let (model, version) = ("rs_moved_m", "1");
        observe_queue_wait(model, version, 0.005);
        observe_inference_duration(model, version, 0.050);
        observe_batch_size(model, version, 4);
        assert_eq!(queue_wait_totals(model, version).0, 1);
        assert_eq!(inference_duration_totals(model, version).0, 1);
        assert_eq!(execution_count(model, version), 1);
        assert_eq!(
            crate::metrics::prometheus::QUEUE_WAIT_SECONDS
                .with_label_values(&[model, version])
                .get_sample_count(),
            1,
            "prometheus::QUEUE_WAIT_SECONDS must be the same family"
        );
    }
}
