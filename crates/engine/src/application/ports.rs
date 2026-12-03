//! Narrow outbound ports consumed by application code.
//!
//! Adapters live in the composition root; application code depends on these
//! traits so tests can substitute recording fakes.

use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;

use crate::metrics::prometheus;
use liteserver_proto::liteserver as pb;

/// Request and worker metrics emitted by the application layer.
///
/// This trait is sealed: only the engine crate may implement it.
pub trait MetricsSink: crate::sealed::Sealed + Send + Sync {
    fn record_request_end(&self, model: &str, version: &str, status: &str, duration_secs: f64);
    fn record_worker_metrics(&self, model: &str, version: &str, metrics: Option<&pb::Metrics>);
}

/// Production adapter over the process-global Prometheus registry.
#[derive(Debug, Default)]
pub struct PrometheusMetrics;

impl crate::sealed::Sealed for PrometheusMetrics {}

impl MetricsSink for PrometheusMetrics {
    fn record_request_end(&self, model: &str, version: &str, status: &str, duration_secs: f64) {
        prometheus::record_request_end(model, version, status, duration_secs);
    }

    fn record_worker_metrics(&self, model: &str, version: &str, metrics: Option<&pb::Metrics>) {
        prometheus::record_worker_metrics(model, version, metrics);
    }
}

/// Convenience constructor for the production sink.
#[must_use]
pub fn prometheus_metrics() -> Arc<dyn MetricsSink> {
    Arc::new(PrometheusMetrics)
}

/// Recording double for application tests.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct RecordingMetrics {
    pub request_ends: Mutex<Vec<(String, String, String, f64)>>,
    pub worker_metrics: Mutex<usize>,
}

#[cfg(test)]
impl crate::sealed::Sealed for RecordingMetrics {}

#[cfg(test)]
impl MetricsSink for RecordingMetrics {
    fn record_request_end(&self, model: &str, version: &str, status: &str, duration_secs: f64) {
        self.request_ends.lock().unwrap().push((
            model.to_string(),
            version.to_string(),
            status.to_string(),
            duration_secs,
        ));
    }

    fn record_worker_metrics(&self, _model: &str, _version: &str, metrics: Option<&pb::Metrics>) {
        if metrics.is_some() {
            *self.worker_metrics.lock().unwrap() += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_sink_captures_request_end() {
        let sink = RecordingMetrics::default();
        sink.record_request_end("m", "1", "2xx", 0.5);
        let ends = sink.request_ends.lock().unwrap();
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].0, "m");
        assert_eq!(ends[0].2, "2xx");
    }

    #[test]
    fn production_sink_is_shareable() {
        let sink: Arc<dyn MetricsSink> = prometheus_metrics();
        sink.record_request_end("m", "1", "2xx", 0.1);
    }
}
