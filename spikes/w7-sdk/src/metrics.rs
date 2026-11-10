//! Runtime-owned metric registration.
//!
//! The SDK has no global registry: specs registered during `setup` are sent in
//! the handshake and values are reported through this cloneable handle.

use std::sync::{Arc, Mutex};

/// Kernel of a worker-declared custom metric.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

/// Handle minted by `register`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetricId(pub u64);

/// Accelerator reading projected onto the metrics channel.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AcceleratorReading {
    pub utilization: f64,
    pub memory_used_bytes: u64,
}

#[derive(Debug, Default)]
struct MetricsState {
    next_id: u64,
    specs: Vec<(String, MetricKind)>,
    tokens: u64,
    accelerator_reports: u64,
}

/// Cloneable handle available in setup, request, batch, route, change, and
/// teardown contexts.
#[derive(Clone, Debug, Default)]
pub struct MetricsHandle {
    state: Arc<Mutex<MetricsState>>,
}

impl MetricsHandle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, name: &str, kind: MetricKind) -> MetricId {
        let mut state = self.state.lock().expect("metrics state poisoned");
        state.next_id += 1;
        state.specs.push((name.to_string(), kind));
        MetricId(state.next_id)
    }

    pub fn report(&self, _id: MetricId, _value: f64) {}

    pub fn flush(&self) {}

    pub fn report_tokens(&self, count: u64) {
        let mut state = self.state.lock().expect("metrics state poisoned");
        state.tokens += count;
    }

    pub fn report_accelerator(&self, _reading: AcceleratorReading) {
        let mut state = self.state.lock().expect("metrics state poisoned");
        state.accelerator_reports += 1;
    }

    /// Snapshot of specs registered so far; the handshake serializes this.
    pub fn specs(&self) -> Vec<(String, MetricKind)> {
        self.state
            .lock()
            .expect("metrics state poisoned")
            .specs
            .clone()
    }

    pub fn reported_tokens(&self) -> u64 {
        self.state.lock().expect("metrics state poisoned").tokens
    }

    pub fn accelerator_reports(&self) -> u64 {
        self.state
            .lock()
            .expect("metrics state poisoned")
            .accelerator_reports
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_is_shared_across_clones() {
        let metrics = MetricsHandle::new();
        let clone = metrics.clone();
        let id = clone.register("tokens", MetricKind::Counter);
        assert_eq!(id, MetricId(1));
        assert_eq!(
            metrics.specs(),
            vec![("tokens".to_string(), MetricKind::Counter)]
        );

        clone.report_tokens(3);
        clone.report_accelerator(AcceleratorReading::default());
        assert_eq!(metrics.reported_tokens(), 3);
        assert_eq!(metrics.accelerator_reports(), 1);
    }
}
