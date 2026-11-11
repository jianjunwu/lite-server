//! Runtime-owned metric registration.
//!
//! The SDK has no global registry: specs registered during `setup` are sent in
//! the handshake, and values are reported through this cloneable handle on the
//! response's piggyback channel.

use std::sync::{Arc, Mutex};

/// Kernel of a worker-declared custom metric.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

impl MetricKind {
    pub const fn wire_type(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

/// Handle minted by [`MetricsHandle::register`].
///
/// `ordinal` is the per-kind position the core uses to resolve the metric
/// family (matching Python's `register_metric` numbering); `index` is the
/// internal slot for the latest value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetricId {
    index: usize,
    pub kind: MetricKind,
    pub ordinal: u32,
}

/// Accelerator reading reported on the response's metrics channel.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AcceleratorReading {
    pub device: String,
    pub accel: String,
    pub utilization_percent: Option<f32>,
    pub memory_used_bytes: Option<f64>,
    pub memory_total_bytes: Option<f64>,
    pub temperature_celsius: Option<f32>,
}

#[derive(Debug, Default)]
struct MetricsState {
    specs: Vec<(String, MetricKind)>,
    values: Vec<Option<f64>>,
    tokens: u64,
    accelerator: Option<AcceleratorReading>,
}

/// Snapshot handed to the runtime when it assembles a response frame.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricsSnapshot {
    pub gauges: Vec<(u32, f64)>,
    pub counters: Vec<(u32, f64)>,
    pub histograms: Vec<(u32, f64)>,
    pub tokens_generated: u64,
    pub accelerator: Option<AcceleratorReading>,
}

impl MetricsSnapshot {
    pub fn is_empty(&self) -> bool {
        self.gauges.is_empty()
            && self.counters.is_empty()
            && self.histograms.is_empty()
            && self.tokens_generated == 0
            && self.accelerator.is_none()
    }
}

/// Cloneable handle available in setup, request, batch, route, change, and
/// teardown contexts.
#[derive(Clone, Debug, Default)]
pub struct MetricsHandle {
    state: Arc<Mutex<MetricsState>>,
}

impl MetricsHandle {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn register(&self, name: &str, kind: MetricKind) -> MetricId {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let ordinal = state.specs.iter().filter(|(_, k)| *k == kind).count() as u32;
        let index = state.specs.len();
        state.specs.push((name.to_string(), kind));
        state.values.push(None);
        MetricId {
            index,
            kind,
            ordinal,
        }
    }

    /// Record the latest value for a metric. `None` means "not reported in
    /// this response"; the runtime only emits slots that were set.
    pub fn report(&self, id: MetricId, value: f64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = state.values.get_mut(id.index) {
            *slot = Some(value);
        }
    }

    pub fn report_tokens(&self, count: u64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.tokens += count;
    }

    pub fn report_accelerator(&self, reading: AcceleratorReading) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.accelerator = Some(reading);
    }

    /// Declared specs, in registration order; the handshake serializes these.
    #[must_use]
    pub fn specs(&self) -> Vec<(String, String)> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .specs
            .iter()
            .map(|(name, kind)| (name.clone(), kind.wire_type().to_string()))
            .collect()
    }

    /// Take the values reported since the last call.
    ///
    /// Tokens are cumulative between handshakes; callers report deltas, and
    /// `report_tokens` adds them.
    #[must_use]
    pub fn snapshot(&self) -> MetricsSnapshot {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut snapshot = MetricsSnapshot {
            tokens_generated: 0,
            accelerator: state.accelerator.take(),
            ..MetricsSnapshot::default()
        };
        // Wire ids are per-kind ordinals over the declared specs, not the
        // position within this response; the core maps them by that ordinal.
        let mut next_ordinal = [0u32; 3];
        for index in 0..state.specs.len() {
            let kind = state.specs[index].1;
            let slot = match kind {
                MetricKind::Gauge => 0,
                MetricKind::Counter => 1,
                MetricKind::Histogram => 2,
            };
            let ordinal = next_ordinal[slot];
            next_ordinal[slot] += 1;
            let Some(value) = state.values[index].take() else {
                continue;
            };
            match kind {
                MetricKind::Gauge => snapshot.gauges.push((ordinal, value)),
                MetricKind::Counter => snapshot.counters.push((ordinal, value)),
                MetricKind::Histogram => snapshot.histograms.push((ordinal, value)),
            }
        }
        std::mem::swap(&mut snapshot.tokens_generated, &mut state.tokens);
        snapshot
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
        assert_eq!(id.ordinal, 0);
        assert_eq!(
            metrics.specs(),
            vec![("tokens".to_string(), "counter".to_string())]
        );

        clone.report(id, 3.0);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.counters, vec![(0, 3.0)]);
        assert!(!snapshot.is_empty());
        assert!(metrics.snapshot().is_empty(), "values are consumed");
    }

    #[test]
    fn ordinals_are_per_kind() {
        let metrics = MetricsHandle::new();
        let gauge = metrics.register("queue", MetricKind::Gauge);
        let counter = metrics.register("hits", MetricKind::Counter);
        let counter2 = metrics.register("misses", MetricKind::Counter);
        assert_eq!(gauge.ordinal, 0);
        assert_eq!(counter.ordinal, 0);
        assert_eq!(counter2.ordinal, 1);

        metrics.report(gauge, 2.0);
        metrics.report(counter2, 7.0);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.gauges, vec![(0, 2.0)]);
        assert_eq!(snapshot.counters, vec![(1, 7.0)]);
    }

    #[test]
    fn tokens_and_accelerator_piggyback() {
        let metrics = MetricsHandle::new();
        metrics.report_tokens(5);
        metrics.report_accelerator(AcceleratorReading {
            device: "0".to_string(),
            accel: "cpu".to_string(),
            ..AcceleratorReading::default()
        });
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.tokens_generated, 5);
        assert_eq!(snapshot.accelerator.unwrap().device, "0");
        assert_eq!(metrics.snapshot().tokens_generated, 0);
    }
}
