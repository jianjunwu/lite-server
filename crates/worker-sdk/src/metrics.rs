//! Runtime-owned metric registration.
//!
//! The SDK has no global registry: specs registered during `setup` are sent in
//! the handshake, and values are reported through this cloneable handle on the
//! response's piggyback channel.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Bound on the accelerator buffer's unique (device, accel) pairs, mirroring
/// the core's `MAX_ACCELERATOR_DEVICES` and the Python worker's
/// `_MAX_ACCELERATOR_DEVICES`: the key strings are model-code-controlled, so
/// without a cap a buggy model grows per-worker memory without bound between
/// responses.
pub const MAX_ACCELERATOR_DEVICES: usize = 64;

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

/// Handle minted by [`MetricsHandle::register_metric`].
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
    /// Latest exact input token count; `None` means the model did not report
    /// it, which must survive to the wire as absent.
    input_tokens: Option<u64>,
    /// Accumulated exact output token count; the latest report adds to it, so
    /// a streaming model can report per chunk and the Done frame carries the
    /// total. `None` means nothing was reported.
    output_tokens: Option<u64>,
    /// Latest model-reported KV-cache utilization in [0, 1].
    kv_cache_utilization: Option<f32>,
    /// Latest reading per (device, accel); a `BTreeMap` so the wire order is
    /// deterministic regardless of report order.
    accelerator: BTreeMap<(String, String), AcceleratorReading>,
}

/// Snapshot handed to the runtime when it assembles a response frame.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricsSnapshot {
    pub gauges: Vec<(u32, f64)>,
    pub counters: Vec<(u32, f64)>,
    pub histograms: Vec<(u32, f64)>,
    pub tokens_generated: u64,
    /// Exact input token count, when the model reported it.
    pub input_tokens: Option<u64>,
    /// Exact output token count, when the model reported it.
    pub output_tokens: Option<u64>,
    /// Model-reported KV-cache utilization in [0, 1], when reported.
    pub kv_cache_utilization: Option<f32>,
    /// Latest reading per (device, accel), in deterministic (device, accel)
    /// order.
    pub accelerator: Vec<AcceleratorReading>,
}

impl MetricsSnapshot {
    pub fn is_empty(&self) -> bool {
        self.gauges.is_empty()
            && self.counters.is_empty()
            && self.histograms.is_empty()
            && self.tokens_generated == 0
            && self.input_tokens.is_none()
            && self.output_tokens.is_none()
            && self.kv_cache_utilization.is_none()
            && self.accelerator.is_empty()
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
    pub fn register_metric(&self, name: &str, kind: MetricKind) -> MetricId {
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
    pub fn report_metric(&self, id: MetricId, value: f64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = state.values.get_mut(id.index) {
            *slot = Some(value);
        }
    }

    pub fn report_tokens(&self, count: u64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.tokens += count;
    }

    /// Report exact token usage for the current request, mirroring Python.
    ///
    /// `input_tokens` keeps the latest value (models report it once per
    /// request); `output_tokens` accumulates, so per-chunk reports add up to
    /// the stream total. `None` leaves the slot unchanged, and absence is
    /// preserved on the wire as "not reported" rather than a fabricated zero.
    pub fn report_token_usage(&self, input_tokens: Option<u64>, output_tokens: Option<u64>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(input) = input_tokens {
            state.input_tokens = Some(input);
        }
        if let Some(output) = output_tokens {
            let total = state.output_tokens.unwrap_or(0).saturating_add(output);
            state.output_tokens = Some(total);
        }
    }

    /// Report the latest KV-cache utilization, clamped to [0, 1].
    ///
    /// Device-scoped like accelerator readings: the latest value rides the
    /// next response's metrics and is drained then. `None` and NaN are
    /// ignored.
    pub fn report_kv_cache_utilization(&self, utilization: Option<f32>) {
        let Some(value) = utilization else {
            return;
        };
        if value.is_nan() {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.kv_cache_utilization = Some(value.clamp(0.0, 1.0));
    }

    /// Buffer the latest reading for its (device, accel) pair; the reading
    /// rides the next response's metrics. New pairs beyond
    /// [`MAX_ACCELERATOR_DEVICES`] are dropped (Python parity), while an
    /// already-buffered pair can always be refreshed.
    pub fn report_accelerator_metrics(&self, reading: AcceleratorReading) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let key = (reading.device.clone(), reading.accel.clone());
        if !state.accelerator.contains_key(&key)
            && state.accelerator.len() >= MAX_ACCELERATOR_DEVICES
        {
            return;
        }
        state.accelerator.insert(key, reading);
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
            input_tokens: state.input_tokens.take(),
            output_tokens: state.output_tokens.take(),
            kv_cache_utilization: state.kv_cache_utilization.take(),
            accelerator: std::mem::take(&mut state.accelerator)
                .into_values()
                .collect(),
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
        let id = clone.register_metric("tokens", MetricKind::Counter);
        assert_eq!(id.ordinal, 0);
        assert_eq!(
            metrics.specs(),
            vec![("tokens".to_string(), "counter".to_string())]
        );

        clone.report_metric(id, 3.0);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.counters, vec![(0, 3.0)]);
        assert!(!snapshot.is_empty());
        assert!(metrics.snapshot().is_empty(), "values are consumed");
    }

    #[test]
    fn ordinals_are_per_kind() {
        let metrics = MetricsHandle::new();
        let gauge = metrics.register_metric("queue", MetricKind::Gauge);
        let counter = metrics.register_metric("hits", MetricKind::Counter);
        let counter2 = metrics.register_metric("misses", MetricKind::Counter);
        assert_eq!(gauge.ordinal, 0);
        assert_eq!(counter.ordinal, 0);
        assert_eq!(counter2.ordinal, 1);

        metrics.report_metric(gauge, 2.0);
        metrics.report_metric(counter2, 7.0);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.gauges, vec![(0, 2.0)]);
        assert_eq!(snapshot.counters, vec![(1, 7.0)]);
    }

    #[test]
    fn tokens_and_accelerator_piggyback() {
        let metrics = MetricsHandle::new();
        metrics.report_tokens(5);
        metrics.report_accelerator_metrics(AcceleratorReading {
            device: "0".to_string(),
            accel: "cpu".to_string(),
            ..AcceleratorReading::default()
        });
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.tokens_generated, 5);
        assert_eq!(snapshot.accelerator.len(), 1);
        assert_eq!(snapshot.accelerator[0].device, "0");
        let drained = metrics.snapshot();
        assert_eq!(drained.tokens_generated, 0);
        assert!(drained.accelerator.is_empty());
    }

    fn reading(device: &str, accel: &str, utilization: f32) -> AcceleratorReading {
        AcceleratorReading {
            device: device.to_string(),
            accel: accel.to_string(),
            utilization_percent: Some(utilization),
            ..AcceleratorReading::default()
        }
    }

    #[test]
    fn accelerator_keeps_the_latest_reading_per_device_pair() {
        let metrics = MetricsHandle::new();
        metrics.report_accelerator_metrics(reading("0", "cuda", 40.0));
        metrics.report_accelerator_metrics(reading("0", "cuda", 55.0));
        metrics.report_accelerator_metrics(reading("1", "cuda", 10.0));
        // A different accel kind on the same device id is its own pair.
        metrics.report_accelerator_metrics(reading("0", "mlu", 5.0));

        let snapshot = metrics.snapshot();
        let got: Vec<(&str, &str, f32)> = snapshot
            .accelerator
            .iter()
            .map(|r| {
                (
                    r.device.as_str(),
                    r.accel.as_str(),
                    r.utilization_percent.unwrap_or_default(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![("0", "cuda", 55.0), ("0", "mlu", 5.0), ("1", "cuda", 10.0)],
            "latest per (device, accel), emitted in deterministic sorted order"
        );
        assert!(metrics.snapshot().accelerator.is_empty(), "drained");
    }

    #[test]
    fn accelerator_buffer_is_capped_at_max_devices() {
        let metrics = MetricsHandle::new();
        for index in 0..(MAX_ACCELERATOR_DEVICES * 2) {
            metrics.report_accelerator_metrics(reading(&format!("junk-{index}"), "cuda", 1.0));
        }
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.accelerator.len(), MAX_ACCELERATOR_DEVICES);

        // At the cap an existing pair still refreshes; only new pairs drop.
        let metrics = MetricsHandle::new();
        for index in 0..MAX_ACCELERATOR_DEVICES {
            metrics.report_accelerator_metrics(reading(&format!("dev-{index}"), "cuda", 1.0));
        }
        metrics.report_accelerator_metrics(reading("dev-0", "cuda", 99.0));
        metrics.report_accelerator_metrics(reading("dev-new", "cuda", 1.0));
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.accelerator.len(), MAX_ACCELERATOR_DEVICES);
        let dev0 = snapshot
            .accelerator
            .iter()
            .find(|r| r.device == "dev-0")
            .expect("dev-0 retained");
        assert_eq!(dev0.utilization_percent, Some(99.0));
        assert!(snapshot.accelerator.iter().all(|r| r.device != "dev-new"));
    }

    #[test]
    fn exact_token_usage_keeps_input_latest_accumulates_output_and_drains() {
        let metrics = MetricsHandle::new();
        assert!(metrics.snapshot().is_empty());

        metrics.report_token_usage(Some(7), Some(11));
        metrics.report_token_usage(None, Some(4)); // output accumulates
        metrics.report_token_usage(Some(9), None); // input keeps latest

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.input_tokens, Some(9));
        assert_eq!(snapshot.output_tokens, Some(15));
        assert!(
            !snapshot.is_empty(),
            "token usage makes the snapshot non-empty"
        );

        let drained = metrics.snapshot();
        assert_eq!(drained.input_tokens, None);
        assert_eq!(drained.output_tokens, None);
        assert!(drained.is_empty(), "token usage is drained per snapshot");
    }

    #[test]
    fn zero_output_tokens_is_presence_not_absence() {
        let metrics = MetricsHandle::new();
        metrics.report_token_usage(None, Some(0));

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.output_tokens, Some(0));
        assert!(!snapshot.is_empty(), "a reported zero is still reported");
    }

    #[test]
    fn kv_cache_utilization_is_clamped_and_none_or_nan_is_ignored() {
        let metrics = MetricsHandle::new();
        metrics.report_kv_cache_utilization(Some(1.5));
        assert_eq!(metrics.snapshot().kv_cache_utilization, Some(1.0));

        metrics.report_kv_cache_utilization(Some(-0.25));
        assert_eq!(metrics.snapshot().kv_cache_utilization, Some(0.0));

        metrics.report_kv_cache_utilization(None);
        metrics.report_kv_cache_utilization(Some(f32::NAN));
        assert!(metrics.snapshot().is_empty());
    }

    #[test]
    fn kv_cache_utilization_is_latest_value_and_drains() {
        let metrics = MetricsHandle::new();
        metrics.report_kv_cache_utilization(Some(0.25));
        metrics.report_kv_cache_utilization(Some(0.75));

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.kv_cache_utilization, Some(0.75));
        assert_eq!(metrics.snapshot().kv_cache_utilization, None);
    }
}
