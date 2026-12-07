//! Latency aggregation and coordinated-omission correction.
//!
//! Percentiles use numpy's linear interpolation rule (type 7) so the Rust
//! engine produces the same numbers as the Python analyzer. The accumulator
//! keeps each sample's send timestamp alongside its service-time latency so
//! coordinated-omission correction can be reconstructed after the run.

use crate::result::{CoCorrectedLatency, LatencyStats};

/// Exact linear percentile (numpy `method="linear"`) of `values`.
///
/// `p` is a percentage in `0..=100`. The input need not be sorted. An empty
/// slice yields `0.0`.
#[must_use]
pub fn percentile(values: &[f64], p: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    percentile_sorted(&sorted, p)
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    match sorted.len() {
        0 => 0.0,
        1 => sorted[0],
        len => {
            let rank = (len - 1) as f64 * (p / 100.0);
            let lower = rank.floor() as usize;
            let upper = rank.ceil() as usize;
            if lower == upper {
                return sorted[lower];
            }
            let weight = rank - lower as f64;
            sorted[lower] + (sorted[upper] - sorted[lower]) * weight
        }
    }
}

/// One measured request: when it was sent and how long it took.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Sample {
    send_ns: u64,
    latency_ms: f64,
}

/// Accumulates successful request samples and derives summary statistics.
#[derive(Debug, Clone, Default)]
pub struct LatencyAccumulator {
    samples: Vec<Sample>,
}

impl LatencyAccumulator {
    /// Create an empty accumulator.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one successful request.
    pub fn record(&mut self, send_time_ns: u64, latency_ms: f64) {
        self.samples.push(Sample {
            send_ns: send_time_ns,
            latency_ms,
        });
    }

    /// Number of recorded samples.
    #[must_use]
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// Whether no samples have been recorded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Service-time latencies in milliseconds, in recording order.
    #[must_use]
    pub fn latencies(&self) -> Vec<f64> {
        self.samples
            .iter()
            .map(|sample| sample.latency_ms)
            .collect()
    }

    /// Arithmetic mean of the service-time latencies.
    #[must_use]
    pub fn mean(&self) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        let sum: f64 = self.samples.iter().map(|sample| sample.latency_ms).sum();
        sum / self.samples.len() as f64
    }

    /// Sample standard deviation (`n - 1` denominator; `0.0` below two samples).
    #[must_use]
    pub fn stddev(&self) -> f64 {
        let len = self.samples.len();
        if len < 2 {
            return 0.0;
        }
        let mean = self.mean();
        let sum_sq: f64 = self
            .samples
            .iter()
            .map(|sample| {
                let delta = sample.latency_ms - mean;
                delta * delta
            })
            .sum();
        (sum_sq / (len - 1) as f64).sqrt()
    }

    /// Smallest service-time latency.
    #[must_use]
    pub fn min(&self) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        self.samples
            .iter()
            .map(|sample| sample.latency_ms)
            .fold(f64::INFINITY, f64::min)
    }

    /// Largest service-time latency.
    #[must_use]
    pub fn max(&self) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        self.samples
            .iter()
            .map(|sample| sample.latency_ms)
            .fold(f64::NEG_INFINITY, f64::max)
    }

    /// Exact linear percentile of the service-time latencies.
    #[must_use]
    pub fn percentile(&self, p: f64) -> f64 {
        percentile(&self.latencies(), p)
    }

    /// 50th percentile service-time latency.
    #[must_use]
    pub fn p50(&self) -> f64 {
        self.percentile(50.0)
    }

    /// 90th percentile service-time latency.
    #[must_use]
    pub fn p90(&self) -> f64 {
        self.percentile(90.0)
    }

    /// 95th percentile service-time latency.
    #[must_use]
    pub fn p95(&self) -> f64 {
        self.percentile(95.0)
    }

    /// 99th percentile service-time latency.
    #[must_use]
    pub fn p99(&self) -> f64 {
        self.percentile(99.0)
    }

    /// Build the result document's `latency_ms` block.
    #[must_use]
    pub fn latency_stats(&self) -> LatencyStats {
        let mut sorted = self.latencies();
        sorted.sort_by(f64::total_cmp);
        LatencyStats {
            mean: self.mean(),
            stddev: self.stddev(),
            p50: percentile_sorted(&sorted, 50.0),
            p90: percentile_sorted(&sorted, 90.0),
            p95: percentile_sorted(&sorted, 95.0),
            p99: percentile_sorted(&sorted, 99.0),
            min: sorted.first().copied().unwrap_or(0.0),
            max: sorted.last().copied().unwrap_or(0.0),
        }
    }

    /// Coordinated-omission-corrected service latencies in milliseconds.
    ///
    /// Reconstructs an evenly spaced notional send schedule across
    /// `window_seconds` and adds the delay between each request's intended
    /// send time and its actual send time. Falls back to the raw service
    /// latencies when there are fewer than two samples or the window is not
    /// positive, matching the Python analyzer.
    #[must_use]
    pub fn corrected_latencies(&self, window_seconds: f64) -> Vec<f64> {
        if self.samples.len() < 2 || window_seconds.is_nan() || window_seconds <= 0.0 {
            return self.latencies();
        }
        let mut pairs: Vec<(u64, f64)> = self
            .samples
            .iter()
            .map(|sample| (sample.send_ns, sample.latency_ms))
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));

        let first_send = pairs[0].0;
        let interval = window_seconds / pairs.len() as f64;
        pairs
            .iter()
            .enumerate()
            .map(|(index, &(actual_send_ns, service_ms))| {
                // i128 keeps the nanosecond comparison exact for long runs.
                let intended_ns = i128::from(first_send) + (index as f64 * interval * 1e9) as i128;
                let actual_ns = i128::from(actual_send_ns);
                let queue_delay_ms = if actual_ns > intended_ns {
                    (actual_ns - intended_ns) as f64 / 1e6
                } else {
                    0.0
                };
                service_ms + queue_delay_ms
            })
            .collect()
    }

    /// Build the result document's `latency_co_corrected_ms` block.
    #[must_use]
    pub fn co_corrected(&self, window_seconds: f64) -> CoCorrectedLatency {
        let corrected = self.corrected_latencies(window_seconds);
        if corrected.is_empty() {
            return CoCorrectedLatency::default();
        }
        CoCorrectedLatency {
            p50: percentile(&corrected, 50.0),
            p90: percentile(&corrected, 90.0),
            p95: percentile(&corrected, 95.0),
            p99: percentile(&corrected, 99.0),
            max: corrected.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_match_numpy_linear() {
        let values = [10.0, 20.0, 30.0];
        assert_eq!(percentile(&values, 90.0), 28.0);
        assert_eq!(percentile(&values, 95.0), 29.0);
        assert_eq!(percentile(&[], 50.0), 0.0);
        assert_eq!(percentile(&[7.0], 99.0), 7.0);
    }

    #[test]
    fn percentiles_sort_unsorted_input() {
        assert_eq!(percentile(&[30.0, 10.0, 20.0], 50.0), 20.0);
    }

    #[test]
    fn accumulator_summary_matches_python() {
        let mut acc = LatencyAccumulator::new();
        acc.record(0, 10.0);
        acc.record(1, 20.0);
        acc.record(2, 30.0);

        assert_eq!(acc.len(), 3);
        assert_eq!(acc.mean(), 20.0);
        assert_eq!(acc.stddev(), 10.0);
        assert_eq!(acc.min(), 10.0);
        assert_eq!(acc.max(), 30.0);
        assert_eq!(acc.p50(), 20.0);
        assert_eq!(acc.p90(), 28.0);
        assert_eq!(acc.p95(), 29.0);
    }

    #[test]
    fn stddev_is_zero_below_two_samples() {
        let mut acc = LatencyAccumulator::new();
        acc.record(0, 12.0);
        assert_eq!(acc.stddev(), 0.0);
        assert_eq!(LatencyAccumulator::new().mean(), 0.0);
        assert_eq!(
            LatencyAccumulator::new().latency_stats(),
            LatencyStats::default()
        );
    }

    #[test]
    fn corrected_equals_service_for_uniform_sends() {
        let mut acc = LatencyAccumulator::new();
        for send_ns in [0, 100_000_000, 200_000_000, 300_000_000] {
            acc.record(send_ns, 10.0);
        }

        let corrected = acc.corrected_latencies(0.3);
        assert_close(&corrected, &[10.0, 35.0, 60.0, 85.0]);
    }

    #[test]
    fn corrected_captures_burst_pause() {
        let mut acc = LatencyAccumulator::new();
        acc.record(0, 10.0);
        acc.record(210_000_000, 10.0);
        acc.record(221_000_000, 10.0);

        let corrected = acc.corrected_latencies(0.3);
        assert_close(&corrected, &[10.0, 120.0, 31.0]);
        assert!(acc.co_corrected(0.3).p99 > 50.0);
        assert!(acc.p99() < 20.0);
    }

    fn assert_close(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len());
        for (value, expected) in actual.iter().zip(expected) {
            assert!(
                (value - expected).abs() < 0.001,
                "corrected latency {value} is not within 0.001ms of {expected}"
            );
        }
    }

    #[test]
    fn corrected_falls_back_without_a_window() {
        let mut acc = LatencyAccumulator::new();
        acc.record(0, 5.0);
        acc.record(1, 10.0);
        acc.record(2, 15.0);

        assert_eq!(acc.corrected_latencies(0.0), vec![5.0, 10.0, 15.0]);
    }
}
