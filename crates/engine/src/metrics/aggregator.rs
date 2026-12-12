use dashmap::DashMap;
use lazy_static::lazy_static;
use prometheus::{CounterVec, GaugeVec};
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

pub use super::alerts::{Alert, AlertEngine, AlertThresholds};

// Max data points per model timeline (ring buffer capacity):
// these are the DEFAULTS; runtime values come from `metrics.*` config via
// `TimelineAggregator::configure`.
const MAX_TIMELINE_POINTS: usize = 30;
const SAMPLE_INTERVAL_SECS: f64 = 10.0;
const P99_WINDOW_MAX_SAMPLES: usize = 1000;

// ---------------------------------------------------------------------------
// Timeline
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize)]
pub struct TimelineEntry {
    pub timestamp: f64,
    pub qps: f64,
    pub p99_ms: f64,
    pub queue_depth: i64,
    pub active_workers: i64,
    /// Active streaming connections (STREAMING_CONNECTIONS summed across
    /// protocols; zero when streaming_metrics is off, inheriting that gate).
    pub active_streams: i64,
    // ===== Fields sampled from the existing Prometheus registry (zero
    // new recording points — no new labels, no new
    // hot-path instrumentation). Older instances omit them entirely; the UI
    // treats absent fields as "instance version not supported".
    /// Accepted but unfinished requests (IN_FLIGHT_REQUESTS gauge).
    pub in_flight: i64,
    /// Max concurrent in-flight batches across workers (WORKER_SATURATION).
    pub worker_saturation: f64,
    /// Bucket-interpolated p99 of STREAMING_TTFT across protocols. Process-
    /// lifetime histogram (not a sliding window like p99_ms); 0 without
    /// streaming traffic.
    pub ttft_p99_ms: f64,
    /// Same derivation as ttft_p99_ms, from STREAMING_TBT.
    pub tbt_p99_ms: f64,
    /// STREAM_OUTPUT_BYTES_TOTAL summed across stream_kind, rated over the
    /// sample window (same delta pattern as qps).
    pub stream_bytes_per_s: f64,
    /// lite_server_tokens_generated_total rate; null until the model reports
    /// tokens via the worker callback channel.
    pub tokens_per_s: Option<f64>,
    /// RSS summed over the version's live workers, in MiB
    /// (WORKERS_RSS_BYTES / 2^20).
    pub rss_mb: f64,
    /// Process-wide CPU usage (PROCESS_CPU_SECONDS_TOTAL delta / wall delta).
    /// Cumulative across cores, so values may exceed 100.
    pub cpu_percent: f64,
    /// RETRIES_TOTAL rate over the sample window.
    pub retries_per_s: f64,
    /// WORKER_EJECTIONS_TOTAL rate over the sample window.
    pub ejections_per_s: f64,
    /// REQUESTS_TOTAL{status=4xx|5xx} rate over the sample window.
    pub errors_per_s: f64,
    /// STREAM_ERRORS_TOTAL rate summed across `stream_kind` and `kind`.
    pub stream_errors_per_s: f64,
    /// MODEL_WARMUP_TOTAL{status=failure|timeout} rate over the sample
    /// window.
    pub warmup_failures_per_s: f64,
    /// MODEL_LOAD_TOTAL{action=load,status=fail} rate over the sample window.
    pub load_failures_per_s: f64,
    /// WORKER_RESPAWN_FAILURES_TOTAL rate summed across `reason`.
    pub respawn_failures_per_s: f64,
}

/// Last-seen counter values per key, the rate baselines for the counter-
/// derived timeline fields. QPS keeps its own last_counts/last_check pair
/// (pre-existing).
#[derive(Clone, Copy, Default)]
struct CounterBaseline {
    stream_bytes: f64,
    /// None until the model's token counter series exists.
    tokens: Option<f64>,
    retries: f64,
    ejections: f64,
    errors: f64,
    stream_errors: f64,
    warmup_failures: f64,
    load_failures: f64,
    respawn_failures: f64,
}

/// Counter-derived rates for one timeline entry (one struct instead of a
/// nine-element tuple at the call site).
struct CounterRates {
    stream_bytes_per_s: f64,
    tokens_per_s: Option<f64>,
    retries_per_s: f64,
    ejections_per_s: f64,
    errors_per_s: f64,
    stream_errors_per_s: f64,
    warmup_failures_per_s: f64,
    load_failures_per_s: f64,
    respawn_failures_per_s: f64,
}

/// Tick-level sampling context: the per-tick work — sysinfo refresh,
/// registry gather, process-wide CPU rate — done ONCE and shared by every key
/// sampled in the tick. cpu_percent is process-scoped, so all keys of a tick
/// must see the same value; per-key computation gave the 2nd+ key a few-ms
/// rate window (noise spikes) and repeated the refresh/gather per key.
struct TickContext {
    families: Vec<prometheus::proto::MetricFamily>,
    cpu_percent: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct TimelineSnapshot {
    pub model: String,
    pub version: String,
    pub entries: Vec<TimelineEntry>,
}

/// Per-key latency sample window: (recorded_at_secs, duration_secs) pairs —
/// the timestamp feeds the optional age bound.
type LatencySamples = DashMap<(String, String), std::sync::Mutex<VecDeque<(f64, f64)>>>;

/// Hard cap on distinct (model, version) latency-sample keys. Unknown-
/// model request paths (404/401/429/stream-reject) create keys that the
/// loaded-model unload path (`remove`) never reaps; without a cap a client
/// enumerating model names grows the map linearly. 1024 keys x <=1000 samples
/// x 16B bounds the map at ~16MB — far above any real active version count.
pub(crate) const MAX_LATENCY_KEYS: usize = 1024;

pub struct TimelineAggregator {
    /// (model, version) key -> ring buffer of entries. Structured key: both
    /// model and version may contain `_` (validation.rs), so any string
    /// separator would make the key un-splittable.
    data: Mutex<HashMap<(String, String), VecDeque<TimelineEntry>>>,
    /// Last sample timestamp per key
    last_sample: Mutex<HashMap<(String, String), f64>>,
    /// Latency samples per key — DashMap shards eliminate cross-key contention.
    latency_samples: LatencySamples,
    /// Last request count per key (for QPS delta)
    last_counts: Mutex<HashMap<(String, String), f64>>,
    /// Last check timestamp per key (for QPS delta)
    last_check: Mutex<HashMap<(String, String), f64>>,
    /// Rate baselines for the counter-derived fields (reaped on unload).
    last_counters: Mutex<HashMap<(String, String), CounterBaseline>>,
    /// Process-wide CPU baseline — (cpu_seconds, wall_secs). Global, not
    /// per key: the CPU counter is process-scoped.
    last_cpu: Mutex<Option<(f64, f64)>>,
    /// Runtime knobs (atomic: record_latency is on the request hot path).
    max_points: std::sync::atomic::AtomicUsize,
    sample_interval_secs: std::sync::atomic::AtomicU64,
    p99_max_samples: std::sync::atomic::AtomicUsize,
    /// f64 bits; 0.0 = age bound off.
    p99_max_age_secs: std::sync::atomic::AtomicU64,
    /// One-shot flag so the key-cap drop logs exactly one warning.
    latency_cap_warned: std::sync::atomic::AtomicBool,
}

impl Default for TimelineAggregator {
    fn default() -> Self {
        Self::new()
    }
}

impl TimelineAggregator {
    pub fn new() -> Self {
        Self {
            data: Mutex::new(HashMap::new()),
            last_sample: Mutex::new(HashMap::new()),
            latency_samples: DashMap::new(),
            last_counts: Mutex::new(HashMap::new()),
            last_check: Mutex::new(HashMap::new()),
            last_counters: Mutex::new(HashMap::new()),
            last_cpu: Mutex::new(None),
            max_points: std::sync::atomic::AtomicUsize::new(MAX_TIMELINE_POINTS),
            sample_interval_secs: std::sync::atomic::AtomicU64::new(SAMPLE_INTERVAL_SECS as u64),
            p99_max_samples: std::sync::atomic::AtomicUsize::new(P99_WINDOW_MAX_SAMPLES),
            p99_max_age_secs: std::sync::atomic::AtomicU64::new(0),
            latency_cap_warned: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Apply `metrics.*` window config (called once at server
    /// startup; the TIMELINE singleton predates config load, so the knobs are
    /// runtime-set atomics rather than constructor params).
    pub fn configure(
        &self,
        max_points: usize,
        sample_interval_secs: u64,
        p99_max_samples: usize,
        p99_max_age_secs: f64,
    ) {
        use std::sync::atomic::Ordering::Relaxed;
        self.max_points.store(max_points, Relaxed);
        self.sample_interval_secs
            .store(sample_interval_secs, Relaxed);
        self.p99_max_samples.store(p99_max_samples, Relaxed);
        self.p99_max_age_secs
            .store(p99_max_age_secs.to_bits(), Relaxed);
    }

    fn p99_max_age(&self) -> f64 {
        f64::from_bits(
            self.p99_max_age_secs
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Retention window covered by the ring buffer, in seconds
    /// (max_points x sample_interval). Surfaced as X-Timeline-Coverage so
    /// clients can clamp their selectable time ranges honestly.
    pub fn coverage_secs(&self) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        self.max_points.load(Relaxed) as u64 * self.sample_interval_secs.load(Relaxed)
    }

    /// Configured sampling interval (X-Timeline-Interval).
    pub fn sample_interval_secs(&self) -> u64 {
        self.sample_interval_secs
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Record a latency sample from request handling. Lock-free across keys; per-key mutex is held briefly.
    pub fn record_latency(&self, model: &str, version: &str, duration_secs: f64) {
        use std::sync::atomic::Ordering::Relaxed;
        let now = now_secs();
        let max_samples = self.p99_max_samples.load(Relaxed);
        let max_age = self.p99_max_age();
        let key = (model.to_string(), version.to_string());
        // Fast path checks key existence (single-shard read, same cost
        // class as `entry`); only a FIRST-seen key pays the cross-shard len()
        // for the cardinality cap. New keys beyond the cap are dropped —
        // unknown-model requests must not grow the map without bound.
        if !self.latency_samples.contains_key(&key)
            && self.latency_samples.len() >= MAX_LATENCY_KEYS
        {
            if !self.latency_cap_warned.swap(true, Relaxed) {
                tracing::warn!(
                    cap = MAX_LATENCY_KEYS,
                    "latency sample key cap reached; dropping samples for new (model, version) keys"
                );
            }
            return;
        }
        let entry = self.latency_samples.entry(key).or_insert_with(|| {
            std::sync::Mutex::new(VecDeque::with_capacity(max_samples.min(1024)))
        });
        // A poisoned sample buffer still holds valid samples; metrics must not
        // bring down the request path.
        let mut deque = entry.value().lock().unwrap_or_else(|p| p.into_inner());
        deque.push_back((now, duration_secs));
        // Count bound (configurable; default 1000).
        while deque.len() > max_samples {
            deque.pop_front();
        }
        // Age bound (0 = off) — evict stale front entries.
        if max_age > 0.0 {
            while let Some((ts, _)) = deque.front() {
                if now - ts > max_age {
                    deque.pop_front();
                } else {
                    break;
                }
            }
        }
    }

    /// Tick-level work, once per tick: refresh process/worker memory + CPU
    /// gauges (so rss_mb / cpu_percent are fresh even when no Prometheus
    /// scraper hits /metrics), gather the registry, and advance the
    /// process-wide CPU baseline.
    async fn begin_tick(&self) -> TickContext {
        super::prometheus::refresh_process_metrics();
        let families = super::prometheus::REGISTRY.gather();
        let cpu_percent = {
            let now = now_secs();
            let cpu_secs = super::prometheus::PROCESS_CPU_SECONDS_TOTAL.get();
            let mut last = self.last_cpu.lock().await;
            let pct = match *last {
                Some((prev_cpu, prev_wall)) if cpu_secs >= prev_cpu && now > prev_wall => {
                    round((cpu_secs - prev_cpu) / (now - prev_wall) * 100.0, 1)
                }
                _ => 0.0,
            };
            *last = Some((cpu_secs, now));
            pct
        };
        TickContext {
            families,
            cpu_percent,
        }
    }

    /// Sample current metrics into the timeline. Call periodically (e.g. every 10s).
    pub async fn sample(&self, model: &str, version: &str) {
        let ctx = self.begin_tick().await;
        self.sample_with_ctx(model, version, &ctx).await;
    }

    /// Sample every key of one tick, sharing the tick-level work —
    /// the server sampling loop's entry point.
    pub async fn sample_tick(&self, keys: &[(String, String)]) {
        let ctx = self.begin_tick().await;
        for (model, version) in keys {
            self.sample_with_ctx(model, version, &ctx).await;
        }
    }

    async fn sample_with_ctx(&self, model: &str, version: &str, ctx: &TickContext) {
        let key = (model.to_string(), version.to_string());
        let now = now_secs();

        // Throttle to the configured sample interval (0 = no throttle).
        let interval = self
            .sample_interval_secs
            .load(std::sync::atomic::Ordering::Relaxed);
        {
            let last_map = self.last_sample.lock().await;
            if let Some(ts) = last_map.get(&key) {
                if now - ts < interval as f64 {
                    return;
                }
            }
        }

        // Capture the rate window BEFORE compute_qps advances last_check, so
        // every counter-derived rate below shares one elapsed window.
        let prev_check = { self.last_check.lock().await.get(&key).copied() };
        let elapsed = (now - prev_check.unwrap_or(now)).max(0.001);

        // Compute QPS from request count delta
        let qps = self.compute_qps(&key, model, version, now).await;

        // Compute p99 from latency samples
        let p99_ms = self.compute_p99_ms(&key);

        // Read queue depth and active workers from Prometheus gauges
        let queue_depth = read_gauge(&super::prometheus::QUEUE_DEPTH, &[model, version]);
        let active_workers = read_gauge(&super::prometheus::ACTIVE_WORKERS, &[model, version]);

        // The tick-level gather feeds every family-scan below (streaming
        // connections, TTFT/TBT histograms, stream bytes, tokens).
        let families = &ctx.families;

        // Active streaming connections — summed across protocols (passing a
        // fixed label set to read_gauge panics on cardinality mismatch, so walk
        // the child series and filter).
        let active_streams = read_active_streams(families, model, version);

        let in_flight =
            read_gauge(&super::prometheus::IN_FLIGHT_REQUESTS, &[model, version]) as i64;
        let worker_saturation =
            read_gauge(&super::prometheus::WORKER_SATURATION, &[model, version]);
        let rss_mb = round(
            super::prometheus::WORKERS_RSS_BYTES
                .with_label_values(&[model, version])
                .get() as f64
                / 1_048_576.0,
            1,
        );
        let ttft_p99_ms = histogram_p99_ms(
            families,
            "liteserver_streaming_ttft_seconds",
            model,
            version,
        );
        let tbt_p99_ms =
            histogram_p99_ms(families, "liteserver_streaming_tbt_seconds", model, version);

        let stream_bytes = counter_family_sum(
            families,
            "liteserver_stream_output_bytes_total",
            model,
            version,
        )
        .unwrap_or(0.0);
        let tokens = counter_family_sum(
            families,
            "lite_server_tokens_generated_total",
            model,
            version,
        );
        let retries = read_counter(&super::prometheus::RETRIES_TOTAL, &[model, version]);
        let ejections = read_counter(
            &super::prometheus::WORKER_EJECTIONS_TOTAL,
            &[model, version],
        );
        // Error requests are the 4xx/5xx status families of REQUESTS_TOTAL.
        let errors = read_counter(&super::prometheus::REQUESTS_TOTAL, &[model, version, "4xx"])
            + read_counter(&super::prometheus::REQUESTS_TOTAL, &[model, version, "5xx"]);
        // The remaining families carry extra labels (stream_kind/kind,
        // status, action/reason), so sum every matching series from the
        // gathered families instead of enumerating label combinations.
        let stream_errors = counter_family_sum_filtered(
            families,
            "liteserver_stream_errors_total",
            model,
            version,
            &[],
        )
        .unwrap_or(0.0);
        let warmup_failures = counter_family_sum_filtered(
            families,
            "liteserver_model_warmup_total",
            model,
            version,
            &[("status", &["failure", "timeout"][..])],
        )
        .unwrap_or(0.0);
        let load_failures = counter_family_sum_filtered(
            families,
            "liteserver_model_load_total",
            model,
            version,
            &[("action", &["load"][..]), ("status", &["fail"][..])],
        )
        .unwrap_or(0.0);
        let respawn_failures = counter_family_sum_filtered(
            families,
            "liteserver_worker_respawn_failures_total",
            model,
            version,
            &[],
        )
        .unwrap_or(0.0);

        let rates = {
            let mut last = self.last_counters.lock().await;
            let prev = last.get(&key).copied();
            // First sample after the counter already advanced (model served
            // traffic before the sampler's first tick): baseline on the
            // current values — the same pattern qps (unwrap_or(current)) and
            // tokens use — instead of rating the lifetime counter over the
            // 1ms fallback window.
            let baseline = prev.unwrap_or(CounterBaseline {
                stream_bytes,
                tokens,
                retries,
                ejections,
                errors,
                stream_errors,
                warmup_failures,
                load_failures,
                respawn_failures,
            });
            let rate = |cur: f64, base: f64| round((cur - base).max(0.0) / elapsed, 2);
            let rates = CounterRates {
                stream_bytes_per_s: rate(stream_bytes, baseline.stream_bytes),
                // The rate exists only while the token counter series does;
                // the first sample after it appears is the baseline (0.0).
                tokens_per_s: tokens.map(|t| rate(t, baseline.tokens.unwrap_or(t))),
                retries_per_s: rate(retries, baseline.retries),
                ejections_per_s: rate(ejections, baseline.ejections),
                errors_per_s: rate(errors, baseline.errors),
                stream_errors_per_s: rate(stream_errors, baseline.stream_errors),
                warmup_failures_per_s: rate(warmup_failures, baseline.warmup_failures),
                load_failures_per_s: rate(load_failures, baseline.load_failures),
                respawn_failures_per_s: rate(respawn_failures, baseline.respawn_failures),
            };
            last.insert(
                key.clone(),
                CounterBaseline {
                    stream_bytes,
                    tokens,
                    retries,
                    ejections,
                    errors,
                    stream_errors,
                    warmup_failures,
                    load_failures,
                    respawn_failures,
                },
            );
            rates
        };

        // Process-wide CPU rate computed once per tick (begin_tick) and
        // shared by every key.
        let cpu_percent = ctx.cpu_percent;

        let entry = TimelineEntry {
            timestamp: now,
            qps,
            p99_ms,
            queue_depth: queue_depth as i64,
            active_workers: active_workers as i64,
            active_streams,
            in_flight,
            worker_saturation,
            ttft_p99_ms,
            tbt_p99_ms,
            stream_bytes_per_s: rates.stream_bytes_per_s,
            tokens_per_s: rates.tokens_per_s,
            rss_mb,
            cpu_percent,
            retries_per_s: rates.retries_per_s,
            ejections_per_s: rates.ejections_per_s,
            errors_per_s: rates.errors_per_s,
            stream_errors_per_s: rates.stream_errors_per_s,
            warmup_failures_per_s: rates.warmup_failures_per_s,
            load_failures_per_s: rates.load_failures_per_s,
            respawn_failures_per_s: rates.respawn_failures_per_s,
        };

        {
            let mut data = self.data.lock().await;
            let max_points = self
                .max_points
                .load(std::sync::atomic::Ordering::Relaxed)
                .max(1);
            let deque = data
                .entry(key.clone())
                .or_insert_with(|| VecDeque::with_capacity(max_points));
            while deque.len() >= max_points {
                deque.pop_front();
            }
            deque.push_back(entry);
        }

        {
            let mut last_map = self.last_sample.lock().await;
            last_map.insert(key, now);
        }
    }

    /// Get timeline entries for a specific model version.
    pub async fn get_timeline(&self, model: &str, version: &str) -> Vec<TimelineEntry> {
        let key = (model.to_string(), version.to_string());
        let data = self.data.lock().await;
        data.get(&key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect()
    }

    /// Get all known (model, version) keys.
    pub async fn keys(&self) -> Vec<(String, String)> {
        let data = self.data.lock().await;
        data.keys().cloned().collect()
    }

    /// Drop all per-key state on version unload — the five maps
    /// would otherwise grow without bound across load/unload cycles.
    pub async fn remove(&self, model: &str, version: &str) {
        let key = (model.to_string(), version.to_string());
        self.data.lock().await.remove(&key);
        self.last_sample.lock().await.remove(&key);
        self.latency_samples.remove(&key);
        self.last_counts.lock().await.remove(&key);
        self.last_check.lock().await.remove(&key);
        self.last_counters.lock().await.remove(&key);
    }

    /// Get latest snapshot for every known key.
    pub async fn all_snapshots(&self) -> Vec<TimelineSnapshot> {
        let data = self.data.lock().await;
        data.iter()
            .map(|((model, version), entries)| TimelineSnapshot {
                model: model.clone(),
                version: version.clone(),
                entries: entries.iter().cloned().collect(),
            })
            .collect()
    }

    async fn compute_qps(
        &self,
        key: &(String, String),
        model: &str,
        version: &str,
        now: f64,
    ) -> f64 {
        // Sum request counts across all status families — status_family()
        // (handlers.rs) labels 2xx/3xx/4xx/5xx, and 3xx/4xx requests are real
        // throughput that must count toward QPS.
        let current_count =
            read_counter(&super::prometheus::REQUESTS_TOTAL, &[model, version, "2xx"])
                + read_counter(&super::prometheus::REQUESTS_TOTAL, &[model, version, "3xx"])
                + read_counter(&super::prometheus::REQUESTS_TOTAL, &[model, version, "4xx"])
                + read_counter(&super::prometheus::REQUESTS_TOTAL, &[model, version, "5xx"]);

        let mut last_counts = self.last_counts.lock().await;
        let last_count = last_counts.get(key).copied().unwrap_or(current_count);
        let elapsed = {
            let mut last_check = self.last_check.lock().await;
            let dt = now - last_check.get(key).copied().unwrap_or(now);
            last_check.insert(key.clone(), now);
            dt.max(0.001)
        };

        let qps = (current_count - last_count).max(0.0) / elapsed;
        last_counts.insert(key.clone(), current_count);
        round(qps, 2)
    }

    fn compute_p99_ms(&self, key: &(String, String)) -> f64 {
        let entry = match self.latency_samples.get(key) {
            Some(e) => e,
            None => return 0.0,
        };
        let mut deque = match entry.value().lock() {
            Ok(g) => g,
            Err(_) => return 0.0,
        };
        // Drop expired samples at read time too (low-QPS keys record
        // rarely, so record-time eviction alone would keep them visible).
        let max_age = self.p99_max_age();
        if max_age > 0.0 {
            let now = now_secs();
            while let Some((ts, _)) = deque.front() {
                if now - ts > max_age {
                    deque.pop_front();
                } else {
                    break;
                }
            }
        }
        if deque.len() < 2 {
            return 0.0;
        }
        let mut samples: Vec<f64> = deque
            .iter()
            .map(|(_, v)| *v)
            .filter(|v| !v.is_nan())
            .collect();
        if samples.len() < 2 {
            return 0.0;
        }
        let n = samples.len();
        let p99_idx = ((n as f64 * 0.99) as usize).min(n - 1);
        let (_, p99, _) = samples.select_nth_unstable_by(p99_idx, |a, b| {
            a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)
        });
        round(*p99 * 1000.0, 1)
    }
}

lazy_static! {
    pub static ref TIMELINE: TimelineAggregator = TimelineAggregator::new();
}

// ---------------------------------------------------------------------------
// Version Compare
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize)]
pub struct VersionComparison {
    pub model: String,
    pub versions: Vec<VersionMetrics>,
}

#[derive(Clone, Debug, Serialize)]
pub struct VersionMetrics {
    pub version: String,
    pub avg_qps: f64,
    pub avg_p99_ms: f64,
    pub avg_queue_depth: f64,
    pub avg_active_workers: f64,
    pub sample_count: usize,
}

pub struct VersionComparator;

impl VersionComparator {
    pub async fn compare(timeline: &TimelineAggregator, model: &str) -> Option<VersionComparison> {
        let data = timeline.all_snapshots().await;
        let mut versions: Vec<VersionMetrics> = Vec::new();

        for snap in data {
            if !snap.model.eq(model) {
                continue;
            }
            if snap.entries.is_empty() {
                continue;
            }
            let n = snap.entries.len() as f64;
            let avg_qps = snap.entries.iter().map(|e| e.qps).sum::<f64>() / n;
            let avg_p99 = snap.entries.iter().map(|e| e.p99_ms).sum::<f64>() / n;
            let avg_queue = snap
                .entries
                .iter()
                .map(|e| e.queue_depth as f64)
                .sum::<f64>()
                / n;
            let avg_workers = snap
                .entries
                .iter()
                .map(|e| e.active_workers as f64)
                .sum::<f64>()
                / n;
            versions.push(VersionMetrics {
                version: snap.version,
                avg_qps: round(avg_qps, 2),
                avg_p99_ms: round(avg_p99, 1),
                avg_queue_depth: round(avg_queue, 1),
                avg_active_workers: round(avg_workers, 1),
                sample_count: snap.entries.len(),
            });
        }

        if versions.is_empty() {
            return None;
        }

        Some(VersionComparison {
            model: model.to_string(),
            versions,
        })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub(super) fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn round(v: f64, decimals: i32) -> f64 {
    let multiplier = 10f64.powi(decimals);
    (v * multiplier).round() / multiplier
}

fn read_counter(counter: &CounterVec, labels: &[&str]) -> f64 {
    counter.with_label_values(labels).get()
}

fn read_gauge(gauge: &GaugeVec, labels: &[&str]) -> f64 {
    gauge.with_label_values(labels).get()
}

/// STREAMING_CONNECTIONS summed across protocols (filtered by model/version).
/// The protocol values are not hardcoded, so new protocols keep working
/// (read_gauge's with_label_values requires 3 labels; passing 2 panics on
/// cardinality mismatch).
fn read_active_streams(
    families: &[prometheus::proto::MetricFamily],
    model: &str,
    version: &str,
) -> i64 {
    let Some(family) = families
        .iter()
        .find(|mf| mf.name() == "liteserver_streaming_connections")
    else {
        return 0;
    };
    let mut total = 0.0;
    for m in family.get_metric() {
        if labels_match(m, model, version) {
            total += m.get_gauge().value();
        }
    }
    total as i64
}

fn labels_match(m: &prometheus::proto::Metric, model: &str, version: &str) -> bool {
    let labels = m.get_label();
    labels
        .iter()
        .any(|l| l.name() == "model" && l.value() == model)
        && labels
            .iter()
            .any(|l| l.name() == "version" && l.value() == version)
}

/// Sum a counter family's series for one (model, version) across any
/// extra labels (e.g. stream_kind). Gather-based: with_label_values would
/// need the extra label values and would CREATE zero series on read. None
/// when the family has no series for the key at all (e.g. a model that never
/// reported tokens — the null-vs-zero distinction the UI keys on).
fn counter_family_sum(
    families: &[prometheus::proto::MetricFamily],
    name: &str,
    model: &str,
    version: &str,
) -> Option<f64> {
    let family = families.iter().find(|mf| mf.name() == name)?;
    let mut total = 0.0;
    let mut found = false;
    for m in family.get_metric() {
        if labels_match(m, model, version) {
            total += m.get_counter().value();
            found = true;
        }
    }
    found.then_some(total)
}

/// Sum a counter family's series for one (model, version), requiring every
/// filter label to carry one of the allowed values. An empty filter list sums
/// across whatever extra labels the family carries. None when no series
/// matched at all (the caller maps that to a zero rate).
fn counter_family_sum_filtered(
    families: &[prometheus::proto::MetricFamily],
    name: &str,
    model: &str,
    version: &str,
    filters: &[(&str, &[&str])],
) -> Option<f64> {
    let family = families.iter().find(|mf| mf.name() == name)?;
    let mut total = 0.0;
    let mut found = false;
    'series: for m in family.get_metric() {
        if !labels_match(m, model, version) {
            continue;
        }
        for (label, allowed) in filters {
            let matched = m
                .get_label()
                .iter()
                .any(|l| l.name() == *label && allowed.contains(&l.value()));
            if !matched {
                continue 'series;
            }
        }
        total += m.get_counter().value();
        found = true;
    }
    found.then_some(total)
}

/// Approximate p99 (ms) from a histogram family's Prometheus buckets,
/// merging all series of one (model, version) across extra labels (protocol).
/// Same-layout buckets make cumulative counts additive across series; the
/// quantile is linearly interpolated inside the hit bucket
/// (histogram_quantile-style). Scope note: the histogram is process-lifetime,
/// not a sliding window like compute_p99_ms.
fn histogram_p99_ms(
    families: &[prometheus::proto::MetricFamily],
    name: &str,
    model: &str,
    version: &str,
) -> f64 {
    let Some(family) = families.iter().find(|mf| mf.name() == name) else {
        return 0.0;
    };
    // (upper_bound, merged cumulative count); +Inf buckets are excluded.
    let mut buckets: Vec<(f64, u64)> = Vec::new();
    let mut total: u64 = 0;
    for m in family.get_metric() {
        if !labels_match(m, model, version) {
            continue;
        }
        let h = m.get_histogram();
        total += h.get_sample_count();
        for b in h.get_bucket() {
            let upper = b.upper_bound();
            if upper.is_infinite() {
                continue;
            }
            match buckets.iter_mut().find(|(u, _)| *u == upper) {
                Some((_, cum)) => *cum += b.cumulative_count(),
                None => buckets.push((upper, b.cumulative_count())),
            }
        }
    }
    if total < 2 || buckets.is_empty() {
        return 0.0;
    }
    buckets.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    let rank = 0.99 * total as f64;
    let mut prev_upper = 0.0;
    let mut prev_cum: u64 = 0;
    for (upper, cum) in &buckets {
        if (*cum as f64) >= rank {
            let span = (*cum - prev_cum) as f64;
            let frac = if span > 0.0 {
                ((rank - prev_cum as f64) / span).clamp(0.0, 1.0)
            } else {
                0.0
            };
            return round((prev_upper + (upper - prev_upper) * frac) * 1000.0, 1);
        }
        prev_upper = *upper;
        prev_cum = *cum;
    }
    // Rank above the last finite bucket: report the last finite upper bound.
    round(prev_upper * 1000.0, 1)
}

/// Keep every `step`-th point, anchored at the END so the freshest point
/// always survives (the UI renders "now" from the last entry). step <= 1 is
/// a no-op; the handler rejects step=0 before calling this.
pub fn downsample_entries(entries: Vec<TimelineEntry>, step: usize) -> Vec<TimelineEntry> {
    if step <= 1 || entries.len() <= 1 {
        return entries;
    }
    let keep_from = (entries.len() - 1) % step;
    entries
        .into_iter()
        .enumerate()
        .filter(|(i, _)| i % step == keep_from)
        .map(|(_, e)| e)
        .collect()
}

#[cfg(test)]
mod tests;
