use super::*;

fn k(model: &str, version: &str) -> (String, String) {
    (model.to_string(), version.to_string())
}

/// After a timeline sample, entry.active_streams reflects the
/// STREAMING_CONNECTIONS gauge summed across protocols (no hardcoded values).
#[tokio::test]
async fn sample_records_active_streams() {
    use crate::metrics::prometheus;
    // read_active_streams goes through REGISTRY.gather — register first
    // (AlreadyReg is ignored).
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    // One connection per protocol, three protocols.
    prometheus::record_stream_open("asm", "1", "sse", "test-s", false);
    prometheus::record_stream_open("asm", "1", "websocket", "test-w", false);
    prometheus::record_stream_open("asm", "1", "http2", "test-h", false);
    // The first sample is not throttled.
    agg.sample("asm", "1").await;
    let entries = agg.get_timeline("asm", "1").await;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].active_streams, 3,
        "active_streams must sum across protocols"
    );
    // cleanup
    prometheus::record_stream_close("asm", "1", "sse");
    prometheus::record_stream_close("asm", "1", "websocket");
    prometheus::record_stream_close("asm", "1", "http2");
}

#[test]
fn test_record_latency_stores_sample() {
    let agg = TimelineAggregator::new();
    agg.record_latency("m", "1", 0.05);
    agg.record_latency("m", "1", 0.10);

    let entry = agg.latency_samples.get(&k("m", "1")).unwrap();
    let deque = entry.value().lock().unwrap();
    assert_eq!(deque.len(), 2);
    assert_eq!(deque[0].1, 0.05);
    assert_eq!(deque[1].1, 0.10);
}

#[test]
fn test_record_latency_caps_at_1000() {
    let agg = TimelineAggregator::new();
    for i in 0..1100 {
        agg.record_latency("m", "1", i as f64 * 0.001);
    }
    let entry = agg.latency_samples.get(&k("m", "1")).unwrap();
    let deque = entry.value().lock().unwrap();
    assert_eq!(deque.len(), 1000);
    // First 100 should have been evicted
    assert_eq!(deque[0].1, 0.1);
}

/// Evidence: `record_latency`
/// inserts an arbitrary (model, version) key on first touch (:107-132) and
/// the ONLY cleanup, `remove` (:206-213), is invoked from the loaded-model
/// unload path. Unknown-model requests (404/401/429/stream-reject) create
/// keys that never age out — with the default `p99_max_age = 0` the age
/// bound is off, so a client enumerating model names grows memory linearly.
///
/// Fixed code caps unknown keys at MAX_LATENCY_KEYS; this test FAILS (RED)
/// until the leak is addressed.
#[test]
fn test_record_latency_unknown_model_keys_grow_unbounded() {
    let agg = TimelineAggregator::new();
    for i in 0..10_000 {
        agg.record_latency(&format!("unknown-{}", i), &format!("v{}", i), 0.01);
    }
    let n = agg.latency_samples.len();
    assert!(
        n <= MAX_LATENCY_KEYS,
        "AGG-1: record_latency held {n} keys for never-loaded models — \
             unbounded growth from unknown-model request paths"
    );
}

#[test]
fn test_compute_p99_ignores_nan() {
    let agg = TimelineAggregator::new();
    agg.record_latency("m", "1", 0.05);
    agg.record_latency("m", "1", f64::NAN);
    agg.record_latency("m", "1", 0.10);

    let p99 = agg.compute_p99_ms(&k("m", "1"));
    assert!(
        (50.0..=110.0).contains(&p99),
        "p99 should be around 100ms, got {}",
        p99
    );
}

#[test]
fn test_compute_p99_matches_full_sort() {
    let agg = TimelineAggregator::new();
    // Insert 1000 sorted values 0.001..1.0
    for i in 1..=1000 {
        agg.record_latency("m", "1", i as f64 * 0.001);
    }
    let p99 = agg.compute_p99_ms(&k("m", "1"));
    // 99th percentile of 1000 sorted values = index 990 (0-based) = 0.991s = 991ms
    assert_eq!(p99, 991.0, "p99 of 1000 sorted samples should be 991ms");
}

#[tokio::test]
async fn test_get_timeline_returns_empty_for_unknown() {
    let agg = TimelineAggregator::new();
    let entries = agg.get_timeline("unknown", "1").await;
    assert!(entries.is_empty());
}

#[tokio::test]
async fn test_keys_returns_known_keys() {
    let agg = TimelineAggregator::new();
    // keys() reads from `data` map, which is populated by sample()
    // Since sample() needs prometheus gauges, we insert directly
    {
        let mut data = agg.data.lock().await;
        data.insert(k("model_a", "1"), VecDeque::new());
        data.insert(k("model_b", "2"), VecDeque::new());
    }
    let keys = agg.keys().await;
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&k("model_a", "1")));
    assert!(keys.contains(&k("model_b", "2")));
}

#[tokio::test]
async fn test_concurrent_record_and_read_no_deadlock() {
    let agg = TimelineAggregator::new();

    let (_r1, _r2) = tokio::join!(
        async {
            for i in 0..100 {
                agg.record_latency("m", "1", i as f64 * 0.001);
            }
        },
        async {
            for _ in 0..10 {
                let _ = agg.all_snapshots().await;
            }
        }
    );

    // Both should complete without deadlock
}

#[tokio::test]
async fn test_all_snapshots_returns_data() {
    let agg = TimelineAggregator::new();
    agg.record_latency("m", "1", 0.05);
    agg.record_latency("m", "1", 0.10);

    // sample() requires prometheus gauges registered, so just test all_snapshots with data
    let snapshots = agg.all_snapshots().await;
    // Data map is empty because sample() hasn't been called — only latency_samples has data
    assert!(snapshots.is_empty());
}

// ===== QPS counts all status families =====

/// `compute_qps` must sum `REQUESTS_TOTAL` across all four status
/// families produced by `status_family` (handlers.rs): 2xx/3xx/4xx/5xx.
/// Regression test for the defect where only 2xx + 5xx were counted,
/// undercounting throughput by the 3xx/4xx rate.
#[tokio::test]
async fn test_qps_counts_all_status_families() {
    use crate::metrics::prometheus;

    // Ensure counters are registered
    let _ = prometheus::register_metrics();

    let agg = TimelineAggregator::new();
    let model = "b2_qps_all";
    let version = "1";
    let key = k(model, version);

    // Seed last_counts / last_check at t=100.0 (delta is zero)
    let qps0 = agg.compute_qps(&key, model, version, 100.0).await;
    assert_eq!(qps0, 0.0);

    prometheus::REQUESTS_TOTAL
        .with_label_values(&[model, version, "2xx"])
        .inc_by(100.0);
    prometheus::REQUESTS_TOTAL
        .with_label_values(&[model, version, "3xx"])
        .inc_by(5.0);
    prometheus::REQUESTS_TOTAL
        .with_label_values(&[model, version, "4xx"])
        .inc_by(20.0);
    prometheus::REQUESTS_TOTAL
        .with_label_values(&[model, version, "5xx"])
        .inc_by(10.0);

    // 135 requests over 1 second — 3xx/4xx included
    let qps = agg.compute_qps(&key, model, version, 101.0).await;
    assert_eq!(qps, 135.0, "QPS must count 3xx/4xx requests, got {}", qps);
}

// ===== Underscore in model name must survive the key round-trip =====

/// Model names may contain `_` (validation.rs allows it), so the internal
/// `model_version` string key is ambiguous: all_snapshots must report the
/// original model/version, not a split at the first underscore.
#[tokio::test]
async fn test_all_snapshots_preserves_underscored_model_name() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.record_latency("snap_model", "1", 0.05);
    agg.sample("snap_model", "1").await;

    let snapshots = agg.all_snapshots().await;
    assert_eq!(snapshots.len(), 1);
    assert_eq!(
        snapshots[0].model, "snap_model",
        "model name must not be split at `_`"
    );
    assert_eq!(snapshots[0].version, "1");
}

/// Alerts must name the real model, not the mis-split fragment.
#[tokio::test]
async fn test_alerts_report_underscored_model_name() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    prometheus::QUEUE_DEPTH
        .with_label_values(&["alert_model", "1"])
        .set(200.0);
    agg.sample("alert_model", "1").await;

    let engine = AlertEngine::new(AlertThresholds::default());
    let alerts = engine.evaluate(&agg).await;
    let alert = alerts
        .iter()
        .find(|a| a.rule == "queue_depth")
        .expect("queue_depth alert expected");
    assert_eq!(alert.model, "alert_model");
    assert_eq!(alert.version, "1");
    prometheus::QUEUE_DEPTH
        .with_label_values(&["alert_model", "1"])
        .set(0.0);
}

/// The p99 alert's `rule` key must match the `p99_ms` key the WebUI uses to
/// attach threshold lines to the latency chart; a different key silently drops
/// every p99 threshold line from the rendered timeline.
#[tokio::test]
async fn test_p99_alert_rule_matches_ui_threshold_key() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    // 600ms p99 exceeds the default warning threshold (500ms).
    agg.record_latency("p99_alert_model", "1", 0.6);
    agg.record_latency("p99_alert_model", "1", 0.6);
    agg.sample("p99_alert_model", "1").await;

    let engine = AlertEngine::new(AlertThresholds::default());
    let alerts = engine.evaluate(&agg).await;
    let alert = alerts
        .iter()
        .find(|a| a.rule == "p99_ms")
        .expect("p99 alert must use the p99_ms rule key");
    assert_eq!(alert.severity, "warning");
    assert!(
        (alert.value - 600.0).abs() < 1.0,
        "expected p99 ~600ms, got {}",
        alert.value
    );
    assert!(
        !alerts.iter().any(|a| a.rule == "p99_latency"),
        "the legacy rule key must not be emitted"
    );
    agg.remove("p99_alert_model", "1").await;
}

/// compare-versions must match the full underscored model name.
#[tokio::test]
async fn test_compare_versions_matches_underscored_model() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.sample("cmp_model", "1").await;

    let cmp = VersionComparator::compare(&agg, "cmp_model")
        .await
        .expect("comparison for underscored model must not be empty");
    assert_eq!(cmp.model, "cmp_model");
    assert_eq!(cmp.versions.len(), 1);
    assert_eq!(cmp.versions[0].version, "1");
}

// ===== Unload cleanup =====

/// remove() must drop all per-key state (timeline, latency samples, QPS
/// deltas) so repeated load/unload cycles cannot grow the maps.
#[tokio::test]
async fn test_remove_clears_all_key_state() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.record_latency("rm_model", "1", 0.05);
    agg.sample("rm_model", "1").await;
    assert!(!agg.get_timeline("rm_model", "1").await.is_empty());
    assert!(agg.latency_samples.contains_key(&k("rm_model", "1")));

    agg.remove("rm_model", "1").await;

    assert!(agg.get_timeline("rm_model", "1").await.is_empty());
    assert!(!agg.latency_samples.contains_key(&k("rm_model", "1")));
    assert!(!agg.keys().await.contains(&k("rm_model", "1")));
    assert!(!agg
        .last_counts
        .lock()
        .await
        .contains_key(&k("rm_model", "1")));
    assert!(!agg
        .last_check
        .lock()
        .await
        .contains_key(&k("rm_model", "1")));
    assert!(!agg
        .last_sample
        .lock()
        .await
        .contains_key(&k("rm_model", "1")));
}

// ===== Configurable windows =====

/// configure() resizes the timeline ring (and a 0s sample interval
/// disables throttling so successive samples land).
#[tokio::test]
async fn test_configure_resizes_timeline_window() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(2, 0, 1000, 0.0);
    agg.sample("cfg_model", "1").await;
    agg.sample("cfg_model", "1").await;
    agg.sample("cfg_model", "1").await;
    assert_eq!(agg.get_timeline("cfg_model", "1").await.len(), 2);
}

/// The p99 sliding window honors the configured sample cap.
#[test]
fn test_configure_p99_max_samples() {
    let agg = TimelineAggregator::new();
    agg.configure(30, 10, 3, 0.0);
    for i in 0..5 {
        agg.record_latency("cfg2", "1", i as f64 * 0.001);
    }
    let entry = agg.latency_samples.get(&k("cfg2", "1")).unwrap();
    assert_eq!(entry.value().lock().unwrap().len(), 3);
}

// ===== Extended timeline fields =====

/// in_flight / worker_saturation / rss_mb are read from the existing
/// Prometheus gauges at sample time (zero new recording points).
#[tokio::test]
async fn test_sample_records_extended_gauge_fields() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    let (m, v) = ("m3_gauges", "1");
    prometheus::IN_FLIGHT_REQUESTS
        .with_label_values(&[m, v])
        .set(7.0);
    prometheus::WORKER_SATURATION
        .with_label_values(&[m, v])
        .set(3.0);
    prometheus::WORKERS_RSS_BYTES
        .with_label_values(&[m, v])
        .set(2 * 1024 * 1024 * 1024); // 2 GiB across the version's workers

    agg.sample(m, v).await;
    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].in_flight, 7);
    assert_eq!(entries[0].worker_saturation, 3.0);
    assert!(
        (entries[0].rss_mb - 2048.0).abs() < 0.01,
        "rss_mb must convert bytes to MiB, got {}",
        entries[0].rss_mb
    );
    assert!(entries[0].cpu_percent >= 0.0);

    prometheus::IN_FLIGHT_REQUESTS
        .with_label_values(&[m, v])
        .set(0.0);
    prometheus::WORKER_SATURATION
        .with_label_values(&[m, v])
        .set(0.0);
    prometheus::WORKERS_RSS_BYTES
        .with_label_values(&[m, v])
        .set(0);
}

/// tokens_per_s stays null until the model reports
/// liteserver_tokens_generated_total via the worker callback channel.
#[tokio::test]
async fn test_sample_tokens_per_s_none_without_callback_report() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.sample("m3_no_tokens", "1").await;
    let entries = agg.get_timeline("m3_no_tokens", "1").await;
    assert_eq!(entries.len(), 1);
    assert!(entries[0].tokens_per_s.is_none());
    let json = serde_json::to_value(&entries[0]).unwrap();
    assert!(
        json["tokens_per_s"].is_null(),
        "unreported tokens_per_s must serialize as null"
    );
}

/// Once the model reports tokens, tokens_per_s becomes a per-second rate
/// (same delta-over-elapsed pattern as QPS; first sample is the baseline).
#[tokio::test]
async fn test_sample_tokens_per_s_rate_after_callback_report() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0); // interval 0 = no throttle
    let (m, v) = ("m3_tokens", "1");
    let report = liteserver_proto::liteserver::Metrics {
        tokens_generated: 10,
        ..Default::default()
    };
    prometheus::record_worker_metrics(m, v, Some(&report));
    agg.sample(m, v).await; // baseline
    prometheus::record_worker_metrics(m, v, Some(&report));
    agg.sample(m, v).await;

    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].tokens_per_s, Some(0.0));
    let rate = entries[1]
        .tokens_per_s
        .expect("reported tokens must yield a rate");
    assert!(
        rate > 0.0,
        "token rate must be positive after +10, got {rate}"
    );
}

/// retries / ejections are per-second rates over the existing counters.
#[tokio::test]
async fn test_sample_retry_and_ejection_rates() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0);
    let (m, v) = ("m3_retry", "1");
    agg.sample(m, v).await; // baseline
    prometheus::inc_retry(m, v);
    prometheus::inc_retry(m, v);
    prometheus::inc_worker_ejection(m, v);
    agg.sample(m, v).await;

    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].retries_per_s, 0.0);
    assert_eq!(entries[0].ejections_per_s, 0.0);
    assert!(entries[1].retries_per_s > 0.0);
    assert!(entries[1].ejections_per_s > 0.0);
}

/// The failure counters (errors, stream errors, warmup/load/respawn
/// failures) become per-second rates on the timeline, summed across their
/// extra labels and baselined on the first sample.
#[tokio::test]
async fn test_sample_failure_rates() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0);
    let (m, v) = ("m3_failures", "1");
    agg.sample(m, v).await; // baseline

    prometheus::REQUESTS_TOTAL
        .with_label_values(&[m, v, "4xx"])
        .inc();
    prometheus::REQUESTS_TOTAL
        .with_label_values(&[m, v, "5xx"])
        .inc();
    prometheus::STREAM_ERRORS_TOTAL
        .with_label_values(&[m, v, "sse", "worker_error"])
        .inc();
    prometheus::STREAM_ERRORS_TOTAL
        .with_label_values(&[m, v, "ws", "idle"])
        .inc();
    prometheus::MODEL_WARMUP_TOTAL
        .with_label_values(&[m, v, "failure"])
        .inc();
    prometheus::MODEL_WARMUP_TOTAL
        .with_label_values(&[m, v, "timeout"])
        .inc();
    // Success must not count toward warmup failures.
    prometheus::MODEL_WARMUP_TOTAL
        .with_label_values(&[m, v, "success"])
        .inc();
    prometheus::MODEL_LOAD_TOTAL
        .with_label_values(&[m, v, "load", "fail"])
        .inc();
    // A successful load/unload is not a failure.
    prometheus::MODEL_LOAD_TOTAL
        .with_label_values(&[m, v, "load", "success"])
        .inc();
    prometheus::WORKER_RESPAWN_FAILURES_TOTAL
        .with_label_values(&[m, v, "crash"])
        .inc();
    agg.sample(m, v).await;

    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].errors_per_s, 0.0);
    assert!(entries[1].errors_per_s > 0.0);
    assert!(entries[1].stream_errors_per_s > 0.0);
    assert!(entries[1].warmup_failures_per_s > 0.0);
    assert!(entries[1].load_failures_per_s > 0.0);
    assert!(entries[1].respawn_failures_per_s > 0.0);
}

/// stream_bytes_per_s sums liteserver_stream_output_bytes_total across
/// stream_kind and rates it over the sample window.
#[tokio::test]
async fn test_sample_stream_bytes_rate() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0);
    let (m, v) = ("m3_bytes", "1");
    agg.sample(m, v).await; // baseline
    prometheus::STREAM_OUTPUT_BYTES_TOTAL
        .with_label_values(&[m, v, "sse"])
        .inc_by(1024.0);
    prometheus::STREAM_OUTPUT_BYTES_TOTAL
        .with_label_values(&[m, v, "ws"])
        .inc_by(1024.0);
    agg.sample(m, v).await;

    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].stream_bytes_per_s, 0.0);
    assert!(
        entries[1].stream_bytes_per_s > 0.0,
        "stream byte rate must sum across stream_kind"
    );
}

/// ttft_p99_ms / tbt_p99_ms derive from the existing streaming histograms
/// (bucket-aggregated across protocol, interpolated within the bucket).
#[tokio::test]
async fn test_sample_ttft_tbt_p99_from_histograms() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    let (m, v) = ("m3_ttft", "1");
    for _ in 0..100 {
        prometheus::record_stream_ttft(m, v, "sse", 0.05);
        prometheus::record_stream_tbt(m, v, "ws", 0.02);
    }
    agg.sample(m, v).await;
    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 1);
    assert!(
        (25.0..=100.0).contains(&entries[0].ttft_p99_ms),
        "ttft p99 of 100x50ms samples must land near 50ms, got {}",
        entries[0].ttft_p99_ms
    );
    assert!(
        (10.0..=50.0).contains(&entries[0].tbt_p99_ms),
        "tbt p99 of 100x20ms samples must land near 20ms, got {}",
        entries[0].tbt_p99_ms
    );
}

/// No streaming traffic -> histogram-derived p99 reads 0 (same convention
/// as the existing p99_ms field).
#[tokio::test]
async fn test_sample_ttft_tbt_p99_zero_without_traffic() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.sample("m3_no_stream", "1").await;
    let entries = agg.get_timeline("m3_no_stream", "1").await;
    assert_eq!(entries[0].ttft_p99_ms, 0.0);
    assert_eq!(entries[0].tbt_p99_ms, 0.0);
}

// ===== Tick-level sampling =====

/// Spin one core for `dur` so process CPU seconds measurably advance.
fn burn_cpu(dur: std::time::Duration) {
    let start = std::time::Instant::now();
    let mut acc = 0.0f64;
    while start.elapsed() < dur {
        acc += (acc + 1.0).sqrt();
    }
    std::hint::black_box(acc);
}

/// cpu_percent is process-wide, so every key sampled in the same tick
/// must report the SAME value from one shared rate window. Per-key
/// computation made the 2nd+ key's window a few milliseconds, turning
/// cpu_percent into noise spikes on multi-version deployments.
#[tokio::test]
async fn test_sample_tick_shares_cpu_percent_across_keys() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0); // interval 0 = no throttle
    let keys = vec![k("tick_m", "1"), k("tick_m", "2")];

    agg.sample_tick(&keys).await; // baseline tick
    burn_cpu(std::time::Duration::from_millis(250));
    agg.sample_tick(&keys).await;

    let e1 = agg.get_timeline("tick_m", "1").await;
    let e2 = agg.get_timeline("tick_m", "2").await;
    assert_eq!(e1.len(), 2);
    assert_eq!(e2.len(), 2);
    assert!(
        e1[1].cpu_percent > 0.0,
        "a 250ms CPU burn between ticks must register (got {})",
        e1[1].cpu_percent
    );
    assert_eq!(
        e1[1].cpu_percent, e2[1].cpu_percent,
        "same-tick keys must share one process-wide cpu_percent"
    );
}

/// One tick samples every loaded key (the server loop entry point).
#[tokio::test]
async fn test_sample_tick_records_all_keys() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    let keys = vec![k("tick_all", "1"), k("tick_all", "2"), k("tick_all", "3")];
    agg.sample_tick(&keys).await;
    for (_, v) in &keys {
        assert_eq!(agg.get_timeline("tick_all", v).await.len(), 1);
    }
}

// ===== Step downsampling =====

fn m3_entries(n: usize) -> Vec<TimelineEntry> {
    (0..n)
        .map(|i| TimelineEntry {
            timestamp: 1000.0 + i as f64,
            qps: i as f64,
            p99_ms: 0.0,
            queue_depth: 0,
            active_workers: 0,
            active_streams: 0,
            in_flight: 0,
            worker_saturation: 0.0,
            ttft_p99_ms: 0.0,
            tbt_p99_ms: 0.0,
            stream_bytes_per_s: 0.0,
            tokens_per_s: None,
            rss_mb: 0.0,
            cpu_percent: 0.0,
            retries_per_s: 0.0,
            ejections_per_s: 0.0,
            errors_per_s: 0.0,
            stream_errors_per_s: 0.0,
            warmup_failures_per_s: 0.0,
            load_failures_per_s: 0.0,
            respawn_failures_per_s: 0.0,
        })
        .collect()
}

#[test]
fn test_downsample_step_one_keeps_all() {
    let out = downsample_entries(m3_entries(10), 1);
    assert_eq!(out.len(), 10);
}

/// Every Nth point counting from the END, so the freshest point is always
/// kept: 10 points at step 3 keep indices 0, 3, 6, 9.
#[test]
fn test_downsample_keeps_every_nth_from_latest() {
    let out = downsample_entries(m3_entries(10), 3);
    let ts: Vec<f64> = out.iter().map(|e| e.timestamp).collect();
    assert_eq!(ts, vec![1000.0, 1003.0, 1006.0, 1009.0]);
}

#[test]
fn test_downsample_step_beyond_len_keeps_latest_only() {
    let out = downsample_entries(m3_entries(5), 100);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].timestamp, 1004.0, "the latest point must survive");
}

/// step=0 is rejected at the handler; the pure function stays total.
#[test]
fn test_downsample_step_zero_treated_as_one() {
    let out = downsample_entries(m3_entries(4), 0);
    assert_eq!(out.len(), 4);
}

// ===== Coverage =====

#[test]
fn test_coverage_secs_reflects_configure() {
    let agg = TimelineAggregator::new();
    agg.configure(1440, 60, 1000, 0.0);
    assert_eq!(agg.coverage_secs(), 1440 * 60);
    assert_eq!(agg.sample_interval_secs(), 60);
}

/// remove() must also drop the rate-baseline state for the key.
#[tokio::test]
async fn test_remove_clears_m3_rate_state() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.sample("m3_rm", "1").await;
    assert!(agg
        .last_counters
        .lock()
        .await
        .contains_key(&k("m3_rm", "1")));
    agg.remove("m3_rm", "1").await;
    assert!(!agg
        .last_counters
        .lock()
        .await
        .contains_key(&k("m3_rm", "1")));
}

/// With an age bound configured, stale samples are evicted on record.
#[test]
fn test_p99_window_age_eviction() {
    let agg = TimelineAggregator::new();
    agg.configure(30, 10, 1000, 10.0); // 10s age bound
    {
        let entry = agg
            .latency_samples
            .entry(k("cfg3", "1"))
            .or_insert_with(|| std::sync::Mutex::new(VecDeque::with_capacity(8)));
        entry
            .value()
            .lock()
            .unwrap()
            .push_back((now_secs() - 100.0, 0.5)); // stale sample
    }
    agg.record_latency("cfg3", "1", 0.7);
    let entry = agg.latency_samples.get(&k("cfg3", "1")).unwrap();
    let deque = entry.value().lock().unwrap();
    assert_eq!(deque.len(), 1, "stale sample must be evicted on record");
    assert_eq!(deque[0].1, 0.7);
}

// ===== First-sample rate spike =====

/// A counter that advanced BEFORE the sampler's first tick
/// (model loaded and serving before the timeline task started) must
/// establish the baseline — like qps (unwrap_or(current)) and tokens
/// (unwrap_or(t)) already do — not rate the lifetime counter over the
/// 1ms fallback window. Repro: 2 retries before the first sample must
/// not become thousands per second.
#[tokio::test]
async fn test_first_sample_after_traffic_baselines_retry_counter() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0);
    let (m, v) = ("m3_first_retry", "1");
    prometheus::inc_retry(m, v);
    prometheus::inc_retry(m, v);
    agg.sample(m, v).await;

    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].retries_per_s, 0.0,
        "first sample must baseline the counter (got {} — lifetime counter / 1ms window)",
        entries[0].retries_per_s
    );
}

/// Stream-bytes path: same zero-baseline bug via the
/// counter_family_sum branch (10MB streamed pre-sample must not report
/// as ~10GB/s on the first point).
#[tokio::test]
async fn test_first_sample_after_traffic_baselines_stream_bytes() {
    use crate::metrics::prometheus;
    let _ = prometheus::register_metrics();
    let agg = TimelineAggregator::new();
    agg.configure(30, 0, 1000, 0.0);
    let (m, v) = ("m3_first_bytes", "1");
    prometheus::STREAM_OUTPUT_BYTES_TOTAL
        .with_label_values(&[m, v, "sse"])
        .inc_by(10_000_000.0);
    agg.sample(m, v).await;

    let entries = agg.get_timeline(m, v).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].stream_bytes_per_s, 0.0,
        "first sample must baseline the counter (got {})",
        entries[0].stream_bytes_per_s
    );
}

/// The pipeline-chain histograms must be registered, not merely observed —
/// unregistered collectors never reach /metrics.
#[test]
fn ensemble_pipeline_metrics_are_registered() {
    use crate::metrics::prometheus::{register_metrics, REGISTRY};
    let _ = register_metrics();
    let names: Vec<String> = REGISTRY
        .gather()
        .iter()
        .map(|mf| mf.name().to_string())
        .collect();
    for name in [
        "liteserver_ensemble_pipeline_channel_saturation_seconds",
        "liteserver_ensemble_pipeline_chain_depth",
    ] {
        assert!(names.iter().any(|n| n == name), "{name} must be registered");
    }
}

// ===== Expanded alert rules =====

/// Build an aggregator whose single latest entry is `e`.
async fn agg_with_entry(e: TimelineEntry) -> TimelineAggregator {
    let agg = TimelineAggregator::new();
    let mut data = agg.data.lock().await;
    data.insert(k("alert_model", "1"), VecDeque::from(vec![e]));
    drop(data);
    agg
}

fn base_entry() -> TimelineEntry {
    m3_entries(1).pop().expect("one entry")
}

async fn rule_alert(entry: TimelineEntry, rule: &str) -> Option<Alert> {
    let agg = agg_with_entry(entry).await;
    let engine = AlertEngine::new(AlertThresholds::default());
    engine
        .evaluate(&agg)
        .await
        .into_iter()
        .find(|a| a.rule == rule)
}

/// Each counter-derived rule fires at its warning and critical thresholds.
#[tokio::test]
async fn new_rate_rules_fire_at_and_above_threshold() {
    // error_ratio = errors / max(qps, epsilon): 10/100 = 0.10 (warning).
    let mut e = base_entry();
    e.qps = 100.0;
    e.errors_per_s = 10.0;
    let alert = rule_alert(e, "error_ratio").await.expect("warning");
    assert_eq!(alert.severity, "warning");

    let mut e = base_entry();
    e.qps = 100.0;
    e.errors_per_s = 50.0; // 0.50 -> critical
    let alert = rule_alert(e, "error_ratio").await.expect("critical");
    assert_eq!(alert.severity, "critical");

    type EntryCase = (&'static str, fn(&mut TimelineEntry, f64));
    let cases: [EntryCase; 6] = [
        ("retries_per_s", |e, v| e.retries_per_s = v),
        ("ejections_per_s", |e, v| e.ejections_per_s = v),
        ("stream_errors_per_s", |e, v| e.stream_errors_per_s = v),
        ("warmup_failures_per_s", |e, v| e.warmup_failures_per_s = v),
        ("load_failures_per_s", |e, v| e.load_failures_per_s = v),
        ("respawn_failures_per_s", |e, v| {
            e.respawn_failures_per_s = v
        }),
    ];
    let defaults = AlertThresholds::default();
    let threshold = |rule: &str| -> (f64, f64) {
        match rule {
            "retries_per_s" => (
                defaults.retries_per_s_warning,
                defaults.retries_per_s_critical,
            ),
            "ejections_per_s" => (
                defaults.ejections_per_s_warning,
                defaults.ejections_per_s_critical,
            ),
            "stream_errors_per_s" => (
                defaults.stream_errors_per_s_warning,
                defaults.stream_errors_per_s_critical,
            ),
            "warmup_failures_per_s" => (
                defaults.warmup_failures_per_s_warning,
                defaults.warmup_failures_per_s_critical,
            ),
            "load_failures_per_s" => (
                defaults.load_failures_per_s_warning,
                defaults.load_failures_per_s_critical,
            ),
            _ => (
                defaults.respawn_failures_per_s_warning,
                defaults.respawn_failures_per_s_critical,
            ),
        }
    };
    for (rule, set) in cases {
        let (warn, crit) = threshold(rule);
        let mut e = base_entry();
        set(&mut e, warn);
        let alert = rule_alert(e, rule)
            .await
            .unwrap_or_else(|| panic!("{rule} warning"));
        assert_eq!(alert.severity, "warning", "{rule}");

        let mut e = base_entry();
        set(&mut e, crit);
        let alert = rule_alert(e, rule)
            .await
            .unwrap_or_else(|| panic!("{rule} critical"));
        assert_eq!(alert.severity, "critical", "{rule}");
        assert_eq!(alert.threshold, crit, "{rule} critical threshold");
    }
}

/// A value below every threshold emits nothing for the new rules.
#[tokio::test]
async fn new_rules_stay_quiet_below_threshold() {
    let mut e = base_entry();
    e.qps = 100.0;
    e.errors_per_s = 0.1; // 0.001 ratio
    e.retries_per_s = 0.5;
    e.ejections_per_s = 0.05;
    e.stream_errors_per_s = 0.5;
    e.warmup_failures_per_s = 0.005;
    e.load_failures_per_s = 0.005;
    e.respawn_failures_per_s = 0.005;
    let agg = agg_with_entry(e).await;
    let engine = AlertEngine::new(AlertThresholds::default());
    let alerts = engine.evaluate(&agg).await;
    for rule in [
        "error_ratio",
        "retries_per_s",
        "ejections_per_s",
        "stream_errors_per_s",
        "warmup_failures_per_s",
        "load_failures_per_s",
        "respawn_failures_per_s",
    ] {
        assert!(
            !alerts.iter().any(|a| a.rule == rule),
            "{rule} must stay quiet below its threshold"
        );
    }
}

/// RSS / TTFT / TBT use 0 as their off switch: a huge value with the default
/// zero thresholds emits nothing.
#[tokio::test]
async fn rss_ttft_tbt_zero_thresholds_disable_the_rules() {
    let mut e = base_entry();
    e.rss_mb = 999_999.0;
    e.ttft_p99_ms = 999_999.0;
    e.tbt_p99_ms = 999_999.0;
    let agg = agg_with_entry(e).await;
    let engine = AlertEngine::new(AlertThresholds::default());
    let alerts = engine.evaluate(&agg).await;
    for rule in ["worker_rss_mb", "ttft_p99_ms", "tbt_p99_ms"] {
        assert!(
            !alerts.iter().any(|a| a.rule == rule),
            "{rule} must be disabled when its thresholds are 0"
        );
    }
}

/// RSS / TTFT / TBT fire once an operator configures a non-zero threshold.
#[tokio::test]
async fn rss_ttft_tbt_rules_fire_with_explicit_thresholds() {
    let thresholds = AlertThresholds {
        worker_rss_mb_warning: 1024.0,
        worker_rss_mb_critical: 4096.0,
        ttft_p99_ms_warning: 1000.0,
        ttft_p99_ms_critical: 5000.0,
        tbt_p99_ms_warning: 100.0,
        tbt_p99_ms_critical: 500.0,
        ..AlertThresholds::default()
    };

    let mut e = base_entry();
    e.rss_mb = 5000.0;
    e.ttft_p99_ms = 6000.0;
    e.tbt_p99_ms = 600.0;
    let agg = agg_with_entry(e).await;
    let alerts = AlertEngine::new(thresholds).evaluate(&agg).await;
    for rule in ["worker_rss_mb", "ttft_p99_ms", "tbt_p99_ms"] {
        let alert = alerts
            .iter()
            .find(|a| a.rule == rule)
            .unwrap_or_else(|| panic!("{rule} must fire at critical"));
        assert_eq!(alert.severity, "critical", "{rule}");
    }
}
