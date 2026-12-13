//! Observability metric families and recording helpers.
//!
//! These are the RED/USE families that every transport adapter feeds: request
//! rejections, per-route latency, worker lifecycle, contained panics, exact
//! token accounting, TPOT, and per-model KV-cache utilization. They live apart
//! from the core request/stream families to keep each module under the file
//! size ratchet.
//!
//! Descriptor construction is const initialization: a malformed metric is a
//! programmer error that must fail at startup, not a recoverable runtime path.
#![allow(clippy::unwrap_used)]

use lazy_static::lazy_static;
use prometheus::{CounterVec, Gauge, GaugeVec, HistogramOpts, HistogramVec, Registry};
use std::collections::HashMap;
use std::sync::{Mutex, RwLock};

lazy_static! {
    // Admission rejections by reason (bounded enum, no model label: the
    // rejection path may run before model resolution). Streaming rejections
    // keep their dedicated family (`STREAM_REJECTED_TOTAL`).
    pub static ref REQUESTS_REJECTED_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_requests_rejected_total",
            "Requests rejected before dispatch, by transport and reason"
        ),
        &["transport", "reason"]
    ).unwrap();

    // Per-route RED families. `route` is the bounded template from
    // access_control::route_template (never a raw path) and `method` is a
    // closed allowlist, so cardinality is fixed by the router and the HTTP
    // method set, not traffic.
    pub static ref HTTP_ROUTE_REQUESTS_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_http_requests_total",
            "HTTP requests by matched route template and status code"
        ),
        &["route", "method", "status"]
    ).unwrap();

    pub static ref HTTP_ROUTE_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_http_request_duration_seconds",
            "HTTP request duration by matched route template"
        ).buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0]),
        &["route", "method"]
    ).unwrap();

    pub static ref GRPC_ROUTE_REQUESTS_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_grpc_requests_total",
            "gRPC requests by method and gRPC status code"
        ),
        &["method", "code"]
    ).unwrap();

    pub static ref GRPC_ROUTE_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_grpc_request_duration_seconds",
            "gRPC request duration by method"
        ).buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0]),
        &["method"]
    ).unwrap();

    // Worker lifecycle. Startup covers spawn + handshake; recycles carry a
    // closed reason ("rolling_recycle" today, extended as new causes land).
    pub static ref WORKER_STARTUP_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_worker_startup_duration_seconds",
            "Worker spawn and handshake duration"
        ).buckets(vec![0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0]),
        &["model", "version"]
    ).unwrap();

    pub static ref WORKER_RECYCLES_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_worker_recycles_total",
            "Worker recycles by reason"
        ),
        &["model", "version", "reason"]
    ).unwrap();

    pub static ref WORKER_CRASHES_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_worker_crashes_total",
            "Unexpected worker exits"
        ),
        &["model", "version"]
    ).unwrap();

    /// Unexpected exits that carried a terminating signal (Unix only). The
    /// numeric signal separates OOM kills (SIGKILL) from native faults
    /// (SIGSEGV/SIGILL) without parsing logs.
    pub static ref WORKER_CRASH_SIGNALS_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_worker_crash_signals_total",
            "Unexpected worker exits by terminating signal"
        ),
        &["model", "version", "signal"]
    ).unwrap();

    /// Contained panics, by site ("http_unary" | "ws_writer"). A contained
    /// panic is a server bug that must be visible without scraping stderr.
    pub static ref PANICS_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_panics_total",
            "Contained panics by site"
        ),
        &["site"]
    ).unwrap();

    // Exact token accounting (worker-reported; absent until a model reports
    // usage). The historical tokens_generated_total remains the approximate
    // streaming-chunk counter.
    pub static ref TOKENS_INPUT_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_tokens_input_total",
            "Total input tokens reported by the model"
        ),
        &["model", "version"]
    ).unwrap();

    pub static ref TOKENS_OUTPUT_TOTAL: CounterVec = CounterVec::new(
        prometheus::Opts::new(
            "liteserver_tokens_output_total",
            "Total output tokens reported by the model"
        ),
        &["model", "version"]
    ).unwrap();

    /// Per-output-token decode latency, derived from stream duration and
    /// reported output tokens: (duration - TTFT) / (output_tokens - 1).
    pub static ref STREAMING_TPOT: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "liteserver_streaming_tpot_seconds",
            "Time per output token in streaming"
        ).buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]),
        &["model", "version", "protocol"]
    ).unwrap();

    /// Per-model KV-cache utilization reported by the model. The unlabeled
    /// GIE/EPP gauge in `prometheus.rs` keeps its name and carries the maximum
    /// across models (the autoscaler contract is per-instance).
    pub static ref KV_CACHE_UTILIZATION: GaugeVec = GaugeVec::new(
        prometheus::Opts::new(
            "liteserver_kv_cache_utilization",
            "KV-cache utilization reported by the model (0-1)"
        ),
        &["model", "version"]
    ).unwrap();

    /// Registered GIE KVCacheUtilization gauges (namespace → gauge). Stays NaN
    /// until a model reports a value, then tracks the maximum across models.
    pub(crate) static ref GIE_KV_CACHE: RwLock<HashMap<String, Gauge>> =
        RwLock::new(HashMap::new());
    /// Latest KV utilization per (model, version), the source for the GIE max.
    pub(crate) static ref KV_LATEST: Mutex<HashMap<(String, String), f64>> =
        Mutex::new(HashMap::new());
}

/// Register the observability families with the global registry.
pub(crate) fn register(registry: &Registry) -> Result<(), prometheus::Error> {
    registry.register(Box::new(REQUESTS_REJECTED_TOTAL.clone()))?;
    registry.register(Box::new(HTTP_ROUTE_REQUESTS_TOTAL.clone()))?;
    registry.register(Box::new(HTTP_ROUTE_DURATION.clone()))?;
    registry.register(Box::new(GRPC_ROUTE_REQUESTS_TOTAL.clone()))?;
    registry.register(Box::new(GRPC_ROUTE_DURATION.clone()))?;
    registry.register(Box::new(WORKER_STARTUP_DURATION.clone()))?;
    registry.register(Box::new(WORKER_RECYCLES_TOTAL.clone()))?;
    registry.register(Box::new(WORKER_CRASHES_TOTAL.clone()))?;
    registry.register(Box::new(WORKER_CRASH_SIGNALS_TOTAL.clone()))?;
    registry.register(Box::new(PANICS_TOTAL.clone()))?;
    registry.register(Box::new(TOKENS_INPUT_TOTAL.clone()))?;
    registry.register(Box::new(TOKENS_OUTPUT_TOTAL.clone()))?;
    registry.register(Box::new(STREAMING_TPOT.clone()))?;
    registry.register(Box::new(KV_CACHE_UTILIZATION.clone()))?;
    Ok(())
}

/// Count a request rejected before dispatch. `transport` is `http` or `grpc`;
/// `reason` is a closed enum owned by the transport adapters
/// (auth/rate_limit/not_ready/queue_full/max_inflight/max_connections/
/// timeout/concurrency_limit/validation/other).
pub fn record_request_rejection(transport: &'static str, reason: &'static str) {
    REQUESTS_REJECTED_TOTAL
        .with_label_values(&[transport, reason])
        .inc();
}

/// Record HTTP route-level RED. The route is normalized to a bounded template
/// and the method to a closed allowlist; numeric status is bounded by the HTTP
/// surface.
pub fn record_http_route(path: &str, method: &str, status: u16, duration_secs: f64) {
    let route = crate::access_control::route_template(path);
    let method = bound_http_method(method);
    let status = status.to_string();
    HTTP_ROUTE_REQUESTS_TOTAL
        .with_label_values(&[route, method, &status])
        .inc();
    HTTP_ROUTE_DURATION
        .with_label_values(&[route, method])
        .observe(duration_secs);
}

/// Collapse the client-supplied method onto a closed label set. `http::Method`
/// accepts arbitrary extension tokens (`M-SEARCH`, custom verbs), so passing
/// `as_str()` straight through would let a client mint a new Prometheus series
/// per verb. Standard methods keep their established label values.
fn bound_http_method(method: &str) -> &'static str {
    match method {
        "GET" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "PATCH" => "PATCH",
        "HEAD" => "HEAD",
        "OPTIONS" => "OPTIONS",
        _ => "other",
    }
}

/// Record gRPC route-level RED. `method` is the RPC name (bounded) and `code`
/// is the canonical gRPC status code string.
pub fn record_grpc_route(method: &str, code: &str, duration_secs: f64) {
    GRPC_ROUTE_REQUESTS_TOTAL
        .with_label_values(&[method, code])
        .inc();
    GRPC_ROUTE_DURATION
        .with_label_values(&[method])
        .observe(duration_secs);
}

pub fn record_worker_startup(model: &str, version: &str, duration_secs: f64) {
    WORKER_STARTUP_DURATION
        .with_label_values(&[model, version])
        .observe(duration_secs);
}

pub fn record_worker_recycle(model: &str, version: &str, reason: &str) {
    WORKER_RECYCLES_TOTAL
        .with_label_values(&[model, version, reason])
        .inc();
}

pub fn record_worker_crash(model: &str, version: &str) {
    WORKER_CRASHES_TOTAL
        .with_label_values(&[model, version])
        .inc();
}

/// Record the terminating signal of an unexpected exit. The signal is a
/// numeric label; platforms without Unix signals never call this.
pub fn record_worker_crash_signal(model: &str, version: &str, signal: i32) {
    WORKER_CRASH_SIGNALS_TOTAL
        .with_label_values(&[model, version, &signal.to_string()])
        .inc();
}

pub fn record_panic(site: &'static str) {
    PANICS_TOTAL.with_label_values(&[site]).inc();
}

/// Record exact token usage reported by the model. Zero values are skipped so
/// a model that only counts output tokens does not create a spurious input
/// series.
pub fn record_token_usage(model: &str, version: &str, input: u64, output: u64) {
    if input > 0 {
        TOKENS_INPUT_TOTAL
            .with_label_values(&[model, version])
            .inc_by(input as f64);
    }
    if output > 0 {
        TOKENS_OUTPUT_TOTAL
            .with_label_values(&[model, version])
            .inc_by(output as f64);
    }
}

/// Derive time-per-output-token from the total stream duration and the
/// first-token latency. The first token is counted by TTFT, so the decode
/// window is shared by the remaining `output_tokens - 1` tokens; fewer than
/// two reported tokens carry no TPOT signal. Non-finite or negative inputs
/// (and a stream that closed before its recorded TTFT) produce no value.
pub(crate) fn derive_tpot(duration_secs: f64, ttft_secs: f64, output_tokens: u64) -> Option<f64> {
    if output_tokens < 2 || !duration_secs.is_finite() || !ttft_secs.is_finite() || ttft_secs < 0.0
    {
        return None;
    }
    let decode_secs = duration_secs - ttft_secs;
    if decode_secs < 0.0 {
        return None;
    }
    Some(decode_secs / (output_tokens - 1) as f64)
}

pub fn record_stream_tpot(model: &str, version: &str, protocol: &str, tpot_secs: f64) {
    if tpot_secs.is_finite() && tpot_secs >= 0.0 {
        STREAMING_TPOT
            .with_label_values(&[model, version, protocol])
            .observe(tpot_secs);
    }
}

/// Record model-reported KV-cache utilization (0-1). The unlabeled GIE/EPP
/// gauge tracks the maximum across models, matching its per-instance contract.
pub fn record_kv_cache_utilization(model: &str, version: &str, utilization: f64) {
    if !utilization.is_finite() {
        return;
    }
    let utilization = utilization.clamp(0.0, 1.0);
    KV_CACHE_UTILIZATION
        .with_label_values(&[model, version])
        .set(utilization);
    let gie = GIE_KV_CACHE
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .values()
        .cloned()
        .collect::<Vec<_>>();
    if !gie.is_empty() {
        let mut latest = KV_LATEST.lock().unwrap_or_else(|e| e.into_inner());
        latest.insert((model.to_string(), version.to_string()), utilization);
        let max = latest.values().copied().fold(0.0_f64, f64::max);
        drop(latest);
        for gauge in gie {
            gauge.set(max);
        }
    }
}

/// Register a namespace's GIE KV-cache gauge so it tracks the cross-model max.
pub(crate) fn register_gie_kv(namespace: &str, gauge: Gauge) {
    GIE_KV_CACHE
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(namespace.to_string(), gauge);
}

/// Purge the observability families' series for one unloaded version, and
/// re-derive the GIE KV max (NaN when no model reports anymore).
pub(crate) fn purge_version(model: &str, version: &str) {
    let families = crate::metrics::prometheus::REGISTRY.gather();
    let remove = |family: &str, order: &[&str]| {
        if let Some(mf) = families.iter().find(|f| f.name() == family) {
            for m in mf.get_metric() {
                let labels = m.get_label();
                let get = |name: &str| {
                    labels
                        .iter()
                        .find(|l| l.name() == name)
                        .map(|l| l.value())
                        .unwrap_or("")
                };
                if get("model") != model || get("version") != version {
                    continue;
                }
                let values: Vec<&str> = order.iter().map(|name| get(name)).collect();
                match family {
                    "liteserver_worker_startup_duration_seconds" => {
                        let _ = WORKER_STARTUP_DURATION.remove_label_values(&values);
                    }
                    "liteserver_worker_recycles_total" => {
                        let _ = WORKER_RECYCLES_TOTAL.remove_label_values(&values);
                    }
                    "liteserver_worker_crashes_total" => {
                        let _ = WORKER_CRASHES_TOTAL.remove_label_values(&values);
                    }
                    "liteserver_worker_crash_signals_total" => {
                        let _ = WORKER_CRASH_SIGNALS_TOTAL.remove_label_values(&values);
                    }
                    "liteserver_tokens_input_total" => {
                        let _ = TOKENS_INPUT_TOTAL.remove_label_values(&values);
                    }
                    "liteserver_tokens_output_total" => {
                        let _ = TOKENS_OUTPUT_TOTAL.remove_label_values(&values);
                    }
                    "liteserver_streaming_tpot_seconds" => {
                        let _ = STREAMING_TPOT.remove_label_values(&values);
                    }
                    "liteserver_kv_cache_utilization" => {
                        let _ = KV_CACHE_UTILIZATION.remove_label_values(&values);
                    }
                    _ => {}
                }
            }
        }
    };
    remove(
        "liteserver_worker_startup_duration_seconds",
        &["model", "version"],
    );
    remove(
        "liteserver_worker_recycles_total",
        &["model", "version", "reason"],
    );
    remove("liteserver_worker_crashes_total", &["model", "version"]);
    remove(
        "liteserver_worker_crash_signals_total",
        &["model", "version", "signal"],
    );
    remove("liteserver_tokens_input_total", &["model", "version"]);
    remove("liteserver_tokens_output_total", &["model", "version"]);
    remove(
        "liteserver_streaming_tpot_seconds",
        &["model", "version", "protocol"],
    );
    remove("liteserver_kv_cache_utilization", &["model", "version"]);

    let mut latest = KV_LATEST.lock().unwrap_or_else(|e| e.into_inner());
    latest.remove(&(model.to_string(), version.to_string()));
    let max = latest.values().copied().fold(f64::NAN, f64::max);
    let gie = GIE_KV_CACHE.read().unwrap_or_else(|e| e.into_inner());
    for gauge in gie.values() {
        gauge.set(max);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::prometheus::{gather_metrics, record_worker_metrics};
    use liteserver_proto::liteserver::Metrics;

    #[test]
    fn test_derive_tpot_divides_decode_window_by_remaining_tokens() {
        let tpot = derive_tpot(1.0, 0.2, 5).expect("5 tokens over 0.8s decode is measurable");
        assert!((tpot - 0.2).abs() < 1e-12, "got {tpot}");
        // Exactly two tokens: the single decode interval is the whole TPOT.
        let tpot = derive_tpot(0.3, 0.2, 2).expect("two tokens is the minimum");
        assert!((tpot - 0.1).abs() < 1e-12, "got {tpot}");
    }

    #[test]
    fn test_derive_tpot_guards() {
        // Fewer than two output tokens: TTFT is the whole latency, no TPOT.
        assert_eq!(derive_tpot(1.0, 0.2, 1), None);
        assert_eq!(derive_tpot(1.0, 0.2, 0), None);
        // Closed before the recorded TTFT (client cancel / clock skew).
        assert_eq!(derive_tpot(0.1, 0.2, 5), None);
        // Invalid duration / TTFT never fabricate a value.
        assert_eq!(derive_tpot(f64::NAN, 0.2, 5), None);
        assert_eq!(derive_tpot(1.0, f64::INFINITY, 5), None);
        assert_eq!(derive_tpot(1.0, -0.1, 5), None);
    }

    #[test]
    #[serial_test::serial(gie_metrics)]
    fn test_record_worker_metrics_records_exact_usage_and_kv() {
        let model = "exact_usage_m";
        let version = "1";
        let before_in = TOKENS_INPUT_TOTAL
            .with_label_values(&[model, version])
            .get();
        let before_out = TOKENS_OUTPUT_TOTAL
            .with_label_values(&[model, version])
            .get();

        record_worker_metrics(
            model,
            version,
            Some(&Metrics {
                prefill_ms: 0.0,
                decode_ms: 0.0,
                tokens_generated: 0,
                gauges: vec![],
                counters: vec![],
                histograms: vec![],
                accelerator: vec![],
                input_tokens: Some(12),
                output_tokens: Some(7),
                kv_cache_utilization: Some(0.5),
            }),
        );

        assert_eq!(
            TOKENS_INPUT_TOTAL
                .with_label_values(&[model, version])
                .get(),
            before_in + 12.0
        );
        assert_eq!(
            TOKENS_OUTPUT_TOTAL
                .with_label_values(&[model, version])
                .get(),
            before_out + 7.0
        );
        assert_eq!(
            KV_CACHE_UTILIZATION
                .with_label_values(&[model, version])
                .get(),
            0.5
        );
    }

    #[test]
    #[serial_test::serial(gie_metrics)]
    fn test_record_worker_metrics_skips_absent_and_negative_usage() {
        let model = "exact_skip_m";
        let version = "1";

        record_worker_metrics(
            model,
            version,
            Some(&Metrics {
                prefill_ms: 0.0,
                decode_ms: 0.0,
                tokens_generated: 0,
                gauges: vec![],
                counters: vec![],
                histograms: vec![],
                accelerator: vec![],
                input_tokens: Some(-3),
                output_tokens: None,
                kv_cache_utilization: None,
            }),
        );

        // Checked before touching the token families below: an empty label
        // pair lookup itself creates a zero series.
        assert!(
            !gather_metrics().contains(model),
            "absent KV usage and absent/negative tokens must not create a series"
        );
        assert_eq!(
            TOKENS_INPUT_TOTAL
                .with_label_values(&[model, version])
                .get(),
            0.0,
            "negative usage must be skipped, not clamped into a bogus count"
        );
        assert_eq!(
            TOKENS_OUTPUT_TOTAL
                .with_label_values(&[model, version])
                .get(),
            0.0,
            "absent usage must stay absent"
        );
    }

    // ===== GIE/EPP metric semantic alignment =====

    #[test]
    #[serial_test::serial(gie_metrics)]
    fn should_expose_total_queued_requests_under_configured_namespace() {
        use crate::metrics::prometheus::{gather_metrics, inc_queue_depth, register_gie_metrics};
        register_gie_metrics("gie_p21a").unwrap();
        let model = "gie_q_model";
        let version = "1";
        inc_queue_depth(model, version);
        let output = gather_metrics();
        assert!(
            output
                .contains("gie_p21a:total_queued_requests{model=\"gie_q_model\",version=\"1\"} 1"),
            "GIE TotalQueuedRequests gauge missing or wrong value: {}",
            output
        );
    }

    #[test]
    #[serial_test::serial(gie_metrics)]
    fn should_mirror_queue_depth_inc_and_dec_into_gie_gauge() {
        use crate::metrics::prometheus::{
            dec_queue_depth, gather_metrics, inc_queue_depth, register_gie_metrics,
        };
        register_gie_metrics("gie_p21b").unwrap();
        let model = "gie_m_model";
        let version = "1";
        inc_queue_depth(model, version);
        inc_queue_depth(model, version);
        dec_queue_depth(model, version);
        let output = gather_metrics();
        assert!(
            output
                .contains("gie_p21b:total_queued_requests{model=\"gie_m_model\",version=\"1\"} 1"),
            "the mirror must track inc/dec to the current depth: {output}"
        );
    }

    #[test]
    #[serial_test::serial(gie_metrics)]
    fn should_expose_kv_cache_utilization_as_nan() {
        use crate::metrics::prometheus::{gather_metrics, register_gie_metrics};
        // lite-server has no KV-cache concept — report N/A (NaN).
        register_gie_metrics("gie_p21c").unwrap();
        let output = gather_metrics();
        assert!(
            output.contains("gie_p21c:kv_cache_utilization NaN"),
            "KVCacheUtilization must be exposed as NaN (N/A): {}",
            output
        );
    }

    #[test]
    fn should_reject_invalid_metric_namespace() {
        use crate::metrics::prometheus::register_gie_metrics;
        assert!(
            register_gie_metrics("").is_err(),
            "empty namespace must be rejected"
        );
        assert!(
            register_gie_metrics("9bad").is_err(),
            "leading digit must be rejected"
        );
        assert!(
            register_gie_metrics("bad-name").is_err(),
            "dash must be rejected"
        );
    }

    #[test]
    fn test_bound_http_method_closed_allowlist() {
        for method in ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"] {
            assert_eq!(bound_http_method(method), method);
        }
        for method in ["M-SEARCH", "get", "TRACE", "CONNECT", "PRI", "", "G ET"] {
            assert_eq!(
                bound_http_method(method),
                "other",
                "{method:?} must collapse to the bounded `other` label"
            );
        }
    }

    #[test]
    fn test_record_http_route_bounds_custom_method_to_other() {
        use crate::metrics::prometheus::{gather_metrics, register_metrics};
        let _ = register_metrics();

        let route = "/info";
        let other = || HTTP_ROUTE_REQUESTS_TOTAL.with_label_values(&[route, "other", "599"]);
        let before = other().get();

        record_http_route("/info", "M-SEARCH", 599, 0.001);

        let out = gather_metrics();
        assert!(
            !out.contains("method=\"M-SEARCH\""),
            "a custom verb must never become a Prometheus label value: {out}"
        );
        assert!(
            other().get() >= before + 1.0,
            "custom verbs must be bucketed under the bounded `other` label"
        );

        // Standard methods keep their established label values.
        let get = || HTTP_ROUTE_REQUESTS_TOTAL.with_label_values(&[route, "GET", "200"]);
        let before_get = get().get();
        record_http_route("/info", "GET", 200, 0.001);
        assert!(
            get().get() >= before_get + 1.0,
            "standard methods must keep their existing label value"
        );
    }
}
