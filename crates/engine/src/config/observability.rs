use serde::{Deserialize, Serialize};

/// Readiness rollup policy for `/readyz` and the aggregate gRPC health
/// service. `Any` preserves the historical behavior: one serving version is
/// enough. `All` requires every loaded version to be serving, which suits
/// single-model deployments and canary rollouts where a failed side model
/// must not hide behind a healthy one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ReadinessPolicy {
    #[default]
    Any,
    All,
}

/// Health-probe configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthConfig {
    /// `any` (default) or `all`; see [`ReadinessPolicy`].
    pub readiness_policy: ReadinessPolicy,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            readiness_policy: ReadinessPolicy::Any,
        }
    }
}

/// /alerts evaluation thresholds (queue depth, p99 latency, and the
/// counter/histogram-derived timeline signals).
/// `features.alerts` remains the on/off switch — this section only tunes the
/// values. Defaults preserve the legacy hardcoded AlertThresholds so existing
/// deployments see no behavior change; the newer thresholds ship with
/// non-zero defaults except the RSS/TTFT/TBT rules, where 0 disables.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertsConfig {
    pub queue_depth_warning: i64,
    pub queue_depth_critical: i64,
    pub p99_ms_warning: f64,
    pub p99_ms_critical: f64,
    /// Error ratio = errors_per_s / max(qps, epsilon); 0.05 = 5%.
    pub error_ratio_warning: f64,
    pub error_ratio_critical: f64,
    pub retries_per_s_warning: f64,
    pub retries_per_s_critical: f64,
    pub ejections_per_s_warning: f64,
    pub ejections_per_s_critical: f64,
    pub stream_errors_per_s_warning: f64,
    pub stream_errors_per_s_critical: f64,
    pub warmup_failures_per_s_warning: f64,
    pub warmup_failures_per_s_critical: f64,
    pub load_failures_per_s_warning: f64,
    pub load_failures_per_s_critical: f64,
    pub respawn_failures_per_s_warning: f64,
    pub respawn_failures_per_s_critical: f64,
    /// Per-version live-worker RSS in MiB; 0 disables the rule.
    pub worker_rss_mb_warning: f64,
    pub worker_rss_mb_critical: f64,
    /// Stream p99 in milliseconds; 0 disables the rule.
    pub ttft_p99_ms_warning: f64,
    pub ttft_p99_ms_critical: f64,
    pub tbt_p99_ms_warning: f64,
    pub tbt_p99_ms_critical: f64,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            queue_depth_warning: 100,
            queue_depth_critical: 500,
            p99_ms_warning: 500.0,
            p99_ms_critical: 2000.0,
            error_ratio_warning: 0.05,
            error_ratio_critical: 0.2,
            retries_per_s_warning: 1.0,
            retries_per_s_critical: 10.0,
            ejections_per_s_warning: 0.1,
            ejections_per_s_critical: 1.0,
            stream_errors_per_s_warning: 1.0,
            stream_errors_per_s_critical: 10.0,
            warmup_failures_per_s_warning: 0.01,
            warmup_failures_per_s_critical: 0.1,
            load_failures_per_s_warning: 0.01,
            load_failures_per_s_critical: 0.1,
            respawn_failures_per_s_warning: 0.01,
            respawn_failures_per_s_critical: 0.1,
            worker_rss_mb_warning: 0.0,
            worker_rss_mb_critical: 0.0,
            ttft_p99_ms_warning: 0.0,
            ttft_p99_ms_critical: 0.0,
            tbt_p99_ms_warning: 0.0,
            tbt_p99_ms_critical: 0.0,
        }
    }
}

/// Log output encoding. `Text` is the historical human-readable line format;
/// `Json` emits one JSON object per event (stdout and both file sinks) for
/// log shippers such as Loki, Elastic, and CloudWatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}
