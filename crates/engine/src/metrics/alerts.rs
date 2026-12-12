use serde::Serialize;

use super::aggregator::{now_secs, TimelineAggregator};

// ---------------------------------------------------------------------------
// Alerts
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize)]
pub struct Alert {
    pub model: String,
    pub version: String,
    pub rule: String,
    pub message: String,
    pub severity: String, // warning | critical
    pub timestamp: f64,
    pub value: f64,
    pub threshold: f64,
}

pub struct AlertEngine {
    thresholds: AlertThresholds,
}

#[derive(Clone, Copy)]
pub struct AlertThresholds {
    pub queue_depth_warning: i64,
    pub queue_depth_critical: i64,
    pub p99_ms_warning: f64,
    pub p99_ms_critical: f64,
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
    /// 0 disables the rule.
    pub worker_rss_mb_warning: f64,
    pub worker_rss_mb_critical: f64,
    /// 0 disables the rule.
    pub ttft_p99_ms_warning: f64,
    pub ttft_p99_ms_critical: f64,
    /// 0 disables the rule.
    pub tbt_p99_ms_warning: f64,
    pub tbt_p99_ms_critical: f64,
}

impl Default for AlertThresholds {
    fn default() -> Self {
        Self::from(&crate::config::AlertsConfig::default())
    }
}

impl From<&crate::config::AlertsConfig> for AlertThresholds {
    fn from(cfg: &crate::config::AlertsConfig) -> Self {
        Self {
            queue_depth_warning: cfg.queue_depth_warning,
            queue_depth_critical: cfg.queue_depth_critical,
            p99_ms_warning: cfg.p99_ms_warning,
            p99_ms_critical: cfg.p99_ms_critical,
            error_ratio_warning: cfg.error_ratio_warning,
            error_ratio_critical: cfg.error_ratio_critical,
            retries_per_s_warning: cfg.retries_per_s_warning,
            retries_per_s_critical: cfg.retries_per_s_critical,
            ejections_per_s_warning: cfg.ejections_per_s_warning,
            ejections_per_s_critical: cfg.ejections_per_s_critical,
            stream_errors_per_s_warning: cfg.stream_errors_per_s_warning,
            stream_errors_per_s_critical: cfg.stream_errors_per_s_critical,
            warmup_failures_per_s_warning: cfg.warmup_failures_per_s_warning,
            warmup_failures_per_s_critical: cfg.warmup_failures_per_s_critical,
            load_failures_per_s_warning: cfg.load_failures_per_s_warning,
            load_failures_per_s_critical: cfg.load_failures_per_s_critical,
            respawn_failures_per_s_warning: cfg.respawn_failures_per_s_warning,
            respawn_failures_per_s_critical: cfg.respawn_failures_per_s_critical,
            worker_rss_mb_warning: cfg.worker_rss_mb_warning,
            worker_rss_mb_critical: cfg.worker_rss_mb_critical,
            ttft_p99_ms_warning: cfg.ttft_p99_ms_warning,
            ttft_p99_ms_critical: cfg.ttft_p99_ms_critical,
            tbt_p99_ms_warning: cfg.tbt_p99_ms_warning,
            tbt_p99_ms_critical: cfg.tbt_p99_ms_critical,
        }
    }
}

impl AlertEngine {
    pub fn new(thresholds: AlertThresholds) -> Self {
        Self { thresholds }
    }

    pub async fn evaluate(&self, timeline: &TimelineAggregator) -> Vec<Alert> {
        let mut alerts = Vec::new();
        let now = now_secs();

        for snapshot in timeline.all_snapshots().await {
            if let Some(latest) = snapshot.entries.last() {
                // Queue depth alerts
                if latest.queue_depth >= self.thresholds.queue_depth_critical {
                    alerts.push(Alert {
                        model: snapshot.model.clone(),
                        version: snapshot.version.clone(),
                        rule: "queue_depth".to_string(),
                        message: format!(
                            "Queue depth {} exceeds critical threshold {}",
                            latest.queue_depth, self.thresholds.queue_depth_critical
                        ),
                        severity: "critical".to_string(),
                        timestamp: now,
                        value: latest.queue_depth as f64,
                        threshold: self.thresholds.queue_depth_critical as f64,
                    });
                } else if latest.queue_depth >= self.thresholds.queue_depth_warning {
                    alerts.push(Alert {
                        model: snapshot.model.clone(),
                        version: snapshot.version.clone(),
                        rule: "queue_depth".to_string(),
                        message: format!(
                            "Queue depth {} exceeds warning threshold {}",
                            latest.queue_depth, self.thresholds.queue_depth_warning
                        ),
                        severity: "warning".to_string(),
                        timestamp: now,
                        value: latest.queue_depth as f64,
                        threshold: self.thresholds.queue_depth_warning as f64,
                    });
                }

                // P99 latency alerts
                if latest.p99_ms >= self.thresholds.p99_ms_critical {
                    alerts.push(Alert {
                        model: snapshot.model.clone(),
                        version: snapshot.version.clone(),
                        rule: "p99_ms".to_string(),
                        message: format!(
                            "P99 latency {:.1}ms exceeds critical threshold {:.1}ms",
                            latest.p99_ms, self.thresholds.p99_ms_critical
                        ),
                        severity: "critical".to_string(),
                        timestamp: now,
                        value: latest.p99_ms,
                        threshold: self.thresholds.p99_ms_critical,
                    });
                } else if latest.p99_ms >= self.thresholds.p99_ms_warning {
                    alerts.push(Alert {
                        model: snapshot.model.clone(),
                        version: snapshot.version.clone(),
                        rule: "p99_ms".to_string(),
                        message: format!(
                            "P99 latency {:.1}ms exceeds warning threshold {:.1}ms",
                            latest.p99_ms, self.thresholds.p99_ms_warning
                        ),
                        severity: "warning".to_string(),
                        timestamp: now,
                        value: latest.p99_ms,
                        threshold: self.thresholds.p99_ms_warning,
                    });
                }

                // Counter- and histogram-derived rules. The error ratio
                // treats an error rate with no successful throughput as 100%
                // via the epsilon denominator, so a failing model cannot hide
                // behind a zero qps.
                let error_ratio = latest.errors_per_s / latest.qps.max(0.001);
                let t = &self.thresholds;
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "error_ratio",
                    "error ratio",
                    error_ratio,
                    t.error_ratio_warning,
                    t.error_ratio_critical,
                    "",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "retries_per_s",
                    "retries rate",
                    latest.retries_per_s,
                    t.retries_per_s_warning,
                    t.retries_per_s_critical,
                    "/s",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "ejections_per_s",
                    "ejection rate",
                    latest.ejections_per_s,
                    t.ejections_per_s_warning,
                    t.ejections_per_s_critical,
                    "/s",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "stream_errors_per_s",
                    "stream error rate",
                    latest.stream_errors_per_s,
                    t.stream_errors_per_s_warning,
                    t.stream_errors_per_s_critical,
                    "/s",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "warmup_failures_per_s",
                    "warmup failure rate",
                    latest.warmup_failures_per_s,
                    t.warmup_failures_per_s_warning,
                    t.warmup_failures_per_s_critical,
                    "/s",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "load_failures_per_s",
                    "load failure rate",
                    latest.load_failures_per_s,
                    t.load_failures_per_s_warning,
                    t.load_failures_per_s_critical,
                    "/s",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "respawn_failures_per_s",
                    "respawn failure rate",
                    latest.respawn_failures_per_s,
                    t.respawn_failures_per_s_warning,
                    t.respawn_failures_per_s_critical,
                    "/s",
                    false,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "worker_rss_mb",
                    "worker RSS",
                    latest.rss_mb,
                    t.worker_rss_mb_warning,
                    t.worker_rss_mb_critical,
                    " MiB",
                    true,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "ttft_p99_ms",
                    "TTFT p99",
                    latest.ttft_p99_ms,
                    t.ttft_p99_ms_warning,
                    t.ttft_p99_ms_critical,
                    " ms",
                    true,
                );
                self.push_threshold_alert(
                    &mut alerts,
                    &snapshot.model,
                    &snapshot.version,
                    now,
                    "tbt_p99_ms",
                    "TBT p99",
                    latest.tbt_p99_ms,
                    t.tbt_p99_ms_warning,
                    t.tbt_p99_ms_critical,
                    " ms",
                    true,
                );
            }
        }

        alerts
    }

    /// Emit one threshold rule's alert at the highest severity the value
    /// reaches. `zero_disables` marks rules whose thresholds use 0 as the
    /// off switch (RSS/TTFT/TBT); for the rate rules 0 is a valid threshold.
    #[allow(clippy::too_many_arguments)]
    fn push_threshold_alert(
        &self,
        alerts: &mut Vec<Alert>,
        model: &str,
        version: &str,
        now: f64,
        rule: &str,
        label: &str,
        value: f64,
        warning: f64,
        critical: f64,
        unit: &str,
        zero_disables: bool,
    ) {
        let (severity, threshold) = if zero_disables {
            if warning <= 0.0 && critical <= 0.0 {
                return;
            }
            if critical > 0.0 && value >= critical {
                ("critical", critical)
            } else if warning > 0.0 && value >= warning {
                ("warning", warning)
            } else {
                return;
            }
        } else if value >= critical {
            ("critical", critical)
        } else if value >= warning {
            ("warning", warning)
        } else {
            return;
        };
        alerts.push(Alert {
            model: model.to_string(),
            version: version.to_string(),
            rule: rule.to_string(),
            message: format!(
                "{label} {value:.2}{unit} exceeds {severity} threshold {threshold:.2}{unit}"
            ),
            severity: severity.to_string(),
            timestamp: now,
            value,
            threshold,
        });
    }
}
