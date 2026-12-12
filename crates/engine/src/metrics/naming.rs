//! Prometheus naming policy.
//!
//! Every native family and every worker-declared custom family shares one
//! prefix so scrapes and dashboards can rely on a single namespace. Keeping
//! the construction here rather than at each registration site is what lets
//! the registry-wide guard test treat the prefix as an invariant.

/// Single source of truth for the metric-name namespace.
pub(crate) const METRIC_NAME_PREFIX: &str = "liteserver_";

/// Registered family name for a worker declaration. Gauge and histogram
/// families are `{prefix}{name}`; counter families must end in `_total`, but a
/// declared name that already follows that convention is not doubled.
///
/// `None` means the metric type is unknown. The worker counts no per-type
/// ordinal for an unknown type either, so the caller can skip it symmetrically.
pub(crate) fn custom_family_name(name: &str, metric_type: &str) -> Option<String> {
    match metric_type {
        "gauge" | "histogram" => Some(format!("{METRIC_NAME_PREFIX}{name}")),
        "counter" => {
            let stem = name.strip_suffix("_total").unwrap_or(name);
            Some(format!("{METRIC_NAME_PREFIX}{stem}_total"))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::custom_family_name;

    #[test]
    fn prefixes_gauges_and_histograms() {
        assert_eq!(
            custom_family_name("queue_len", "gauge").as_deref(),
            Some("liteserver_queue_len")
        );
        assert_eq!(
            custom_family_name("latency_seconds", "histogram").as_deref(),
            Some("liteserver_latency_seconds")
        );
    }

    #[test]
    fn appends_total_to_counters() {
        assert_eq!(
            custom_family_name("requests", "counter").as_deref(),
            Some("liteserver_requests_total")
        );
    }

    #[test]
    fn does_not_double_the_total_suffix() {
        // A worker already following the Prometheus convention (`*_total`)
        // must not export a doubled `..._total_total` family (the demo model's
        // `predictions_total` used to surface that way).
        assert_eq!(
            custom_family_name("predictions_total", "counter").as_deref(),
            Some("liteserver_predictions_total")
        );
    }

    #[test]
    fn rejects_unknown_types() {
        assert_eq!(custom_family_name("x", "summary"), None);
    }
}
