//! Metric-name/label contract: labels stay low-cardinality.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use lite_server::metrics::prometheus::{register_metrics, REGISTRY};

#[test]
fn metric_labels_do_not_carry_high_cardinality_keys() {
    register_metrics().expect("metrics register once");

    // Per-request identity or raw paths in a label would make the series
    // unbounded; correlation belongs in traces/logs instead.
    let forbidden = [
        "request_id",
        "user_id",
        "trace_id",
        "span_id",
        "path",
        "url_path",
        "raw_path",
    ];

    for family in REGISTRY.gather() {
        for metric in family.get_metric() {
            for label in metric.get_label() {
                assert!(
                    !forbidden.contains(&label.get_name()),
                    "metric {} carries high-cardinality label {}",
                    family.get_name(),
                    label.get_name()
                );
            }
        }
    }
}
