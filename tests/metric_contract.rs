//! Metric-name/label contract: labels stay low-cardinality.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Once;

use lite_server::metrics::prometheus::{register_metrics, REGISTRY};

/// Both contract tests read the same process-global registry; the first call
/// registers, a concurrent sibling sees `AlreadyReg` and is fine with it.
fn register_once() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        let _ = register_metrics();
    });
}

#[test]
fn metric_labels_do_not_carry_high_cardinality_keys() {
    register_once();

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

/// Metric names and label names are part of the operator contract: renaming
/// or adding a label is a breaking change for dashboards and alerts. Freeze
/// the declared set so the change is visible in review.
#[test]
fn metric_family_and_label_names_are_frozen() {
    register_once();

    let mut contract: Vec<String> = REGISTRY
        .gather()
        .iter()
        .map(|family| {
            let mut labels: Vec<&str> = family
                .get_metric()
                .iter()
                .flat_map(|metric| metric.get_label().iter().map(|label| label.get_name()))
                .collect();
            labels.sort_unstable();
            labels.dedup();
            format!("{} [{}]", family.get_name(), labels.join(","))
        })
        .collect();
    contract.sort();
    insta::assert_snapshot!(contract.join("\n"));
}
