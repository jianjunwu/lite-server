pub mod accelerator;
pub mod aggregator;
pub mod alerts;
pub mod naming;
pub mod observability;
pub mod prometheus;
pub mod request_stats;
mod stream_close;

#[cfg(test)]
mod tests {
    use super::naming::METRIC_NAME_PREFIX;
    use super::prometheus::{register_metrics, REGISTRY};

    /// Registry-wide naming guard: every family must live under the shared
    /// `liteserver_` namespace. The GIE/EPP compatibility families are the sole
    /// documented exception — their deployment-configurable `{namespace}:name`
    /// shape mirrors autoscaler semantics and intentionally escapes the prefix.
    ///
    /// Serialized with the custom-metric tests because they register dynamic
    /// families into the same process-global registry.
    #[test]
    #[serial_test::serial(custom_metrics)]
    fn every_registered_metric_family_uses_the_shared_prefix() {
        // AlreadyReg on a repeat run is fine: the first caller registered them.
        let _ = register_metrics();
        for family in REGISTRY.gather() {
            let name = family.name();
            assert!(
                name.starts_with(METRIC_NAME_PREFIX) || name.contains(':'),
                "metric family `{name}` escapes the `{METRIC_NAME_PREFIX}` namespace \
                 (only GIE/EPP `namespace:name` compat families may omit it)"
            );
        }
    }
}
