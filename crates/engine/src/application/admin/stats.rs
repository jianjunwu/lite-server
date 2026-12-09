//! Transport-neutral model-statistics facts (Triton parity).
//!
//! `model_stats` assembles the numbers behind the admin stats surfaces —
//! gRPC `GetModelStats` today, the HTTP `/stats` routes next — from the
//! engine's metric series, so every transport renders the same facts
//! instead of re-reading Prometheus vectors. Version resolution is
//! literally `model_worker_ejections` (reused, not re-implemented): an
//! unknown model without a version yields an empty list, an explicit
//! unknown version errors `VersionNotFound`.

use super::{AdminUseCase, VersionWorkerEjections};
use crate::error::AppError;
use crate::metrics::{prometheus, request_stats};

/// Count + cumulative duration (nanoseconds) of one stats block. `total_ns`
/// is a saturating conversion of the histogram's f64 seconds sum — never
/// negative, never a conversion panic.
pub struct OutcomeFacts {
    pub count: u64,
    pub total_ns: u64,
}

impl OutcomeFacts {
    fn from_histogram(totals: (u64, f64)) -> Self {
        Self {
            count: totals.0,
            total_ns: request_stats::secs_to_ns_saturating(totals.1),
        }
    }
}

/// One worker slot's stats facts. `healthy` is the ejection flag only
/// (gRPC GetModelStats semantics); `inference_count` is the per-worker
/// dispatch counter.
pub struct WorkerStatsFacts {
    pub healthy: bool,
    pub inference_count: u64,
}

/// All stats facts for one loaded (model, version).
pub struct VersionStatsFacts {
    pub version: String,
    /// Σ `liteserver_requests_total` across the status families.
    pub inference_count: u64,
    /// Mean of `liteserver_request_duration_seconds` in milliseconds
    /// (0.0 with zero samples).
    pub avg_duration_ms: f64,
    pub queue_depth: i64,
    pub workers: Vec<WorkerStatsFacts>,
    /// Executed batch count (`liteserver_batch_size` sample count).
    pub execution_count: u64,
    /// Epoch milliseconds of the most recent request end; `None` before
    /// the first request.
    pub last_inference_ms: Option<u64>,
    /// Terminal-outcome split of the end-to-end duration.
    pub success: OutcomeFacts,
    pub fail: OutcomeFacts,
    /// Queue wait (submission → first dispatch).
    pub queue: OutcomeFacts,
    /// Worker round-trip per attempt — a retried request contributes one
    /// sample per attempt, so this is not per-request latency.
    pub compute_infer: OutcomeFacts,
}

impl AdminUseCase {
    /// Model-statistics facts per target version. `version` selects one
    /// loaded version (erroring `VersionNotFound` when absent); `None`
    /// targets every loaded version and yields an empty list for an
    /// unknown model — identical resolution to `model_worker_ejections`,
    /// which this method reuses for the target set and worker slots.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::VersionNotFound`] when the named version is not
    /// loaded.
    pub fn model_stats(
        &self,
        model_name: &str,
        version: Option<&str>,
    ) -> Result<Vec<VersionStatsFacts>, AppError> {
        let targets = self.model_worker_ejections(model_name, version)?;
        Ok(targets
            .into_iter()
            .map(|target| Self::version_stats_facts(model_name, target))
            .collect())
    }

    fn version_stats_facts(model_name: &str, target: VersionWorkerEjections) -> VersionStatsFacts {
        let version = target.version;
        // inference_count = Σ REQUESTS_TOTAL across status families.
        let mut inference_count = 0u64;
        for fam in ["2xx", "3xx", "4xx", "5xx"] {
            inference_count += prometheus::REQUESTS_TOTAL
                .with_label_values(&[model_name, &version, fam])
                .get() as u64;
        }
        let hist = prometheus::REQUEST_DURATION.with_label_values(&[model_name, &version]);
        let samples = hist.get_sample_count();
        let avg_duration_ms = if samples > 0 {
            hist.get_sample_sum() / samples as f64 * 1000.0
        } else {
            0.0
        };
        let queue_depth = prometheus::QUEUE_DEPTH
            .with_label_values(&[model_name, &version])
            .get() as i64;
        let workers = target
            .ejected
            .iter()
            .enumerate()
            .map(|(i, ejected)| WorkerStatsFacts {
                healthy: !ejected,
                inference_count: prometheus::worker_inference_count(model_name, &version, i),
            })
            .collect();
        VersionStatsFacts {
            execution_count: request_stats::execution_count(model_name, &version),
            last_inference_ms: request_stats::last_inference_epoch_millis(model_name, &version),
            success: OutcomeFacts::from_histogram(request_stats::outcome_totals(
                model_name,
                &version,
                request_stats::RequestOutcome::Success,
            )),
            fail: OutcomeFacts::from_histogram(request_stats::outcome_totals(
                model_name,
                &version,
                request_stats::RequestOutcome::Fail,
            )),
            queue: OutcomeFacts::from_histogram(request_stats::queue_wait_totals(
                model_name, &version,
            )),
            compute_infer: OutcomeFacts::from_histogram(request_stats::inference_duration_totals(
                model_name, &version,
            )),
            version,
            inference_count,
            avg_duration_ms,
            queue_depth,
            workers,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::{CliOverrides, Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn use_case(registry: Arc<ModelRegistry>) -> AdminUseCase {
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            PathBuf::new(),
            queue,
            "warn".to_string(),
            callback_runner.clone(),
        ));
        AdminUseCase::new(
            registry,
            worker_manager,
            Config::default(),
            PathBuf::new(),
            CliOverrides::default(),
            Arc::new(AtomicBool::new(false)),
            callback_runner,
        )
    }

    fn register(registry: &ModelRegistry, model: &str, version: &str) {
        registry
            .register(
                model,
                version,
                ModelConfig::default(),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
    }

    #[test]
    fn model_stats_unknown_model_without_version_is_an_empty_list() {
        let uc = use_case(Arc::new(ModelRegistry::new()));
        let facts = uc.model_stats("ghost", None).unwrap();
        assert!(
            facts.is_empty(),
            "an unknown model must yield an empty stats list (gRPC renders no rows)"
        );
    }

    #[test]
    fn model_stats_explicit_unknown_version_is_not_found() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "stats404_m", "1");
        let uc = use_case(registry);
        assert!(matches!(
            uc.model_stats("stats404_m", Some("9")),
            Err(AppError::VersionNotFound { .. })
        ));
    }

    #[test]
    fn model_stats_aggregates_the_recorded_series() {
        let _ = crate::metrics::prometheus::register_metrics();
        let model = "stats_agg_m";
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, model, "1");
        let uc = use_case(registry);

        crate::metrics::prometheus::record_request_end(model, "1", "2xx", 0.100);
        crate::metrics::prometheus::record_request_end(model, "1", "5xx", 0.050);
        request_stats::observe_queue_wait(model, "1", 0.010);
        request_stats::observe_inference_duration(model, "1", 0.080);
        request_stats::observe_batch_size(model, "1", 4);

        let facts = uc.model_stats(model, Some("1")).unwrap();
        assert_eq!(facts.len(), 1);
        let f = &facts[0];
        assert_eq!(f.version, "1");
        assert_eq!(f.inference_count, 2, "one 2xx + one 5xx request");
        assert!(
            (f.avg_duration_ms - 75.0).abs() < 1e-6,
            "mean of 100ms and 50ms, got {}",
            f.avg_duration_ms
        );
        assert_eq!(f.success.count, 1);
        assert_eq!(f.success.total_ns, 100_000_000);
        assert_eq!(f.fail.count, 1);
        assert_eq!(f.fail.total_ns, 50_000_000);
        assert_eq!(f.queue.count, 1);
        assert_eq!(f.queue.total_ns, 10_000_000);
        assert_eq!(f.compute_infer.count, 1);
        assert_eq!(f.compute_infer.total_ns, 80_000_000);
        assert_eq!(f.execution_count, 1, "one batch observed");
        assert!(f.last_inference_ms.is_some_and(|ms| ms > 0));
        // No workers registered on the registry entry → no worker rows.
        assert!(f.workers.is_empty());
    }

    #[test]
    fn model_stats_without_traffic_returns_zero_facts() {
        let _ = crate::metrics::prometheus::register_metrics();
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "stats_idle_m", "1");
        let uc = use_case(registry);
        let facts = uc.model_stats("stats_idle_m", None).unwrap();
        assert_eq!(facts.len(), 1);
        let f = &facts[0];
        assert_eq!(f.inference_count, 0);
        assert_eq!(f.avg_duration_ms, 0.0);
        assert_eq!(f.success.count, 0);
        assert_eq!(f.success.total_ns, 0);
        assert_eq!(f.fail.count, 0);
        assert_eq!(f.queue.count, 0);
        assert_eq!(f.compute_infer.count, 0);
        assert_eq!(f.execution_count, 0);
        assert_eq!(f.last_inference_ms, None);
    }
}
