//! Server health/readiness aggregation shared by the transport adapters.
//!
//! The /readyz, /startupz, /health, and /info handlers render transport
//! responses; the registry rollups, per-model grouping, and timestamp
//! conversion live here so the adapters stay transport-only. The use case
//! owns no axum or tonic types.

use super::AdminUseCase;
use crate::registry::types::{VersionStatus, WorkerStatus};

/// Readiness rollup consumed by /readyz.
pub struct Readiness {
    /// At least one version can serve traffic (`Ready` or `Impaired`).
    pub serving: bool,
    /// Names of models with at least one serving version (deduped).
    pub serving_models: Vec<String>,
}

/// One worker slot's state in the /health summary. `dead` and `ejected` are
/// the live outlier facts; they stay `false` when no queue state exists.
pub struct WorkerSlotHealth {
    pub worker_id: u32,
    pub status: WorkerStatus,
    /// Worker process id when the registry has one; absence means the slot
    /// never reached handshake or its entry has since been cleared.
    pub pid: Option<u32>,
    pub dead: bool,
    pub ejected: bool,
}

/// One version's health in the /health summary. `loaded_at` is pre-converted
/// to epoch seconds so adapters never touch `SystemTime`.
pub struct VersionHealth {
    pub version: String,
    pub status: VersionStatus,
    /// Number of registered worker slots (kept for compatibility; the slot
    /// detail lives in `worker_slots`).
    pub workers: usize,
    /// Per-slot state in worker-id order.
    pub worker_slots: Vec<WorkerSlotHealth>,
    pub loaded_at: Option<u64>,
    /// KServe ModelStatus: failure reason when status == failed.
    pub last_failure: Option<String>,
}

/// A model's versions grouped under their model, carrying the
/// active_version pointer.
pub struct ModelHealth {
    pub name: String,
    pub active_version: Option<String>,
    pub versions: Vec<VersionHealth>,
}

/// Server-wide /health summary; `serving` mirrors the /readyz predicate.
pub struct HealthSummary {
    pub serving: bool,
    pub models: Vec<ModelHealth>,
}

impl AdminUseCase {
    /// /readyz rollup: 200 while at least one version can serve.
    #[must_use]
    pub fn readiness(&self) -> Readiness {
        let status = self.registry.server_status();
        Readiness {
            serving: status.has_serving(),
            serving_models: status.serving_model_names(),
        }
    }

    /// /startupz pending list: versions still initializing, as
    /// `name/version` labels.
    #[must_use]
    pub fn startup_pending(&self) -> Vec<String> {
        self.registry
            .server_status()
            .initializing()
            .into_iter()
            .map(|(name, version)| format!("{name}/{version}"))
            .collect()
    }

    /// /startupz failed list: versions that terminated in `Failed`, as
    /// `name/version` labels.
    #[must_use]
    pub fn startup_failed(&self) -> Vec<String> {
        self.registry
            .server_status()
            .failed()
            .into_iter()
            .map(|(name, version)| format!("{name}/{version}"))
            .collect()
    }

    /// /health summary: per-version entries grouped under their model.
    #[must_use]
    pub fn health_summary(&self) -> HealthSummary {
        let status = self.registry.server_status();
        let mut models: Vec<ModelHealth> = Vec::new();
        for e in &status.entries {
            let worker_slots = self
                .registry
                .get(e.name.as_str(), Some(e.version.as_str()))
                .map(|mv| {
                    let outlier = self
                        .worker_manager
                        .inference_queue()
                        .outlier_state(e.name.as_str(), e.version.as_str());
                    mv.workers
                        .iter()
                        .map(|w| {
                            let idx = w.worker_id.as_u32() as usize;
                            WorkerSlotHealth {
                                worker_id: w.worker_id.as_u32(),
                                status: w.status.clone(),
                                pid: w.pid,
                                dead: outlier.as_ref().is_some_and(|o| o.is_dead(idx)),
                                ejected: outlier.as_ref().is_some_and(|o| o.is_ejected(idx)),
                            }
                        })
                        .collect()
                })
                .unwrap_or_default();
            let version = VersionHealth {
                version: e.version.to_string(),
                status: e.status,
                workers: e.workers,
                worker_slots,
                loaded_at: e
                    .loaded_at
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_secs()),
                last_failure: e.last_failure.clone(),
            };
            // Entries are sorted by (name, version), so a model's versions
            // are contiguous.
            if let Some(last) = models.last_mut() {
                if last.name == e.name.as_str() {
                    last.versions.push(version);
                    continue;
                }
            }
            models.push(ModelHealth {
                name: e.name.to_string(),
                active_version: self.registry.active_version(e.name.as_str()),
                versions: vec![version],
            });
        }
        HealthSummary {
            serving: status.has_serving(),
            models,
        }
    }

    /// (name, version) of every loaded version, for /info.
    #[must_use]
    pub fn loaded_model_versions(&self) -> Vec<(String, String)> {
        self.registry
            .list_loaded()
            .into_iter()
            .map(|(name, version, _)| (name, version))
            .collect()
    }

    /// The active version pointer for a model (the bare-timeline default).
    #[must_use]
    pub fn active_version(&self, model_name: &str) -> Option<String> {
        self.registry.active_version(model_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::{CliOverrides, Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::PathBuf;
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
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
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
    fn readiness_empty_registry_is_not_serving() {
        let uc = use_case(Arc::new(ModelRegistry::new()));
        let readiness = uc.readiness();
        assert!(!readiness.serving);
        assert!(readiness.serving_models.is_empty());
        assert!(uc.startup_pending().is_empty());
        assert!(!uc.health_summary().serving);
    }

    #[test]
    fn readiness_reports_serving_models_and_pending_labels() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m1", "1");
        registry.mark_ready("m1", "1").unwrap();
        register(&registry, "m2", "1"); // stays Pending → initializing
        let uc = use_case(registry);

        let readiness = uc.readiness();
        assert!(readiness.serving);
        assert_eq!(readiness.serving_models, vec!["m1".to_string()]);
        assert_eq!(uc.startup_pending(), vec!["m2/1".to_string()]);
    }

    #[test]
    fn startup_failed_lists_failed_versions_only() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "ok", "1");
        registry.mark_ready("ok", "1").unwrap();
        register(&registry, "bad", "1");
        registry.mark_failed("bad", "1", "cuda oom").unwrap();
        register(&registry, "slow", "1"); // stays Pending
        let uc = use_case(registry);

        assert_eq!(uc.startup_pending(), vec!["slow/1".to_string()]);
        assert_eq!(uc.startup_failed(), vec!["bad/1".to_string()]);
    }

    #[test]
    fn health_summary_groups_contiguous_versions_under_their_model() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m1", "1");
        register(&registry, "m1", "2");
        registry.mark_ready("m1", "1").unwrap();
        registry.mark_ready("m1", "2").unwrap();
        registry.activate_version("m1", "2").unwrap();
        register(&registry, "m2", "1");
        registry.mark_failed("m2", "1", "cuda oom").unwrap();
        registry
            .set_workers(
                "m1",
                "1",
                vec![WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: "ipc:///tmp/health-slot.sock".to_string(),
                    pid: Some(4242),
                    status: WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        let uc = use_case(registry);

        let summary = uc.health_summary();
        assert!(summary.serving);
        assert_eq!(summary.models.len(), 2);

        let m1 = &summary.models[0];
        assert_eq!(m1.name, "m1");
        assert_eq!(m1.active_version.as_deref(), Some("2"));
        assert_eq!(m1.versions.len(), 2);
        assert_eq!(m1.versions[0].version, "1");
        assert_eq!(m1.versions[1].version, "2");
        assert_eq!(m1.versions[0].status, VersionStatus::Ready);
        assert!(m1.versions[0].loaded_at.is_some());
        assert_eq!(m1.versions[0].workers, 1);
        let slot = &m1.versions[0].worker_slots[0];
        assert_eq!(slot.worker_id, 0);
        assert_eq!(slot.status, WorkerStatus::Ready);
        assert_eq!(slot.pid, Some(4242));
        assert!(
            !slot.dead && !slot.ejected,
            "no queue state, no outlier facts"
        );
        assert!(m1.versions[1].worker_slots.is_empty());

        let m2 = &summary.models[1];
        assert_eq!(m2.name, "m2");
        assert_eq!(m2.versions.len(), 1);
        assert_eq!(m2.versions[0].status, VersionStatus::Failed);
        assert_eq!(m2.versions[0].last_failure.as_deref(), Some("cuda oom"));
    }

    #[test]
    fn loaded_model_versions_lists_name_version_pairs() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m1", "1");
        registry.mark_ready("m1", "1").unwrap();
        registry.activate_version("m1", "1").unwrap();
        let uc = use_case(registry);
        assert_eq!(
            uc.loaded_model_versions(),
            vec![("m1".to_string(), "1".to_string())]
        );
        assert_eq!(uc.active_version("m1").as_deref(), Some("1"));
        assert_eq!(uc.active_version("ghost"), None);
    }
}
