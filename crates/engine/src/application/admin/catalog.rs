//! Read-side admin projections: KServe model metadata, model/version
//! listings, readiness answers, per-worker health facts, and the on-disk
//! repository index.
//!
//! Shared by the HTTP handlers and the gRPC admin RPCs so both adapters
//! render one implementation. The use case returns domain facts; each
//! adapter applies its own wire shape — including the health predicate,
//! which intentionally differs between the HTTP and gRPC surfaces.

use super::AdminUseCase;
use crate::error::AppError;
use crate::registry::types::{ModelType, VersionStatus, WorkerStatus};

/// KServe model-metadata projection. `model_type` and
/// `declared` follow the active version when one exists, else the first
/// listed version — admin reads never follow weighted routing.
pub struct ModelMetadata {
    pub name: String,
    pub versions: Vec<String>,
    pub model_type: ModelType,
    /// Tensor metadata the version's workers declared at handshake; empty
    /// when undeclared (ensemble / pre-handshake / worker advertised
    /// nothing) — a legal degradation.
    pub declared: crate::domain::WorkerMetadata,
}

/// One loaded (model, version) row for the list-models surfaces.
pub struct LoadedModelSummary {
    pub name: String,
    pub version: String,
    pub status: VersionStatus,
    pub model_type: ModelType,
    pub workers: usize,
}

/// Per-version overview row: status / active / weight / worker
/// counts / loaded_at (pre-converted to epoch seconds).
pub struct VersionSummary {
    pub version: String,
    pub status: VersionStatus,
    pub active: bool,
    pub weight: u32,
    pub ready_workers: usize,
    pub total_workers: usize,
    pub loaded_at: Option<u64>,
}

/// Multi-version overview for one model, carrying the active pointer.
pub struct ModelVersionList {
    pub name: String,
    pub active_version: Option<String>,
    pub versions: Vec<VersionSummary>,
}

/// Readiness answer. Bare requests resolve to the active version;
/// versioned requests echo the explicit version. Always renderable — a
/// readiness probe answers the boolean even when nothing is active.
pub struct ModelReadyState {
    pub version: Option<String>,
    pub ready: bool,
    pub active_version: Option<String>,
}

/// Liveness facts for one worker slot. The adapters combine them into
/// their own `healthy` verdict: HTTP counts a slot healthy only when it is
/// neither ejected, dead (crash-monitor process exit), nor Stopped; the
/// gRPC surface reports ejection only.
pub struct WorkerHealthFact {
    pub ejected: bool,
    pub dead: bool,
    pub stopped: bool,
}

/// Per-slot liveness facts for one loaded version.
pub struct VersionWorkerHealth {
    pub version: String,
    pub workers: Vec<WorkerHealthFact>,
}

/// Stats-gathering facts for one version (gRPC GetModelStats): the worker
/// slots and their ejection flags (all-false when no queue state exists).
pub struct VersionWorkerEjections {
    pub version: String,
    pub ejected: Vec<bool>,
}

/// One row of the on-disk repository index.
pub struct RepositoryEntry {
    pub name: String,
    /// `None` for `.lma` artifacts: the version lives inside the
    /// package manifest, not the filename.
    pub version: Option<String>,
    pub path: String,
    pub has_config: bool,
    pub kind: RepositoryEntryKind,
    pub artifact_source: Option<String>,
}

/// Repository-index row kind (the wire `type` field).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RepositoryEntryKind {
    Ensemble,
    LitApi,
    Artifact,
}

impl RepositoryEntryKind {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ensemble => "ensemble",
            Self::LitApi => "litapi",
            Self::Artifact => "artifact",
        }
    }
}

impl AdminUseCase {
    /// Spec-shaped model metadata. Errors `ModelNotFound`
    /// when the model has no loaded versions.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when no version of the model is
    /// loaded.
    pub fn model_metadata(&self, model_name: &str) -> Result<ModelMetadata, AppError> {
        let versions = self.registry.list_versions(model_name);
        if versions.is_empty() {
            return Err(AppError::ModelNotFound(model_name.to_string()));
        }
        // platform prefers the active version (admin ops do not follow
        // weighted routing); without an active version the first listed
        // one is used.
        let active = self
            .registry
            .active_version(model_name)
            .and_then(|v| self.registry.get(model_name, Some(&v)));
        let model_type = active
            .as_ref()
            .map(|mv| mv.model_type.clone())
            .or_else(|| versions.first().map(|mv| mv.model_type.clone()))
            .unwrap_or(ModelType::LitAPI);
        // TensorMetadata serializes as exactly the KServe {name, datatype,
        // shape}.
        let declared = active
            .as_ref()
            .and_then(|mv| mv.metadata.clone())
            .or_else(|| versions.first().and_then(|mv| mv.metadata.clone()))
            .unwrap_or_default();
        Ok(ModelMetadata {
            name: model_name.to_string(),
            versions: versions.iter().map(|mv| mv.version.to_string()).collect(),
            model_type,
            declared,
        })
    }

    /// Versioned variant of [`AdminUseCase::model_metadata`]: the
    /// requested version supplies `model_type` and `declared` even when
    /// it is not the active one, while `versions` still lists every
    /// loaded version. Errors `ModelNotFound` when the version is not
    /// loaded.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the requested version of
    /// the model is not loaded.
    pub fn model_metadata_versioned(
        &self,
        model_name: &str,
        version: &str,
    ) -> Result<ModelMetadata, AppError> {
        let versions = self.registry.list_versions(model_name);
        let requested = self
            .registry
            .get(model_name, Some(version))
            .ok_or_else(|| AppError::ModelNotFound(format!("{model_name}/{version}")))?;
        Ok(ModelMetadata {
            name: model_name.to_string(),
            versions: versions.iter().map(|mv| mv.version.to_string()).collect(),
            model_type: requested.model_type.clone(),
            declared: requested.metadata.clone().unwrap_or_default(),
        })
    }

    /// Whether an explicit (model, version) is loaded — the versioned
    /// metadata path's existence gate.
    #[must_use]
    pub fn has_version(&self, model_name: &str, version: &str) -> bool {
        self.registry.get(model_name, Some(version)).is_some()
    }

    /// Every loaded (model, version) with its summary fields.
    #[must_use]
    pub fn loaded_model_summaries(&self) -> Vec<LoadedModelSummary> {
        self.registry
            .list_loaded()
            .into_iter()
            .map(|(name, version, mv)| LoadedModelSummary {
                name,
                version,
                status: mv.status,
                model_type: mv.model_type,
                workers: mv.workers.len(),
            })
            .collect()
    }

    /// Multi-version overview. Errors `ModelNotFound` when the
    /// model has no loaded versions.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when no version of the model is
    /// loaded.
    pub fn version_summaries(&self, model_name: &str) -> Result<ModelVersionList, AppError> {
        let versions = self.registry.list_versions(model_name);
        if versions.is_empty() {
            return Err(AppError::ModelNotFound(model_name.to_string()));
        }
        let active = self.registry.active_version(model_name);
        let versions = versions
            .iter()
            .map(|mv| {
                let ready_workers = mv
                    .workers
                    .iter()
                    .filter(|w| w.status == WorkerStatus::Ready)
                    .count();
                VersionSummary {
                    version: mv.version.to_string(),
                    status: mv.status,
                    active: active.as_deref() == Some(mv.version.as_str()),
                    weight: mv.weight,
                    ready_workers,
                    total_workers: mv.workers.len(),
                    loaded_at: mv
                        .loaded_at
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_secs()),
                }
            })
            .collect();
        Ok(ModelVersionList {
            name: model_name.to_string(),
            active_version: active,
            versions,
        })
    }

    /// Readiness: bare = the active version, versioned = the
    /// explicit version.
    #[must_use]
    pub fn model_ready(&self, model_name: &str, version: Option<&str>) -> ModelReadyState {
        let active_version = self.registry.active_version(model_name);
        match version {
            Some(v) => ModelReadyState {
                version: Some(v.to_string()),
                ready: self.registry.is_ready(model_name, Some(v)),
                active_version,
            },
            None => {
                let ready = active_version
                    .as_deref()
                    .is_some_and(|v| self.registry.is_ready(model_name, Some(v)));
                ModelReadyState {
                    version: active_version.clone(),
                    ready,
                    active_version,
                }
            }
        }
    }

    /// Bare model-health resolution: the router's pick, else the active
    /// pointer (admin ops follow routing, not a per-request canary pin).
    #[must_use]
    pub fn routing_or_active_version(&self, model_name: &str) -> Option<String> {
        self.registry
            .routing_pick(model_name)
            .or_else(|| self.registry.active_version(model_name))
    }

    /// Per-slot liveness facts for a loaded version. A Stopped registry
    /// entry means the crash monitor observed the worker PROCESS exit
    /// (mark_dead + mark_worker_stopped); routing skips such a slot, so the
    /// fact is reported regardless of outlier state. Without an outlier
    /// state (no active queue) ejection/death carry no evidence and stay
    /// false. Errors `ModelNotFound` for an unloaded version.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the version is not loaded.
    pub fn version_worker_health(
        &self,
        model_name: &str,
        version: &str,
    ) -> Result<VersionWorkerHealth, AppError> {
        let mv = self
            .registry
            .get(model_name, Some(version))
            .ok_or_else(|| {
                AppError::ModelNotFound(format!("{} version {}", model_name, version))
            })?;
        let outlier = self
            .worker_manager
            .inference_queue()
            .outlier_state(model_name, version);
        let workers = (0..mv.workers.len())
            .map(|i| WorkerHealthFact {
                ejected: outlier.as_ref().is_some_and(|o| o.is_ejected(i)),
                dead: outlier.as_ref().is_some_and(|o| o.is_dead(i)),
                stopped: mv
                    .workers
                    .get(i)
                    .is_some_and(|w| w.status == WorkerStatus::Stopped),
            })
            .collect();
        Ok(VersionWorkerHealth {
            version: version.to_string(),
            workers,
        })
    }

    /// Per-version worker ejection facts for the stats surface. `version`
    /// selects one loaded version (erroring `VersionNotFound` when absent);
    /// `None` targets every loaded version.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::VersionNotFound`] when the named version is not
    /// loaded.
    pub fn model_worker_ejections(
        &self,
        model_name: &str,
        version: Option<&str>,
    ) -> Result<Vec<VersionWorkerEjections>, AppError> {
        let targets: Vec<String> = match version {
            Some(v) => {
                if self.registry.get(model_name, Some(v)).is_none() {
                    return Err(AppError::version_not_found(model_name, v));
                }
                vec![v.to_string()]
            }
            None => self
                .registry
                .list_versions(model_name)
                .into_iter()
                .map(|mv| mv.version.to_string())
                .collect(),
        };
        let mut out = Vec::with_capacity(targets.len());
        for version in targets {
            let Some(mv) = self.registry.get(model_name, Some(&version)) else {
                continue;
            };
            let outlier = self
                .worker_manager
                .inference_queue()
                .outlier_state(model_name, &version);
            let ejected = (0..mv.workers.len())
                .map(|i| outlier.as_ref().is_some_and(|o| o.is_ejected(i)))
                .collect();
            out.push(VersionWorkerEjections { version, ejected });
        }
        Ok(out)
    }
}

/// Scan the repository root for servable versions and `.lma` artifacts.
/// Dot-prefixed entries (staging dirs, `.artifacts`, VCS dirs) are skipped
/// at both levels — legal model names cannot start with a dot
/// (IDENTIFIER_RE in validation.rs), so they can never be models.
pub async fn scan_repository(repo_path: &std::path::Path) -> Vec<RepositoryEntry> {
    let mut models = Vec::new();
    let mut entries = match tokio::fs::read_dir(repo_path).await {
        Ok(e) => e,
        Err(_) => return models,
    };

    while let Ok(Some(entry)) = entries.next_entry().await {
        let model_dir = entry.path();
        if !model_dir.is_dir() {
            continue;
        }
        let model_name = model_dir
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        if model_name.starts_with('.') {
            continue;
        }

        if let Ok(mut version_entries) = tokio::fs::read_dir(&model_dir).await {
            while let Ok(Some(ventry)) = version_entries.next_entry().await {
                let version_dir = ventry.path();
                if !version_dir.is_dir() {
                    continue;
                }
                let version = version_dir
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string();
                // Same rule as model dirs: dot-prefixed names are staging or
                // backup leftovers, never model versions.
                if version.starts_with('.') {
                    continue;
                }
                let model_py = version_dir.join("model.py");
                let config_yaml = version_dir.join("config.yaml");

                let mut is_ensemble = false;
                if config_yaml.exists() {
                    if let Ok(content) = tokio::fs::read_to_string(&config_yaml).await {
                        is_ensemble = crate::config::config_content_is_ensemble(&content);
                    }
                }

                if model_py.exists() || is_ensemble {
                    models.push(RepositoryEntry {
                        name: model_name.clone(),
                        version: Some(version),
                        path: version_dir.to_string_lossy().to_string(),
                        has_config: config_yaml.exists(),
                        kind: if is_ensemble {
                            RepositoryEntryKind::Ensemble
                        } else {
                            RepositoryEntryKind::LitApi
                        },
                        artifact_source: None,
                    });
                }
            }
        }
    }

    // Scan .lma artifacts
    if let Ok(mut entries) = tokio::fs::read_dir(repo_path).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if path.extension().map(|e| e == "lma").unwrap_or(false) {
                models.push(RepositoryEntry {
                    name: path
                        .file_stem()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string(),
                    version: None,
                    path: path.to_string_lossy().to_string(),
                    has_config: false,
                    kind: RepositoryEntryKind::Artifact,
                    artifact_source: Some(path.to_string_lossy().to_string()),
                });
            }
        }
    }

    models
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::{CliOverrides, Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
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

    fn declared(input: &str) -> crate::domain::WorkerMetadata {
        crate::domain::WorkerMetadata {
            inputs: vec![crate::domain::TensorMetadata {
                name: input.to_string(),
                datatype: "FP32".to_string(),
                shape: vec![-1, 4],
            }],
            outputs: vec![],
        }
    }

    #[test]
    fn model_metadata_unknown_model_is_not_found() {
        let uc = use_case(Arc::new(ModelRegistry::new()));
        assert!(matches!(
            uc.model_metadata("ghost"),
            Err(AppError::ModelNotFound(_))
        ));
        assert!(!uc.has_version("ghost", "1"));
    }

    #[test]
    fn model_metadata_prefers_the_active_versions_declaration() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        register(&registry, "m", "2");
        registry.mark_ready("m", "1").unwrap();
        registry.mark_ready("m", "2").unwrap();
        registry.activate_version("m", "2").unwrap();
        registry.record_worker_metadata("m", "1", declared("standby"));
        registry.record_worker_metadata("m", "2", declared("active"));
        let uc = use_case(registry);

        let meta = uc.model_metadata("m").unwrap();
        let mut versions = meta.versions.clone();
        versions.sort();
        assert_eq!(versions, vec!["1".to_string(), "2".to_string()]);
        assert_eq!(meta.declared.inputs[0].name, "active");
        assert!(uc.has_version("m", "1"));
    }

    #[test]
    fn model_metadata_without_active_falls_back_to_a_listed_version() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        registry.record_worker_metadata("m", "1", declared("only"));
        let uc = use_case(registry);
        let meta = uc.model_metadata("m").unwrap();
        assert_eq!(meta.declared.inputs[0].name, "only");
        assert!(matches!(meta.model_type, ModelType::LitAPI));
    }

    #[test]
    fn model_ready_bare_tracks_the_active_version() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        let uc = use_case(registry.clone());

        // No active version: renderable, not ready.
        let state = uc.model_ready("m", None);
        assert_eq!(state.version, None);
        assert!(!state.ready);

        registry.mark_ready("m", "1").unwrap();
        registry.activate_version("m", "1").unwrap();
        let state = uc.model_ready("m", None);
        assert_eq!(state.version.as_deref(), Some("1"));
        assert!(state.ready);
        assert_eq!(state.active_version.as_deref(), Some("1"));

        // Versioned readiness answers for the explicit version even when
        // it is not the active one.
        register(&registry, "m", "2");
        let state = uc.model_ready("m", Some("2"));
        assert_eq!(state.version.as_deref(), Some("2"));
        assert!(!state.ready);
        assert_eq!(state.active_version.as_deref(), Some("1"));
    }

    #[test]
    fn version_summaries_count_ready_workers_and_mark_active() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        register(&registry, "m", "2");
        registry.mark_ready("m", "1").unwrap();
        registry.activate_version("m", "1").unwrap();
        let uc = use_case(registry);

        let list = uc.version_summaries("m").unwrap();
        assert_eq!(list.active_version.as_deref(), Some("1"));
        assert_eq!(list.versions.len(), 2);
        // Registry listing order is not deterministic — look rows up by
        // version instead of indexing.
        let v1 = list.versions.iter().find(|v| v.version == "1").unwrap();
        assert!(v1.active);
        assert_eq!(v1.status, VersionStatus::Ready);
        assert!(v1.loaded_at.is_some());
        let v2 = list.versions.iter().find(|v| v.version == "2").unwrap();
        assert!(!v2.active);

        assert!(matches!(
            uc.version_summaries("ghost"),
            Err(AppError::ModelNotFound(_))
        ));
    }

    #[test]
    fn loaded_model_summaries_carry_type_and_worker_count() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        let uc = use_case(registry);
        let summaries = uc.loaded_model_summaries();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].name, "m");
        assert_eq!(summaries[0].version, "1");
        assert_eq!(summaries[0].workers, 0);
    }

    #[test]
    fn version_worker_health_unknown_version_is_not_found() {
        let uc = use_case(Arc::new(ModelRegistry::new()));
        assert!(matches!(
            uc.version_worker_health("ghost", "1"),
            Err(AppError::ModelNotFound(_))
        ));
    }

    #[test]
    fn version_worker_health_reports_stopped_slots_without_outlier_state() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        registry
            .set_workers(
                "m",
                "1",
                vec![
                    crate::registry::types::WorkerInfo {
                        worker_id: 0.into(),
                        device: "cpu:0".to_string(),
                        endpoint: "ipc:///tmp/w0.sock".to_string(),
                        pid: Some(1000),
                        status: WorkerStatus::Ready,
                        capacity: None,
                    },
                    crate::registry::types::WorkerInfo {
                        worker_id: 1.into(),
                        device: "cpu:0".to_string(),
                        endpoint: "ipc:///tmp/w1.sock".to_string(),
                        pid: Some(1001),
                        status: WorkerStatus::Stopped,
                        capacity: None,
                    },
                ],
            )
            .unwrap();
        let uc = use_case(registry);

        let health = uc.version_worker_health("m", "1").unwrap();
        assert_eq!(health.workers.len(), 2);
        assert!(!health.workers[0].stopped);
        assert!(!health.workers[0].ejected);
        assert!(health.workers[1].stopped);
    }

    #[test]
    fn model_worker_ejections_validates_the_explicit_version() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        let uc = use_case(registry);
        assert!(matches!(
            uc.model_worker_ejections("m", Some("9")),
            Err(AppError::VersionNotFound { .. })
        ));
        let all = uc.model_worker_ejections("m", None).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].version, "1");
        assert!(all[0].ejected.is_empty());
    }
}
