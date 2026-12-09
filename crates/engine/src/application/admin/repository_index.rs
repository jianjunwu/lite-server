//! Repository index joined with the registry lifecycle: the on-disk scan
//! ([`scan_repository`]) says what exists, the registry says what is
//! actually serving. The join produces one transport-neutral row per disk
//! entry so the HTTP (and any future) adapter renders `state`/`reason`
//! without re-deriving the serving predicate.

use super::catalog::{scan_repository, RepositoryEntry, RepositoryEntryKind};
use super::AdminUseCase;
use crate::registry::types::VersionStatus;

/// Serving state of one repository-index row. `Ready` maps to the wire
/// `READY` and means the version takes traffic right now; everything else
/// is `Unavailable`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RepositoryIndexState {
    Ready,
    Unavailable,
}

impl RepositoryIndexState {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ready => "READY",
            Self::Unavailable => "UNAVAILABLE",
        }
    }
}

/// One repository-index row: the disk facts plus the joined lifecycle
/// state. `version` is `None` for `.lma` artifacts.
pub struct RepositoryIndexEntry {
    pub name: String,
    pub version: Option<String>,
    pub path: String,
    pub has_config: bool,
    pub kind: RepositoryEntryKind,
    pub artifact_source: Option<String>,
    pub state: RepositoryIndexState,
    /// Why the row is unavailable: the registered lifecycle word for a
    /// loaded version, or `not loaded` for a disk-only version or an
    /// artifact. Empty when the row is READY.
    pub reason: &'static str,
}

/// Reason vocabulary for the registered lifecycle states — stable
/// snake_case words matching the `VersionStatus` serde names, so operators
/// can correlate the index with every other status surface. The match is
/// exhaustive on purpose: a new lifecycle state must pick its word here
/// instead of silently falling into a catch-all.
fn lifecycle_reason(status: VersionStatus) -> &'static str {
    match status {
        VersionStatus::Pending => "pending",
        VersionStatus::Loading => "loading",
        VersionStatus::WarmingUp => "warming_up",
        VersionStatus::Ready | VersionStatus::Impaired => "",
        VersionStatus::Degraded => "degraded",
        VersionStatus::Failed => "failed",
        VersionStatus::Unloading => "unloading",
    }
}

/// Join one disk row with the registry. Only a row that names a concrete
/// version may consult the registry: an `.lma` artifact has `version: None`
/// and must never inherit a state from a same-named active version —
/// presence on disk is not evidence of a loaded, serving version.
fn join_state(
    registry: &crate::registry::ModelRegistry,
    entry: &RepositoryEntry,
) -> (RepositoryIndexState, &'static str) {
    let status = entry
        .version
        .as_deref()
        .and_then(|v| registry.get(&entry.name, Some(v)))
        .map(|mv| mv.status);
    match status {
        Some(status) if status.is_serving() => (RepositoryIndexState::Ready, ""),
        Some(status) => (RepositoryIndexState::Unavailable, lifecycle_reason(status)),
        None => (RepositoryIndexState::Unavailable, "not loaded"),
    }
}

impl AdminUseCase {
    /// The repository index: the disk scan joined with the registry
    /// lifecycle. Entry order is the scan order; the join never reorders,
    /// drops, or renames rows.
    pub async fn repository_index(&self) -> Vec<RepositoryIndexEntry> {
        scan_repository(&self.repo_path)
            .await
            .into_iter()
            .map(|entry| {
                let (state, reason) = join_state(&self.registry, &entry);
                RepositoryIndexEntry {
                    name: entry.name,
                    version: entry.version,
                    path: entry.path,
                    has_config: entry.has_config,
                    kind: entry.kind,
                    artifact_source: entry.artifact_source,
                    state,
                    reason,
                }
            })
            .collect()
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

    fn use_case(registry: Arc<ModelRegistry>, repo: PathBuf) -> AdminUseCase {
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo.clone(),
            queue,
            "warn".to_string(),
            callback_runner.clone(),
        ));
        AdminUseCase::new(
            registry,
            worker_manager,
            Config::default(),
            repo,
            CliOverrides::default(),
            Arc::new(AtomicBool::new(false)),
            callback_runner,
        )
    }

    fn unique_repo(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "lite-server-index-join-{}-{}-{}",
            tag,
            std::process::id(),
            uuid::Uuid::new_v4()
        ))
    }

    async fn write_version_dir(repo: &std::path::Path, model: &str, version: &str) {
        let dir = repo.join(model).join(version);
        tokio::fs::create_dir_all(&dir).await.unwrap();
        tokio::fs::write(dir.join("model.py"), "x = 1")
            .await
            .unwrap();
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

    fn find<'a>(
        rows: &'a [RepositoryIndexEntry],
        name: &str,
        version: Option<&str>,
    ) -> &'a RepositoryIndexEntry {
        rows.iter()
            .find(|r| r.name == name && r.version.as_deref() == version)
            .unwrap_or_else(|| panic!("row {name}/{version:?} must be listed"))
    }

    /// Every registered lifecycle state maps to the documented
    /// state/reason pair: `Ready` and `Impaired` serve traffic and report
    /// READY with an empty reason; every other state reports UNAVAILABLE
    /// with its snake_case lifecycle word.
    #[tokio::test]
    async fn every_version_status_maps_to_the_documented_state_and_reason() {
        let repo = unique_repo("statuses");
        let registry = Arc::new(ModelRegistry::new());
        let cases: Vec<(VersionStatus, Option<&'static str>)> = vec![
            (VersionStatus::Pending, Some("pending")),
            (VersionStatus::Loading, Some("loading")),
            (VersionStatus::WarmingUp, Some("warming_up")),
            (VersionStatus::Ready, None),
            (VersionStatus::Impaired, None),
            (VersionStatus::Degraded, Some("degraded")),
            (VersionStatus::Failed, Some("failed")),
            (VersionStatus::Unloading, Some("unloading")),
        ];
        for (i, (status, _)) in cases.iter().enumerate() {
            let version = (i + 1).to_string();
            write_version_dir(&repo, "m", &version).await;
            register(&registry, "m", &version);
            registry.set_status("m", &version, *status).unwrap();
        }
        let uc = use_case(registry, repo.clone());

        let rows = uc.repository_index().await;
        assert_eq!(rows.len(), cases.len());
        for (i, (status, reason)) in cases.iter().enumerate() {
            let version = (i + 1).to_string();
            let row = find(&rows, "m", Some(&version));
            match reason {
                None => {
                    assert_eq!(
                        row.state,
                        RepositoryIndexState::Ready,
                        "{status:?} must report READY"
                    );
                    assert_eq!(row.reason, "", "READY rows carry an empty reason");
                }
                Some(word) => {
                    assert_eq!(
                        row.state,
                        RepositoryIndexState::Unavailable,
                        "{status:?} must report UNAVAILABLE"
                    );
                    assert_eq!(row.reason, *word, "{status:?} reason");
                }
            }
            assert_eq!(
                row.state.as_str(),
                if reason.is_none() {
                    "READY"
                } else {
                    "UNAVAILABLE"
                }
            );
        }

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }

    /// A version directory that exists on disk but was never registered is
    /// UNAVAILABLE with reason `not loaded` — disk presence is not
    /// evidence of a serving worker.
    #[tokio::test]
    async fn disk_only_version_is_unavailable_not_loaded() {
        let repo = unique_repo("diskonly");
        write_version_dir(&repo, "ghost", "1").await;
        let uc = use_case(Arc::new(ModelRegistry::new()), repo.clone());

        let rows = uc.repository_index().await;
        let row = find(&rows, "ghost", Some("1"));
        assert_eq!(row.state, RepositoryIndexState::Unavailable);
        assert_eq!(row.reason, "not loaded");

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }

    /// An `.lma` artifact must never inherit a READY state from a
    /// same-named active version: the artifact row has `version: None`, so
    /// the join has nothing to look up and reports `not loaded`.
    #[tokio::test]
    async fn artifact_never_inherits_state_from_a_same_named_active_version() {
        let repo = unique_repo("artifact");
        write_version_dir(&repo, "twin", "1").await;
        tokio::fs::write(repo.join("twin.lma"), b"fake")
            .await
            .unwrap();
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "twin", "1");
        registry.mark_ready("twin", "1").unwrap();
        registry.activate_version("twin", "1").unwrap();
        let uc = use_case(registry, repo.clone());

        let rows = uc.repository_index().await;
        let version_row = find(&rows, "twin", Some("1"));
        assert_eq!(version_row.state, RepositoryIndexState::Ready);
        assert_eq!(version_row.reason, "");

        let artifact_row = find(&rows, "twin", None);
        assert_eq!(
            artifact_row.state,
            RepositoryIndexState::Unavailable,
            "the artifact must not inherit READY from the active version"
        );
        assert_eq!(artifact_row.reason, "not loaded");
        assert_eq!(artifact_row.kind, RepositoryEntryKind::Artifact);

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }

    /// The join preserves scan order and every disk fact of the row.
    #[tokio::test]
    async fn join_preserves_scan_order_and_disk_facts() {
        let repo = unique_repo("order");
        write_version_dir(&repo, "a", "1").await;
        write_version_dir(&repo, "a", "2").await;
        tokio::fs::write(repo.join("a_v9.lma"), b"fake")
            .await
            .unwrap();
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "a", "1");
        registry.mark_ready("a", "1").unwrap();
        let uc = use_case(registry, repo.clone());

        let scanned = scan_repository(&repo).await;
        let rows = uc.repository_index().await;
        assert_eq!(rows.len(), scanned.len());
        for (row, disk) in rows.iter().zip(scanned.iter()) {
            assert_eq!(row.name, disk.name);
            assert_eq!(row.version, disk.version);
            assert_eq!(row.path, disk.path);
            assert_eq!(row.has_config, disk.has_config);
            assert_eq!(row.kind, disk.kind);
            assert_eq!(row.artifact_source, disk.artifact_source);
        }

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }
}
