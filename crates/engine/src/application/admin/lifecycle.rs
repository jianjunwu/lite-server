//! Repository lifecycle control plane: version/model deletion, batch retire,
//! and the config-to-disk drift report.
//!
//! Shared by the HTTP handlers and the gRPC admin RPCs so both adapters run
//! one implementation. The use case owns no transport types.

use super::uploads::{model_op_lock, version_op_lock};
use super::AdminUseCase;
use crate::callback::Protocol;
use crate::error::AppError;
use crate::request_context::RequestContext;
use std::collections::BTreeSet;
use tracing::{error, info, warn};

// ===== Delete Version =====

/// Remove the linked artifacts of a deleted version — the
/// scanner-placed root `.lma` and the `.artifacts/` copy. Both use
/// the packer output naming convention `{name}_v{version}.lma`. Returns
/// the paths actually removed (for the audit record).
pub async fn remove_linked_artifacts(
    repo_path: &std::path::Path,
    model_name: &str,
    version: &str,
) -> Vec<String> {
    let artifact_name = format!("{}_v{}.lma", model_name, version);
    let mut removed = Vec::new();
    for dir in [repo_path.to_path_buf(), repo_path.join(".artifacts")] {
        let path = dir.join(&artifact_name);
        if path.is_file() && tokio::fs::remove_file(&path).await.is_ok() {
            removed.push(path.display().to_string());
        }
    }
    removed
}

/// Remove swap-backup residue `.{name}.old-*` directories inside
/// `parent` (swap semantics — at the repo root for model swaps, in
/// the model dir for version swaps). A deleted model/version must take
/// its backups with it: the startup sweep restores target-missing
/// backups, which would otherwise resurrect the deleted tree (the same
/// threat the linked-artifact cleanup addresses). Returns the paths
/// actually removed (for the audit record).
async fn remove_swap_backups(parent: &std::path::Path, name: &str) -> Vec<String> {
    let mut removed = Vec::new();
    let prefix = format!(".{}.old-", name);
    let Ok(mut entries) = tokio::fs::read_dir(parent).await else {
        return removed;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(fname) = path.file_name().map(|n| n.to_string_lossy().to_string()) else {
            continue;
        };
        if fname.starts_with(&prefix) && tokio::fs::remove_dir_all(&path).await.is_ok() {
            removed.push(path.display().to_string());
        }
    }
    removed
}

/// Shared delete-version logic (HTTP handler, batch delete and the
/// gRPC DeleteVersion RPC all funnel through here). Unloads the worker if
/// loaded, removes the version directory, cleans the linked artifacts
/// and emits the control-plane audit. Returns the audit detail string.
impl AdminUseCase {
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] for an invalid model/version name,
    /// [`AppError::Conflict`] when the version is active and `force` is
    /// false, any error from force-terminating workers after a failed
    /// graceful unload, and [`AppError::Io`] when the directory removal
    /// fails.
    pub async fn delete_version(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        version: &str,
        force: bool,
    ) -> Result<String, AppError> {
        crate::validation::model_id(model_name)?;
        crate::validation::version_id(version)?;

        // Whole-model-delete serialization (lock order: model lock first, then
        // the version mutex — never the reverse): delete_model_core holds the
        // model WRITE guard across its directory removal, so this READ guard
        // closes the delete-model vs delete-version dir-removal race.
        let model_lock = model_op_lock(model_name);
        let _model_guard = model_lock.read().await;

        // Serialize against concurrent uploads of the same version:
        // finalize_upload holds this lock across its exists-check + commit +
        // artifact housekeeping + auto-load. The guard must cover the WHOLE
        // impl — unload, directory removal, artifact/swap-backup cleanup — not
        // just the remove_dir_all: an upload committing mid-delete would
        // otherwise leave a live worker running on a swapped-out directory,
        // and a delete running mid-auto-load would remove the directory before
        // the version was registered (or unload a version the load had just
        // brought up).
        let version_lock = version_op_lock(model_name, version).await;
        let _version_guard = version_lock.lock().await;

        info!(model = %model_name, version = %version, "delete version requested");
        // Capture the active pin BEFORE unload — unload clears it via
        // registry.remove (auto-fallback may already have moved the pointer).
        let was_active = self.registry.active_version(model_name).as_deref() == Some(version);
        // Deleting the active version is an accident-prone, traffic-shaping
        // mutation — refuse by default, force overrides (then logs the
        // resulting active state below).
        if was_active && !force {
            Err(AppError::Conflict(format!(
                "version {} of model {} is the active version; pass ?force=true to override",
                version, model_name
            )))?;
        }
        let was_loaded = self.registry.get(model_name, Some(version)).is_some();

        // Unload first if loaded. A failed graceful unload must not block
        // the delete — escalate to force termination so no live worker
        // survives on a deleted directory.
        if was_loaded {
            if let Err(e) = self
                .worker_manager
                .unload_model(model_name, Some(version))
                .await
            {
                error!(
                    model = %model_name, version = %version, error = %e,
                    "graceful unload failed during delete; force-terminating workers"
                );
                self.worker_manager
                    .force_unload_version(model_name, version)
                    .await?;
            }
        }

        // Linked artifact cleanup — the scanner-placed root .lma and the
        // .artifacts/ copy would otherwise resurrect the version on restart.
        // The version-level swap backup (.{v}.old-*) is the same kind of
        // resurrection vector — the startup sweep restores target-missing
        // backups. These sweeps run BEFORE the directory removal (same order as
        // delete_model_core): they target paths outside the version dir, so
        // neither a failed removal nor a process death / cancellation between
        // the two awaits can leave a resurrection vector behind.
        let mut linked = remove_linked_artifacts(&self.repo_path, model_name, version).await;
        linked.extend(remove_swap_backups(&self.repo_path.join(model_name), version).await);

        // Delete the version directory (idempotent when absent).
        let version_dir = self.repo_path.join(model_name).join(version);
        if version_dir.exists() {
            tokio::fs::remove_dir_all(&version_dir)
                .await
                .map_err(AppError::Io)?;
        }

        // Clear a pin naming the deleted version even when it was never loaded.
        // A snapshot restore seeds pins for version directories on disk, so an
        // unloaded version can be active; the unload path (the only other pin
        // cleanup) does not run for it. Conditional removal leaves a pin that
        // unload already moved to a fallback version untouched.
        self.registry.deactivate_if(model_name, version);

        // Deleting the active version is a traffic-shaping event — make the
        // resulting active state explicit in the logs.
        if was_active {
            match self.registry.active_version(model_name) {
                Some(v) => info!(
                    model = %model_name, version = %version, new_active = %v,
                    "deleted active version; active pointer fell back to another ready version"
                ),
                None => warn!(
                    model = %model_name, version = %version,
                    "deleted active version; no active version remains"
                ),
            }
        }

        let details = if linked.is_empty() {
            "deleted".to_string()
        } else {
            format!("deleted; linked artifacts removed: {}", linked.join(", "))
        };

        // Rewrite the registry snapshot so a later re-upload of the same
        // version cannot inherit the deleted version's stale strategy/pins.
        // The rewrite is post-commit housekeeping — its failure must not
        // mask the delete that already happened (a 500 here would misreport
        // reality, and the batch delete would list it under `failed`).
        if self.config.server.cache_registry {
            if let Err(e) = crate::registry::cache::save(&self.registry, &self.repo_path).await {
                warn!(
                    model = %model_name, version = %version, error = %e,
                    "registry snapshot rewrite after delete failed"
                );
            }
        }

        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "delete",
            model_name,
            Some(version),
            &details,
        );

        Ok(details)
    }
}

// ===== Repository Drift =====

/// Configured version set for a model — the explicit references
/// (versions_to_load / default_version / weights keys), adjusted for the
/// dynamic load policies the same way reconcile computes its target
/// ("all" = every disk version, "latest" = the highest disk version).
pub fn configured_versions(
    strategy: Option<&crate::config::ModelStrategyConfig>,
    disk: &[String],
) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    let Some(s) = strategy else { return set };
    set.extend(s.versions_to_load.iter().cloned());
    if let Some(d) = &s.default_version {
        set.insert(d.clone());
    }
    if let Some(w) = &s.weights {
        set.extend(w.keys().cloned());
    }
    match s.load_policy.as_str() {
        "all" => set.extend(disk.iter().cloned()),
        "latest" => {
            if let Some(latest) = crate::application::model_repository::pick_latest_version(disk) {
                set.insert(latest);
            }
        }
        _ => {}
    }
    set
}

/// Model directories on disk (dot-prefixed entries skipped).
async fn disk_models(repo_path: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(mut entries) = tokio::fs::read_dir(repo_path).await else {
        return out;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if let Some(name) = path.file_name().map(|n| n.to_string_lossy().to_string()) {
            if !name.starts_with('.') {
                out.push(name);
            }
        }
    }
    out
}

/// Recursive size of a directory (iterative — async fn recursion needs
/// boxing). Missing dir = 0. Symlinks are NEVER followed and not
/// counted — a symlinked cycle would multiply-count the same files and an
/// escaping link would roam outside the repository.
pub async fn dir_size_bytes(path: &std::path::Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(mut entries) = tokio::fs::read_dir(&dir).await else {
            continue;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            // file_type() does not follow symlinks (unlike Path::is_dir).
            let Ok(ft) = entry.file_type().await else {
                continue;
            };
            if ft.is_dir() {
                stack.push(entry.path());
            } else if ft.is_file() {
                if let Ok(md) = entry.metadata().await {
                    total += md.len();
                }
            }
        }
    }
    total
}

/// (model, version) pairs referenced by any ensemble chain node on disk.
/// Parsed structurally — a chain referencing a deleted version must still
/// be REPORTED here, which is exactly what this endpoint exists for.
async fn ensemble_referenced_pairs(repo_path: &std::path::Path) -> BTreeSet<(String, String)> {
    let mut refs = BTreeSet::new();
    for model in disk_models(repo_path).await {
        for version in disk_versions(repo_path, &model).await {
            let cfg_path = repo_path.join(&model).join(&version).join("config.yaml");
            let Ok(content) = tokio::fs::read_to_string(&cfg_path).await else {
                continue;
            };
            if !crate::config::config_content_is_ensemble(&content) {
                continue;
            }
            let Ok(cfg) = serde_yaml::from_str::<crate::ensemble::EnsembleConfig>(&content) else {
                continue;
            };
            let mut steps: Vec<&crate::ensemble::EnsembleStepRaw> =
                cfg.ensemble.steps.iter().collect();
            if let Some(dags) = &cfg.ensemble.dags {
                for set in dags.values() {
                    steps.extend(set.steps.iter());
                }
            }
            for step in steps {
                if let Some(v) = &step.version {
                    refs.insert((step.model.clone(), v.clone()));
                }
            }
        }
    }
    refs
}

/// A configured version that is absent on disk.
pub struct DriftMissingEntry {
    pub model: String,
    pub version: String,
}

/// A disk version nothing references, with decision-support hints.
pub struct DriftDiskEntry {
    pub model: String,
    pub version: String,
    pub size_bytes: u64,
    pub ensemble_referenced: bool,
}

/// Config↔disk drift report (read-only; shared by the HTTP handler and
/// the gRPC RepositoryDrift RPC). `configured_missing` lists versions the
/// configuration references but that are absent on disk;
/// `on_disk_unconfigured` lists disk versions nothing references (retire
/// candidates in explicit mode), with size and ensemble-chain-reference
/// hints to support the decision. `model_filter: None` = whole repository
/// (HTTP); `Some(name)` = a single model (gRPC optional field).
impl AdminUseCase {
    /// # Errors
    ///
    /// Infallible as written — disk probes are best-effort; the `Result`
    /// keeps parity with the other admin cores.
    pub async fn repository_drift(
        &self,
        model_filter: Option<&str>,
    ) -> Result<(Vec<DriftMissingEntry>, Vec<DriftDiskEntry>), AppError> {
        let orch = &self.config.orchestration;
        let ensemble_refs = ensemble_referenced_pairs(&self.repo_path).await;

        let mut names: BTreeSet<String> = BTreeSet::new();
        match model_filter {
            Some(name) => {
                names.insert(name.to_string());
            }
            None => {
                names.extend(orch.load_models.iter().cloned());
                names.extend(orch.models.iter().map(|s| s.name.clone()));
                names.extend(disk_models(&self.repo_path).await);
            }
        }

        let mut configured_missing: Vec<DriftMissingEntry> = Vec::new();
        let mut on_disk_unconfigured: Vec<DriftDiskEntry> = Vec::new();
        for name in names {
            let disk = disk_versions(&self.repo_path, &name).await;
            let disk_set: BTreeSet<String> = disk.iter().cloned().collect();
            let strategy = orch.models.iter().find(|s| s.name == name);
            let in_scope = orch.load_models.iter().any(|m| m == &name) || strategy.is_some();
            let configured: BTreeSet<String> = match strategy {
                // Legacy: a load_models entry without a strategy loads every
                // disk version, so nothing can be missing or unconfigured.
                None if in_scope => disk_set.clone(),
                _ => configured_versions(strategy, &disk),
            };

            for v in configured.difference(&disk_set) {
                configured_missing.push(DriftMissingEntry {
                    model: name.clone(),
                    version: v.clone(),
                });
            }
            for v in &disk {
                if configured.contains(v) {
                    continue;
                }
                on_disk_unconfigured.push(DriftDiskEntry {
                    model: name.clone(),
                    version: v.clone(),
                    size_bytes: dir_size_bytes(&self.repo_path.join(&name).join(v)).await,
                    ensemble_referenced: ensemble_refs.contains(&(name.clone(), v.clone())),
                });
            }
        }

        configured_missing.sort_by(|a, b| (&a.model, &a.version).cmp(&(&b.model, &b.version)));
        on_disk_unconfigured.sort_by(|a, b| (&a.model, &a.version).cmp(&(&b.model, &b.version)));

        Ok((configured_missing, on_disk_unconfigured))
    }
}

// ===== Delete Versions (batch retire) =====

/// Versions to delete for `keep=N` — all but the N highest. Semver-
/// lenient comparison (same parser as `load_policy: latest`); versions that
/// do not parse count as lowest and are deleted first.
pub fn versions_to_delete_keep(versions: &[String], keep: usize) -> Vec<String> {
    if versions.len() <= keep {
        return Vec::new();
    }
    let mut ranked: Vec<(&String, Option<semver::Version>)> = versions
        .iter()
        .map(|v| {
            (
                v,
                crate::application::model_repository::parse_lenient_semver(v),
            )
        })
        .collect();
    ranked.sort_by(|a, b| a.1.cmp(&b.1));
    ranked
        .iter()
        .take(versions.len() - keep)
        .map(|(v, _)| (*v).clone())
        .collect()
}

/// Disk versions of a model directory — same acceptance rule as
/// scan_repository: `model.py` present, or an ensemble `config.yaml`.
/// Dot-prefixed entries (staging leftovers) are skipped.
async fn disk_versions(repo_path: &std::path::Path, model_name: &str) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(mut entries) = tokio::fs::read_dir(repo_path.join(model_name)).await else {
        return out;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().map(|n| n.to_string_lossy().to_string()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let mut is_ensemble = false;
        let config_yaml = path.join("config.yaml");
        if config_yaml.exists() {
            if let Ok(content) = tokio::fs::read_to_string(&config_yaml).await {
                is_ensemble = crate::config::config_content_is_ensemble(&content);
            }
        }
        if path.join("model.py").exists() || is_ensemble {
            out.push(name);
        }
    }
    out
}

/// Shared batch-retire core (HTTP handler + gRPC DeleteVersions RPC).
/// Partial-failure semantics: per-version results; any success wins, only
/// an all-failure batch is an error (returned as `Err`).
// allow: the audit context (access_control/cx/protocol) is shared with the
// sibling delete cores — same shape, one more semantic param (keep/versions).
#[allow(clippy::too_many_arguments)]
impl AdminUseCase {
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] when `keep` is 0, the body carries
    /// neither or both selectors, or a listed version is invalid, and
    /// [`AppError::Internal`] when every targeted version failed to delete
    /// (the message summarizes the per-version failures).
    pub async fn delete_versions(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        keep: Option<usize>,
        versions: Option<Vec<String>>,
        force: bool,
    ) -> Result<(Vec<String>, Vec<(String, String)>), AppError> {
        crate::validation::model_id(model_name)?;

        let to_delete: Vec<String> = match (keep, versions) {
            (Some(keep), None) => {
                if keep == 0 {
                    Err(AppError::Validation("keep must be >= 1".to_string()))?;
                }
                versions_to_delete_keep(&disk_versions(&self.repo_path, model_name).await, keep)
            }
            (None, Some(versions)) => {
                for v in &versions {
                    crate::validation::version_id(v)?;
                }
                versions
            }
            _ => {
                return Err(AppError::Validation(
                    "body must contain either \"keep\" or \"versions\"".to_string(),
                ));
            }
        };

        let mut deleted: Vec<String> = Vec::new();
        let mut failed: Vec<(String, String)> = Vec::new();
        for version in to_delete {
            match self
                .delete_version(access_control, cx, protocol, model_name, &version, force)
                .await
            {
                Ok(_) => deleted.push(version),
                Err(e) => failed.push((version, e.to_string())),
            }
        }

        if deleted.is_empty() && !failed.is_empty() {
            let summary = failed
                .iter()
                .map(|(v, e)| format!("{}: {}", v, e))
                .collect::<Vec<_>>()
                .join("; ");
            Err(AppError::Internal(format!(
                "all {} version(s) failed to delete: {}",
                failed.len(),
                summary
            )))?;
        }

        Ok((deleted, failed))
    }
}

// ===== Delete Model =====

/// Remove every linked artifact of a model — all
/// `.artifacts/{name}_v*.lma` copies plus root `{name}_v*.lma` files
/// (filename-convention matching). Returns the paths
/// actually removed (for the audit record).
pub async fn remove_model_artifacts(repo_path: &std::path::Path, model_name: &str) -> Vec<String> {
    let mut removed = Vec::new();
    for dir in [repo_path.to_path_buf(), repo_path.join(".artifacts")] {
        let Ok(mut entries) = tokio::fs::read_dir(&dir).await else {
            continue;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(fname) = path.file_name().map(|n| n.to_string_lossy().to_string()) else {
                continue;
            };
            if !artifact_belongs_to(&fname, model_name) {
                continue;
            }
            if tokio::fs::remove_file(&path).await.is_ok() {
                removed.push(path.display().to_string());
            }
        }
    }
    removed
}

/// True when `fname` follows the packer convention `{name}_v{version}.lma`
/// with `model_name` as the name. Both identifiers may contain `_`
/// (validation.rs IDENTIFIER_RE), so the convention is ambiguous on its own:
/// `llama_v2_v3.lma` parses either as model `llama` version `2_v3` or as
/// model `llama_v2` version `3`. Ownership is resolved the way the name is
/// built back up — the *last* `_v` in the stem is the separator — so a stem
/// is ours only when no `_v` follows ours. A plain prefix match would take
/// `llama_v2`'s artifacts away with `llama`'s delete, and a root `.lma` is
/// exactly the kind of resurrection vector the cleanup removes.
fn artifact_belongs_to(fname: &str, model_name: &str) -> bool {
    let Some(stem) = fname.strip_suffix(".lma") else {
        return false; // not a packer artifact
    };
    let Some(version) = stem.strip_prefix(&format!("{}_v", model_name)) else {
        return false;
    };
    !version.is_empty() && !version.contains("_v")
}

/// Shared whole-model delete core (HTTP handler + gRPC DeleteModel
/// RPC). Returns the audit detail string.
impl AdminUseCase {
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] for an invalid model name,
    /// [`AppError::Conflict`] when a version is active and `force` is
    /// false, any error from force-terminating workers after a failed
    /// graceful unload, and [`AppError::Io`] when the directory removal
    /// fails.
    pub async fn delete_model(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        force: bool,
    ) -> Result<String, AppError> {
        crate::validation::model_id(model_name)?;

        // Serialize against in-flight uploads of any version of this model:
        // finalize_upload and delete_version_impl hold the model READ guard
        // (across commit + auto-load / removal), so this WRITE guard means no
        // upload can commit after the delete and resurrect the model on disk +
        // registry. Tokio's RwLock is write-preferring — the delete does not
        // starve behind a stream of reads.
        let model_lock = model_op_lock(model_name);
        let _model_guard = model_lock.write().await;

        info!(model = %model_name, "delete model requested");
        // Whole-model delete is the biggest accident surface — refuse while
        // an active version exists unless forced.
        if self.registry.active_version(model_name).is_some() && !force {
            Err(AppError::Conflict(format!(
                "model {} has an active version; pass ?force=true to override",
                model_name
            )))?;
        }

        // Unload every loaded version (registry-driven — disk-only versions are
        // covered by the directory removal below).
        let loaded: Vec<String> = self
            .registry
            .list_versions(model_name)
            .iter()
            .map(|mv| mv.version.to_string())
            .collect();
        for version in &loaded {
            // Parity with delete_version_impl: a failed graceful unload
            // escalates to force termination — no live worker may survive on a
            // deleted directory.
            if let Err(e) = self
                .worker_manager
                .unload_model(model_name, Some(version))
                .await
            {
                error!(
                    model = %model_name, version = %version, error = %e,
                    "graceful unload failed during model delete; force-terminating workers"
                );
                self.worker_manager
                    .force_unload_version(model_name, version)
                    .await?;
            }
        }

        // Linked artifacts — root .lma files would resurrect the model via
        // auto-unpack on restart; .artifacts/ copies are handled too.
        // The root-level swap backup (.{name}.old-*) is the same kind of
        // resurrection vector — the startup sweep restores target-missing
        // backups. These sweeps run BEFORE the directory removal: they target
        // paths outside the model dir, so a failed removal cannot leave
        // resurrection vectors behind.
        let mut removed = remove_model_artifacts(&self.repo_path, model_name).await;
        removed.extend(remove_swap_backups(&self.repo_path, model_name).await);

        // Delete the whole model directory (idempotent when absent).
        let model_dir = self.repo_path.join(model_name);
        if model_dir.exists() {
            tokio::fs::remove_dir_all(&model_dir)
                .await
                .map_err(AppError::Io)?;
        }

        // Drop the model's active pin unconditionally: a pin may name a version
        // that was never loaded, so the unload loop above never cleared it, and
        // the snapshot would otherwise re-persist a pin for a deleted model.
        self.registry.deactivate(model_name);

        let details = if removed.is_empty() {
            "model deleted".to_string()
        } else {
            format!(
                "model deleted; linked artifacts removed: {}",
                removed.join(", ")
            )
        };

        // Same snapshot rewrite as the version-level delete — no ghost
        // strategy/pins for the deleted model. Best-effort housekeeping —
        // a rewrite failure must not mask the committed delete.
        if self.config.server.cache_registry {
            if let Err(e) = crate::registry::cache::save(&self.registry, &self.repo_path).await {
                warn!(
                    model = %model_name, error = %e,
                    "registry snapshot rewrite after model delete failed"
                );
            }
        }

        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "delete_model",
            model_name,
            None,
            &details,
        );

        Ok(details)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access_control::AccessControl;
    use crate::callback::CallbackRunner;
    use crate::config::{CliOverrides, Config};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "lite-server-lifecycle-test-{tag}-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn use_case(repo: PathBuf) -> AdminUseCase {
        let registry = Arc::new(ModelRegistry::new());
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

    /// File-less repository layout for a single version, matching the scan
    /// acceptance rule (`model.py` present).
    fn seed_version(repo: &Path, model: &str, version: &str) {
        let dir = repo.join(model).join(version);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("model.py"), b"x = 1").unwrap();
    }

    /// A snapshot pin can name a version the server never loaded: restore seeds
    /// a pin whenever the version directory exists. Deleting that version used
    /// to clear the pin only through the unload path, which is gated on the
    /// version being loaded, so the directory vanished while the pin kept
    /// resolving bare requests to the deleted version.
    #[tokio::test]
    async fn delete_version_clears_a_pin_for_an_unloaded_version() {
        let repo = TempDir::new("delete-pin-version");
        let model = format!("ghost-{}", uuid::Uuid::new_v4());
        let version = "1";
        seed_version(repo.path(), &model, version);

        let uc = use_case(repo.path().to_path_buf());
        uc.registry.force_pin_active_version(&model, version);
        assert!(
            uc.registry.get(&model, Some(version)).is_none(),
            "the pin must name a version that is not loaded"
        );

        uc.delete_version(
            &AccessControl::default(),
            None,
            Protocol::Http,
            &model,
            version,
            true,
        )
        .await
        .unwrap();

        assert!(
            !repo.path().join(&model).join(version).exists(),
            "the version directory must be removed"
        );
        assert_ne!(
            uc.registry.active_version(&model).as_deref(),
            Some(version),
            "a deleted version must not stay pinned as active"
        );
    }

    /// `delete_model` must clear a pin that names a version absent from the
    /// loaded-version list — the prior unload loop never visits it, so the
    /// model directory was removed while the pin survived (and was persisted).
    #[tokio::test]
    async fn delete_model_clears_a_pin_for_an_unloaded_version() {
        let repo = TempDir::new("delete-pin-model");
        let model = format!("ghost-model-{}", uuid::Uuid::new_v4());
        seed_version(repo.path(), &model, "1");

        let uc = use_case(repo.path().to_path_buf());
        uc.registry.force_pin_active_version(&model, "1");

        uc.delete_model(
            &AccessControl::default(),
            None,
            Protocol::Http,
            &model,
            true,
        )
        .await
        .unwrap();

        assert!(
            !repo.path().join(&model).exists(),
            "the model directory must be removed"
        );
        assert_eq!(
            uc.registry.active_version(&model),
            None,
            "a deleted model must not keep an active-version pin"
        );
    }
}
