pub mod cache;
pub mod types;

use crate::config::{ModelConfig, ModelStrategyConfig};
use crate::error::AppError;
use crate::registry::types::LoadPolicy;
use crate::registry::types::*;
use dashmap::DashMap;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

/// (model_name, load_policy, max_loaded_versions, weights, default_version) row
/// returned by [`ModelRegistry::snapshot_strategies`] — BTreeMap for
/// deterministic JSON key ordering in the cache_registry snapshot.
pub type StrategySnapshot = (
    String,
    LoadPolicy,
    Option<usize>,
    std::collections::BTreeMap<String, u32>,
    Option<String>,
);

#[derive(Debug, Clone)]
pub struct ModelRegistry {
    models: DashMap<String, ModelEntry>,
    active_versions: DashMap<String, String>,
    /// Per-version ensemble dependency sets, recorded when the plan is parsed at
    /// load. `(sub_model, explicit version)`; `None` version = resolved at
    /// execution time. Kept beside the entries rather than inside
    /// `ModelVersion` because it needs no persistence — the deps are re-recorded
    /// on every load, which is exactly when the plan is parsed again.
    ensemble_deps: DashMap<String, Vec<(String, Option<String>)>>,
}

impl ModelRegistry {
    pub fn new() -> Self {
        Self {
            models: DashMap::new(),
            active_versions: DashMap::new(),
            ensemble_deps: DashMap::new(),
        }
    }

    fn ensemble_deps_key(model_name: &str, version: &str) -> String {
        // Neither component may contain `/` (`validation::validate_identifier`),
        // so the join is unambiguous.
        format!("{model_name}/{version}")
    }

    /// Record an ensemble version's dependency set (see the field doc). Called
    /// from the load path right after the plan is parsed.
    pub fn set_ensemble_deps(
        &self,
        model_name: &str,
        version: &str,
        deps: Vec<(String, Option<String>)>,
    ) {
        self.ensemble_deps
            .insert(Self::ensemble_deps_key(model_name, version), deps);
    }

    /// The recorded dependency set, or `None` when this version's plan has not
    /// been parsed yet — `None` means UNKNOWN, not "no dependencies".
    pub fn ensemble_deps(
        &self,
        model_name: &str,
        version: &str,
    ) -> Option<Vec<(String, Option<String>)>> {
        self.ensemble_deps
            .get(&Self::ensemble_deps_key(model_name, version))
            .map(|deps| deps.clone())
    }

    /// Return (name, version, ModelVersion) tuples for all loaded models.
    /// Clones ModelVersion — prefer list_loaded_keys() when only (name, version) needed.
    pub fn list_loaded(&self) -> Vec<(String, String, ModelVersion)> {
        let mut result = Vec::new();
        for entry in self.models.iter() {
            let name = entry.key();
            for (version, mv) in entry.versions.iter() {
                result.push((name.clone(), version.clone(), mv.clone()));
            }
        }
        result
    }

    /// Return (name, version) tuples without cloning ModelVersion.
    /// Intended for hot-path iteration (e.g. timeline sampling).
    pub fn list_loaded_keys(&self) -> Vec<(String, String)> {
        let mut result = Vec::new();
        for entry in self.models.iter() {
            let name = entry.key();
            for version in entry.versions.keys() {
                result.push((name.clone(), version.clone()));
            }
        }
        result
    }

    pub fn list_versions(&self, model_name: &str) -> Vec<ModelVersion> {
        self.models
            .get(model_name)
            .map(|e| e.versions.values().cloned().collect())
            .unwrap_or_default()
    }

    /// All per-model auth policies currently registered (any model, any
    /// version). Backs the unknown-model auth gate — when ANY model
    /// declares `policies.auth`, requests that fail model resolution are
    /// gated so an unauthenticated probe cannot distinguish "no such model"
    /// from "no credentials" (the 404-vs-401 differential leaks model
    /// existence). Only called on the resolution-failure path, so a full
    /// scan is acceptable.
    pub fn all_auth_policies(&self) -> Vec<crate::config::AuthPolicy> {
        let mut out = Vec::new();
        for entry in self.models.iter() {
            for mv in entry.versions.values() {
                if let Some(auth) = &mv.policies.auth {
                    out.push(auth.clone());
                }
            }
        }
        out
    }

    /// True when no model is registered. O(1); used by the file watcher
    /// gate to skip events only when nothing can need reload or unload.
    pub fn is_empty(&self) -> bool {
        self.models.is_empty()
    }

    pub fn get(&self, model_name: &str, version: Option<&str>) -> Option<ModelVersion> {
        let entry = self.models.get(model_name)?;

        let version = match version {
            Some(v) => v.to_string(),
            None => self.active_versions.get(model_name)?.clone(),
        };

        entry.versions.get(&version).cloned()
    }

    /// True when the version can take traffic — `Ready` or `Impaired`
    /// ([`VersionStatus::is_serving`]). This is the gate every request path
    /// asks, so it must agree with the readiness rollups (`has_serving`, the
    /// gRPC health mapping) or a model answers 200 on `/readyz` and 503 on
    /// every inference.
    ///
    /// `Degraded` is NOT serving: it means no worker is left in rotation, and
    /// the outlier breaker cannot recover that on its own.
    pub fn is_ready(&self, model_name: &str, version: Option<&str>) -> bool {
        match self.get(model_name, version) {
            Some(mv) => mv.status.is_serving(),
            None => false,
        }
    }

    /// True iff the model's active version is SERVING (`Ready` or `Impaired`).
    /// A pin seeded by cache_registry restore (`force_pin_active_version`)
    /// bypasses the serving gate, so it is only a hint: when the pinned version
    /// fails to reload (corrupt model.py, missing dependency, worker crash →
    /// `Loading`/`Failed`) the pin is NOT usable. Callers that gate on "has a
    /// serving active version" (reconcile's auto-activate fallback) must use
    /// this rather than `active_version(..).is_some()`, or a stale pin
    /// strands the model with no serving version and no self-heal path.
    ///
    /// `Impaired` counts as serving — the ordinary outlier ejection flips a
    /// version to `Impaired` while the surviving workers keep serving and the
    /// circuit self-heals, and `routing_pick` / `has_serving` treat it the same
    /// way. Reading an Impaired active version as "not usable" would let
    /// reconcile steal activation away from a still-serving (admin-intended)
    /// version, so this predicate aligns with the codebase's serving
    /// definition. The stranded-pin case this prevents
    /// (`Failed`/`Loading`/`WarmingUp`/`Pending`) still reads false.
    pub fn active_version_is_ready(&self, model_name: &str) -> bool {
        match self.active_version(model_name) {
            Some(v) => match self.get(model_name, Some(&v)) {
                Some(mv) => mv.status.is_serving(),
                None => false,
            },
            None => false,
        }
    }

    /// Server-wide health rollup for the /health, /readyz and /startupz
    /// handlers and gRPC Health sync. Entries are sorted by (name, version)
    /// so responses are deterministic.
    pub fn server_status(&self) -> ServerStatus {
        let mut entries = Vec::new();
        for entry in self.models.iter() {
            for mv in entry.versions.values() {
                entries.push(ServerStatusEntry {
                    name: entry.name.clone(),
                    version: mv.version.clone(),
                    status: mv.status,
                    workers: mv.workers.len(),
                    loaded_at: mv.loaded_at,
                    last_failure: mv.last_failure.clone(),
                });
            }
        }
        entries.sort_by(|a, b| {
            (a.name.as_str(), a.version.as_str()).cmp(&(b.name.as_str(), b.version.as_str()))
        });
        ServerStatus { entries }
    }

    pub fn active_version(&self, model_name: &str) -> Option<String> {
        self.active_versions.get(model_name).map(|r| r.clone())
    }

    /// Snapshot all active-version pins as a sorted map (for the cache_registry
    /// on-disk snapshot — BTreeMap for deterministic JSON key ordering).
    pub fn snapshot_active_versions(&self) -> std::collections::BTreeMap<String, String> {
        self.active_versions
            .iter()
            .map(|r| (r.key().clone(), r.value().clone()))
            .collect()
    }

    /// Snapshot the per-model strategy fields that are not derivable from disk
    /// (load_policy, max_loaded_versions, weights, default_version). Used by
    /// cache_registry so a model added via admin/file-watcher (not in config)
    /// keeps its strategy across a restart. Config-defined strategies are
    /// re-applied after restore, so they win; this only matters for
    /// config-absent models.
    pub fn snapshot_strategies(&self) -> Vec<StrategySnapshot> {
        self.models
            .iter()
            .map(|r| {
                (
                    r.name.to_string(),
                    r.load_policy.clone(),
                    r.max_loaded_versions,
                    r.weights.iter().map(|(k, v)| (k.clone(), *v)).collect(),
                    r.default_version.clone(),
                )
            })
            .collect()
    }

    /// Stamp `last_used_at` for LRU eviction. Coarse by design: a touch
    /// within 1s of the previous stamp is a no-op, so the request hot path
    /// stays on a shared read and pays a write at most once per second.
    /// Missing model/version is a silent no-op.
    pub fn touch_last_used(&self, model_name: &str, version: &str) {
        const COALESCE: std::time::Duration = std::time::Duration::from_secs(1);
        let now = std::time::SystemTime::now();

        let fresh = self
            .models
            .get(model_name)
            .and_then(|entry| entry.versions.get(version).and_then(|v| v.last_used_at))
            .is_some_and(|t| now.duration_since(t).unwrap_or_default() < COALESCE);
        if fresh {
            return;
        }

        if let Some(mut entry) = self.models.get_mut(model_name) {
            if let Some(mv) = entry.versions.get_mut(version) {
                mv.last_used_at = Some(now);
            }
        }
    }

    /// Pick the least-recently-used non-active version for LRU eviction.
    /// Never-used versions (`last_used_at = None`) are the first candidates;
    /// the active version is never a candidate.
    pub fn lru_eviction_candidate(&self, model_name: &str) -> Option<String> {
        let entry = self.models.get(model_name)?;
        let active = self.active_versions.get(model_name).map(|a| a.clone());
        entry
            .versions
            .values()
            .filter(|v| active.as_deref() != Some(v.version.as_str()))
            .min_by_key(|v| v.last_used_at)
            .map(|v| v.version.to_string())
    }

    /// # Errors
    ///
    /// Returns [`AppError::Validation`] when the model or version name is
    /// invalid, and [`AppError::VersionAlreadyLoaded`] when the version is
    /// already registered (callers must unload first).
    pub fn register(
        &self,
        model_name: &str,
        version: &str,
        config: ModelConfig,
        model_type: ModelType,
        model_dir: PathBuf,
    ) -> Result<(), AppError> {
        // The registry table is keyed by the raw strings; the typed values are
        // built once here so the entry carries the invariant. Ingress already
        // validates, so this never rejects a request that used to succeed.
        let model_id = crate::validation::model_id(model_name)?;
        let version_id = crate::validation::version_id(version)?;
        let mut entry = self
            .models
            .entry(model_name.to_string())
            .or_insert_with(|| ModelEntry::new(model_id));

        // Refuse to silently overwrite: the old version's workers/queues would
        // be orphaned. Callers must unload first.
        if entry.versions.contains_key(version) {
            return Err(AppError::version_already_loaded(model_name, version));
        }

        let backend = config.backend;
        let mv = ModelVersion {
            version: version_id,
            status: VersionStatus::Pending,
            config,
            model_type,
            backend,
            capabilities: None,
            metadata: None,
            model_dir,
            workers: vec![],
            loaded_at: None,
            last_used_at: None,
            weight: entry.weights.get(version).copied().unwrap_or(0),
            last_failure: None,
            policies: Default::default(),
            cors: None,
        };
        entry.versions.insert(version.to_string(), mv);
        Ok(())
    }

    /// Atomically replace the model's traffic weights. Versions not
    /// listed in the map get weight 0. Unknown versions are rejected before
    /// anything is mutated.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry and
    /// [`AppError::Validation`] when a named version is not loaded.
    pub fn set_weights(
        &self,
        model_name: &str,
        weights: &HashMap<String, u32>,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        for v in weights.keys() {
            if !entry.versions.contains_key(v) {
                return Err(AppError::Validation(format!(
                    "unknown version {} for model {}",
                    v, model_name
                )));
            }
        }
        entry.weights = weights.clone();
        for (v, mv) in entry.versions.iter_mut() {
            mv.weight = weights.get(v).copied().unwrap_or(0);
        }
        Ok(())
    }

    /// Weighted random pick among serving (`Ready`/`Impaired`) versions with
    /// weight > 0. Hot path: one shared read + a tiny candidate Vec.
    /// Returns `None` when no candidate exists — callers fall back to the
    /// active version.
    pub fn routing_pick(&self, model_name: &str) -> Option<String> {
        let entry = self.models.get(model_name)?;
        let candidates: Vec<(&String, u32)> = entry
            .versions
            .iter()
            .filter(|(_, mv)| mv.weight > 0 && mv.status.is_serving())
            .map(|(v, mv)| (v, mv.weight))
            .collect();
        // u64 accumulator: u32 weights from operator config can sum past
        // u32::MAX (debug panic / release wrap) on as few as two versions.
        let total: u64 = candidates.iter().map(|(_, w)| u64::from(*w)).sum();
        if total == 0 {
            return None;
        }
        use rand::Rng;
        let mut roll = rand::thread_rng().gen_range(0..total);
        for (v, w) in candidates {
            let w = u64::from(w);
            if roll < w {
                return Some(v.clone());
            }
            roll -= w;
        }
        None // unreachable: roll < total guarantees a hit
    }

    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry and
    /// [`AppError::VersionNotFound`] when the version is not loaded.
    pub fn set_status(
        &self,
        model_name: &str,
        version: &str,
        status: VersionStatus,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get_mut(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;
        mv.status = status;
        Ok(())
    }

    /// Transition a version to `Ready`, stamping `loaded_at` on the first
    /// arrival only. `Ready`→`Ready` (e.g. worker respawn) preserves the
    /// original load timestamp. Clears any prior `last_failure` — a
    /// successful (re)load resolves the failure reason.
    ///
    /// `Unloading` and `Failed` are torn-down states: a stale load completing
    /// its warmup must not resurrect them. Those transitions are rejected
    /// instead of silently flipping the version back to serving.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry,
    /// [`AppError::VersionNotFound`] when the version is not loaded, and
    /// [`AppError::Internal`] when the version is already torn down
    /// (`Unloading`/`Failed`).
    pub fn mark_ready(&self, model_name: &str, version: &str) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get_mut(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;
        ensure_load_completion_allowed(model_name, version, mv.status)?;
        mv.status = VersionStatus::Ready;
        mv.last_failure = None;
        if mv.loaded_at.is_none() {
            mv.loaded_at = Some(std::time::SystemTime::now());
        }
        Ok(())
    }

    /// Transition a version to `WarmingUp`: workers have handshaked,
    /// dummy warmup inference is in progress. NOT serving — readiness/routing
    /// exclude this state. Idempotent re-entry preserves `loaded_at` (it is
    /// stamped at `Ready`, not here).
    ///
    /// `Unloading` and `Failed` are torn-down states and are rejected, so a
    /// stale load cannot re-enter warmup for a version another path disposed
    /// of.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry,
    /// [`AppError::VersionNotFound`] when the version is not loaded, and
    /// [`AppError::Internal`] when the version is already torn down
    /// (`Unloading`/`Failed`).
    pub fn mark_warming_up(&self, model_name: &str, version: &str) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get_mut(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;
        ensure_load_completion_allowed(model_name, version, mv.status)?;
        mv.status = VersionStatus::WarmingUp;
        Ok(())
    }

    /// Transition a version to `Failed` with a human-readable reason
    /// (KServe ModelStatus `lastFailure`). Used for load failures and warmup
    /// failures; the reason is surfaced to `/health` and metrics.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry and
    /// [`AppError::VersionNotFound`] when the version is not loaded.
    pub fn mark_failed(
        &self,
        model_name: &str,
        version: &str,
        reason: impl Into<String>,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get_mut(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;
        mv.status = VersionStatus::Failed;
        mv.last_failure = Some(reason.into());
        Ok(())
    }

    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry and
    /// [`AppError::VersionNotFound`] when the version is not loaded.
    pub fn set_workers(
        &self,
        model_name: &str,
        version: &str,
        workers: Vec<WorkerInfo>,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get_mut(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;
        mv.workers = workers;
        Ok(())
    }

    /// Replace a specific worker in the registry by worker_id.
    /// If the worker_id doesn't exist, appends the new info.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry and
    /// [`AppError::VersionNotFound`] when the version is not loaded.
    pub fn replace_worker(
        &self,
        model_name: &str,
        version: &str,
        worker_id: u32,
        info: WorkerInfo,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get_mut(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;
        if let Some(existing) = mv
            .workers
            .iter_mut()
            .find(|w| w.worker_id.as_u32() == worker_id)
        {
            *existing = info;
        } else {
            mv.workers.push(info);
        }
        Ok(())
    }

    /// Mark a worker's registry entry Stopped with its pid cleared — the
    /// crash monitor's bookkeeping so /health never shows a dead process as
    /// Ready. Best-effort: unknown model/version/slot is a no-op (the version
    /// may already be torn down).
    pub fn mark_worker_stopped(&self, model_name: &str, version: &str, worker_id: u32) {
        let Ok(mut entry) = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))
        else {
            return;
        };
        let Some(mv) = entry.versions.get_mut(version) else {
            return;
        };
        if let Some(w) = mv
            .workers
            .iter_mut()
            .find(|w| w.worker_id.as_u32() == worker_id)
        {
            w.status = WorkerStatus::Stopped;
            w.pid = None;
        }
    }

    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no entry and
    /// [`AppError::VersionNotFound`] when the version is not loaded. A
    /// not-`Ready` target is `Ok(false)`, not an error.
    pub fn activate_version(&self, model_name: &str, version: &str) -> Result<bool, AppError> {
        let entry = self
            .models
            .get(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry
            .versions
            .get(version)
            .ok_or_else(|| AppError::version_not_found(model_name, version))?;

        if mv.status != VersionStatus::Ready {
            return Ok(false);
        }

        // Keep the model shard read guard until the pin is written. `remove`
        // must take the same shard's write lock before it can decide whether a
        // pin needs clearing, so it cannot finish between this check and the
        // insert and let the late write strand a pin for a deleted version.
        // The acquire order stays models -> active (the order `get` and
        // `lru_eviction_candidate` already use); no path takes an active write
        // guard before a models write guard, so this nested acquire cannot
        // deadlock. The guard drops at return, after the pin is visible.
        #[cfg(test)]
        activation_hook::pause_before_pin(model_name);

        self.active_versions
            .insert(model_name.to_string(), version.to_string());
        Ok(true)
    }

    /// Seed an active-version pin WITHOUT the Ready gate (used by cache_registry
    /// restore at startup, when no version is Ready yet). The normal load path
    /// then spawns workers for the version; reconcile's auto-activate fallback is
    /// suppressed because a pin already exists. Safe to call for a version whose
    /// workers are still loading — `activate_version` would refuse (not Ready),
    /// but the seeded pin is exactly what we want preserved across restart.
    pub fn force_pin_active_version(&self, model_name: &str, version: &str) {
        self.active_versions
            .insert(model_name.to_string(), version.to_string());
    }

    pub fn deactivate(&self, model_name: &str) {
        self.active_versions.remove(model_name);
    }

    /// Clear the active pin only when it still names `version`.
    ///
    /// A pin can name a version that was never loaded (cache_registry restore
    /// seeds one for any version directory on disk). Deleting that version
    /// never reaches the unload path that clears pins, so the delete paths call
    /// this after removing the directory. Conditional removal keeps a pin that
    /// already moved to a fallback or a concurrently activated version intact.
    pub fn deactivate_if(&self, model_name: &str, version: &str) {
        self.active_versions
            .remove_if(model_name, |_, pinned| pinned == version);
    }

    /// # Errors
    ///
    /// Infallible as written — removing an unknown model or version is a
    /// no-op; the `Result` keeps the historical signature.
    pub fn remove(&self, model_name: &str, version: &str) -> Result<(), AppError> {
        // The dependency set dies with the version, whether or not the entry
        // survives (a model may still have other versions loaded).
        self.ensemble_deps
            .remove(&Self::ensemble_deps_key(model_name, version));

        // Remove the version and, in the SAME shard critical section, the
        // whole model entry when it was the last version. A conditional
        // atomic deletion closes the old window between observing an empty
        // entry (lock released) and removing it: a concurrent `register`
        // inserting a new version there was silently erased.
        //
        // The strategy-weight key is dropped alongside the version —
        // otherwise a dead key lingers in the weights map (a dirty read for
        // direct weight readers).
        #[cfg(test)]
        removal_hook::pause_before_entry_removal(model_name);
        self.models.remove_if_mut(model_name, |_name, entry| {
            entry.versions.remove(version);
            entry.weights.remove(version);
            entry.versions.is_empty()
        });

        // Step 2: Handle active version cleanup (no models lock held)
        let active_version = self.active_versions.get(model_name).map(|r| r.clone());
        if active_version.as_deref() == Some(version) {
            self.active_versions.remove(model_name);
            if let Some(entry) = self.models.get(model_name) {
                let serving = |v: &str| {
                    entry
                        .versions
                        .get(v)
                        .is_some_and(|mv| mv.status.is_serving())
                };
                // Pick the replacement DETERMINISTICALLY. Taking "the first
                // serving version" while iterating a `HashMap` was arbitrary —
                // neither the configured default nor the newest — and varied
                // from run to run, so a forced delete could silently switch
                // traffic to a different co-loaded version than the operator
                // intended. Prefer the model's configured default_version when
                // it is still serving; otherwise the highest serving version,
                // using the same semver-aware ordering reconcile applies.
                let by_default = entry.default_version.clone().filter(|dv| serving(dv));
                let replacement = by_default.or_else(|| {
                    let candidates: Vec<String> = entry
                        .versions
                        .iter()
                        .filter(|(_, mv)| mv.status.is_serving())
                        .map(|(v, _)| v.clone())
                        .collect();
                    crate::application::model_repository::pick_latest_version(&candidates)
                });
                if let Some(v) = replacement {
                    self.active_versions.insert(model_name.to_string(), v);
                }
            }
        }

        Ok(())
    }

    pub fn set_policies(
        &self,
        model_name: &str,
        version: &str,
        policies: Option<crate::config::ModelPolicies>,
    ) {
        if let Some(p) = policies {
            if let Some(mut entry) = self.models.get_mut(model_name) {
                if let Some(mv) = entry.versions.get_mut(version) {
                    // Cache the resolved CorsPolicy (Arc for cheap clone).
                    // ACAO depends on the request Origin, so no pre-built HeaderMap.
                    mv.cors = p.cors.clone().map(Arc::new);
                    mv.policies = p;
                }
            }
        }
    }

    /// Record the capability set advertised by a version's workers.
    pub fn set_capabilities(
        &self,
        model_name: &str,
        version: &str,
        capabilities: crate::domain::CapabilitySet,
    ) {
        if let Some(mut entry) = self.models.get_mut(model_name) {
            if let Some(mv) = entry.versions.get_mut(version) {
                mv.capabilities = Some(capabilities);
            }
        }
    }

    /// The capability intersection currently recorded for a loaded version.
    /// A replacement worker must narrow this set, never replace it.
    pub fn capabilities(
        &self,
        model_name: &str,
        version: &str,
    ) -> Option<crate::domain::CapabilitySet> {
        self.models
            .get(model_name)?
            .versions
            .get(version)?
            .capabilities
    }

    /// Record the tensor metadata one of a version's workers advertised at
    /// handshake.
    ///
    /// Multi-worker merge policy: the first non-empty declaration wins and
    /// later ones are ignored — every worker of a version runs the same
    /// model, so a conflicting declaration is a model bug, not something to
    /// merge; it is surfaced as a warning. Empty declarations never displace
    /// a recorded value and are not stored, keeping `None` = "no worker
    /// declared any" (the KServe endpoints then return empty arrays).
    pub fn record_worker_metadata(
        &self,
        model_name: &str,
        version: &str,
        metadata: crate::domain::WorkerMetadata,
    ) {
        if metadata.inputs.is_empty() && metadata.outputs.is_empty() {
            return;
        }
        if let Some(mut entry) = self.models.get_mut(model_name) {
            if let Some(mv) = entry.versions.get_mut(version) {
                match &mv.metadata {
                    None => mv.metadata = Some(metadata),
                    Some(existing) if *existing != metadata => {
                        tracing::warn!(
                            model = %model_name,
                            version = %version,
                            "worker advertised tensor metadata conflicting with the \
                             recorded declaration; keeping the first declaration"
                        );
                    }
                    Some(_) => {}
                }
            }
        }
    }

    /// Active version's CORS policy (Arc-cloned, cheap on the hot path).
    pub fn active_cors_policy(&self, model_name: &str) -> Option<Arc<crate::config::CorsPolicy>> {
        let active_version = self.active_versions.get(model_name)?;
        let model = self.models.get(model_name)?;
        let mv = model.versions.get(active_version.value())?;
        mv.cors.clone()
    }

    /// A specific version's CORS policy (versioned routes use the hit
    /// version's policy, not the active one's).
    pub fn cors_policy_for(
        &self,
        model_name: &str,
        version: &str,
    ) -> Option<Arc<crate::config::CorsPolicy>> {
        let model = self.models.get(model_name)?;
        let mv = model.versions.get(version)?;
        mv.cors.clone()
    }

    /// # Errors
    ///
    /// Returns [`AppError::Validation`] when the model name is invalid.
    pub fn set_strategy(
        &self,
        model_name: &str,
        strategy: &ModelStrategyConfig,
    ) -> Result<(), AppError> {
        let model_id = crate::validation::model_id(model_name)?;
        let mut entry = self
            .models
            .entry(model_name.to_string())
            .or_insert_with(|| ModelEntry::new(model_id));

        entry.load_policy = match strategy.load_policy.as_str() {
            "all" => LoadPolicy::All,
            "latest" => LoadPolicy::Latest,
            _ => LoadPolicy::Explicit,
        };
        entry.max_loaded_versions = strategy.max_loaded_versions;
        if let Some(weights) = &strategy.weights {
            entry.weights = weights.clone();
        }
        // Remembered so a later forced delete of the active version can restore
        // the operator's declared default instead of guessing (see `remove`).
        entry.default_version = strategy.default_version.clone();
        Ok(())
    }

    pub fn strategy(&self, model_name: &str) -> Option<ModelStrategyConfig> {
        let entry = self.models.get(model_name)?;
        Some(ModelStrategyConfig {
            name: model_name.to_string(),
            load_policy: match entry.load_policy {
                LoadPolicy::All => "all".to_string(),
                LoadPolicy::Latest => "latest".to_string(),
                LoadPolicy::Explicit => "explicit".to_string(),
            },
            versions_to_load: entry.versions.keys().cloned().collect(),
            default_version: self.active_version(model_name),
            max_loaded_versions: entry.max_loaded_versions,
            weights: Some(entry.weights.clone()),
        })
    }
}

impl Default for ModelRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Reject a load-completion transition for a version that has been torn
/// down. `Unloading` means the teardown is in flight; `Failed` is the
/// terminal load/warmup state that only a fresh register may replace. Both
/// are non-serving, so a late load must fail rather than resurrect them.
fn ensure_load_completion_allowed(
    model_name: &str,
    version: &str,
    status: VersionStatus,
) -> Result<(), AppError> {
    if matches!(status, VersionStatus::Unloading | VersionStatus::Failed) {
        return Err(AppError::Internal(format!(
            "cannot complete load of {model_name}/{version}: version is {status:?}"
        )));
    }
    Ok(())
}

/// Test-only pause point immediately before the atomic conditional delete of
/// an emptied model entry. A test arms it, registers a new version while
/// `remove` is parked, and then checks that the new version survived.
#[cfg(test)]
mod removal_hook {
    use std::sync::mpsc::{Receiver, Sender};
    use std::sync::Mutex;

    /// Armed by one test and matched by model name.
    pub(super) struct Hook {
        pub model: String,
        pub reached: Sender<()>,
        pub release: Receiver<()>,
    }

    pub(super) static HOOK: Mutex<Option<Hook>> = Mutex::new(None);

    pub(super) fn pause_before_entry_removal(model: &str) {
        let hook = {
            let mut guard = HOOK.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(h) if h.model == model => guard.take(),
                _ => None,
            }
        };
        if let Some(hook) = hook {
            let _ = hook.reached.send(());
            let _ = hook.release.recv();
        }
    }
}

/// Test-only pause point just before `activate_version` writes the active
/// pin. A test parks activation there and runs a concurrent `remove`; the pin
/// write must not land after the remove has already decided nothing needs
/// clearing.
#[cfg(test)]
mod activation_hook {
    use std::sync::mpsc::{Receiver, Sender};
    use std::sync::Mutex;

    /// Armed by one test and matched by model name.
    pub(super) struct Hook {
        pub model: String,
        pub reached: Sender<()>,
        pub release: Receiver<()>,
    }

    pub(super) static HOOK: Mutex<Option<Hook>> = Mutex::new(None);

    pub(super) fn pause_before_pin(model: &str) {
        let hook = {
            let mut guard = HOOK.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(h) if h.model == model => guard.take(),
                _ => None,
            }
        };
        if let Some(hook) = hook {
            let _ = hook.reached.send(());
            let _ = hook.release.recv();
        }
    }
}

#[cfg(test)]
mod removal_concurrency_tests;
#[cfg(test)]
mod tests;
