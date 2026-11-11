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
    /// version). F-03: backs the unknown-model auth gate — when ANY model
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
    /// this rather than `get_active_version(..).is_some()`, or a stale pin
    /// strands the model with no serving version and no self-heal path (B1).
    ///
    /// `Impaired` counts as serving — the ordinary outlier ejection flips a
    /// version to `Impaired` while the surviving workers keep serving and the
    /// circuit self-heals, and `routing_pick` / `has_serving` treat it the same
    /// way. Reading an Impaired active version as "not usable" would let
    /// reconcile steal activation away from a still-serving (admin-intended)
    /// version, so this predicate aligns with the codebase's serving
    /// definition. The stranded-pin case B1 targets
    /// (`Failed`/`Loading`/`WarmingUp`/`Pending`) still reads false.
    pub fn active_version_is_ready(&self, model_name: &str) -> bool {
        match self.get_active_version(model_name) {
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
        entries.sort_by(|a, b| (&a.name, &a.version).cmp(&(&b.name, &b.version)));
        ServerStatus { entries }
    }

    pub fn get_active_version(&self, model_name: &str) -> Option<String> {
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
                    r.name.clone(),
                    r.load_policy.clone(),
                    r.max_loaded_versions,
                    r.weights.iter().map(|(k, v)| (k.clone(), *v)).collect(),
                    r.default_version.clone(),
                )
            })
            .collect()
    }

    /// Stamp `last_used_at` for LRU eviction (§4.2). Coarse by design: a touch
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
            .filter(|v| active.as_ref() != Some(&v.version))
            .min_by_key(|v| v.last_used_at)
            .map(|v| v.version.clone())
    }

    pub fn register(
        &self,
        model_name: &str,
        version: &str,
        config: ModelConfig,
        model_type: ModelType,
        model_dir: PathBuf,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .entry(model_name.to_string())
            .or_insert_with(|| ModelEntry::new(model_name));

        // Refuse to silently overwrite: the old version's workers/queues would
        // be orphaned. Callers must unload first (§4.1).
        if entry.versions.contains_key(version) {
            return Err(AppError::VersionAlreadyLoaded(
                model_name.to_string(),
                version.to_string(),
            ));
        }

        let backend = config.backend;
        let mv = ModelVersion {
            version: version.to_string(),
            status: VersionStatus::Pending,
            config,
            model_type,
            backend,
            capabilities: None,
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

    /// Atomically replace the model's traffic weights (§4.3). Versions not
    /// listed in the map get weight 0. Unknown versions are rejected before
    /// anything is mutated.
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
    /// weight > 0 (§4.3). Hot path: one shared read + a tiny candidate Vec.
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
        let mv = entry.versions.get_mut(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;
        mv.status = status;
        Ok(())
    }

    /// Transition a version to `Ready`, stamping `loaded_at` on the first
    /// arrival only. `Ready`→`Ready` (e.g. worker respawn) preserves the
    /// original load timestamp. P-WARM: clears any prior `last_failure` — a
    /// successful (re)load resolves the failure reason.
    pub fn mark_ready(&self, model_name: &str, version: &str) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry.versions.get_mut(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;
        mv.status = VersionStatus::Ready;
        mv.last_failure = None;
        if mv.loaded_at.is_none() {
            mv.loaded_at = Some(std::time::SystemTime::now());
        }
        Ok(())
    }

    /// Transition a version to `WarmingUp` (P-WARM): workers have handshaked,
    /// dummy warmup inference is in progress. NOT serving — readiness/routing
    /// exclude this state. Idempotent re-entry preserves `loaded_at` (it is
    /// stamped at `Ready`, not here).
    pub fn mark_warming_up(&self, model_name: &str, version: &str) -> Result<(), AppError> {
        let mut entry = self
            .models
            .get_mut(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry.versions.get_mut(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;
        mv.status = VersionStatus::WarmingUp;
        Ok(())
    }

    /// Transition a version to `Failed` with a human-readable reason (P-WARM /
    /// KServe ModelStatus `lastFailure`). Used for load failures and warmup
    /// failures; the reason is surfaced to `/health` and metrics.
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
        let mv = entry.versions.get_mut(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;
        mv.status = VersionStatus::Failed;
        mv.last_failure = Some(reason.into());
        Ok(())
    }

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
        let mv = entry.versions.get_mut(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;
        mv.workers = workers;
        Ok(())
    }

    /// Replace a specific worker in the registry by worker_id.
    /// If the worker_id doesn't exist, appends the new info.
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
        let mv = entry.versions.get_mut(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;
        if let Some(existing) = mv.workers.iter_mut().find(|w| w.worker_id == worker_id) {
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
        if let Some(w) = mv.workers.iter_mut().find(|w| w.worker_id == worker_id) {
            w.status = WorkerStatus::Stopped;
            w.pid = None;
        }
    }

    pub fn activate_version(&self, model_name: &str, version: &str) -> Result<bool, AppError> {
        let entry = self
            .models
            .get(model_name)
            .ok_or_else(|| AppError::ModelNotFound(model_name.to_string()))?;
        let mv = entry.versions.get(version).ok_or_else(|| {
            AppError::VersionNotFound(model_name.to_string(), version.to_string())
        })?;

        if mv.status != VersionStatus::Ready {
            return Ok(false);
        }
        drop(entry);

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

    pub fn remove(&self, model_name: &str, version: &str) -> Result<(), AppError> {
        // The dependency set dies with the version, whether or not the entry
        // survives (a model may still have other versions loaded).
        self.ensemble_deps
            .remove(&Self::ensemble_deps_key(model_name, version));

        // Step 1: Remove the version from the model entry
        let mut should_remove_model = false;
        {
            let mut entry = match self.models.get_mut(model_name) {
                Some(e) => e,
                None => return Ok(()),
            };
            entry.versions.remove(version);
            // E6: drop the dead strategy-weight key alongside the version —
            // otherwise the weights map keeps a stale entry for a version
            // that no longer exists (a dirty read for direct weight readers).
            entry.weights.remove(version);
            if entry.versions.is_empty() {
                should_remove_model = true;
            }
        }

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

        // Step 3: Remove the model entry entirely if no versions left
        if should_remove_model {
            self.models.remove(model_name);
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
                    // P-CORS: cache the resolved CorsPolicy (Arc for cheap clone).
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

    /// P-CORS: active version's CORS policy (Arc-cloned, cheap on the hot path).
    pub fn active_cors_policy(&self, model_name: &str) -> Option<Arc<crate::config::CorsPolicy>> {
        let active_version = self.active_versions.get(model_name)?;
        let model = self.models.get(model_name)?;
        let mv = model.versions.get(active_version.value())?;
        mv.cors.clone()
    }

    /// P-CORS: a specific version's CORS policy (versioned routes use the hit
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

    pub fn set_strategy(
        &self,
        model_name: &str,
        strategy: &ModelStrategyConfig,
    ) -> Result<(), AppError> {
        let mut entry = self
            .models
            .entry(model_name.to_string())
            .or_insert_with(|| ModelEntry::new(model_name));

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

    pub fn get_strategy(&self, model_name: &str) -> Option<ModelStrategyConfig> {
        let entry = self.models.get(model_name)?;
        Some(ModelStrategyConfig {
            name: model_name.to_string(),
            load_policy: match entry.load_policy {
                LoadPolicy::All => "all".to_string(),
                LoadPolicy::Latest => "latest".to_string(),
                LoadPolicy::Explicit => "explicit".to_string(),
            },
            versions_to_load: entry.versions.keys().cloned().collect(),
            default_version: self.get_active_version(model_name),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ModelConfig;

    fn test_config() -> ModelConfig {
        ModelConfig {
            max_batch_size: 1,
            ..Default::default()
        }
    }

    fn tmp_dir() -> PathBuf {
        std::env::temp_dir().join(format!("lite-server-reg-test-{}", std::process::id()))
    }

    // --- Type assertions: DashMap enables sync (no .await) reads ---

    #[test]
    fn registry_models_is_dashmap() {
        fn assert_type<T>() {}
        assert_type::<DashMap<String, ModelEntry>>();
    }

    #[test]
    fn registry_active_versions_is_dashmap() {
        fn assert_type<T>() {}
        assert_type::<DashMap<String, String>>();
    }

    #[test]
    fn registry_get_is_sync_no_await() {
        let reg = ModelRegistry::new();
        // This must compile without .await — proves DashMap not RwLock
        let _ = reg.get("m1", Some("1"));
        let _ = reg.is_ready("m1", Some("1"));
        let _ = reg.get_active_version("m1");
        let _ = reg.list_loaded();
        let _ = reg.list_versions("m1");
    }

    // --- Basic lifecycle ---

    #[test]
    fn test_register_and_get() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        let mv = reg.get("m1", Some("1")).unwrap();
        assert_eq!(mv.version, "1");
        assert_eq!(mv.status, VersionStatus::Pending);
        assert_eq!(mv.loaded_at, None);
    }

    #[test]
    fn test_register_duplicate_version_rejected() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        // Silent overwrite would orphan the old version's workers/queues.
        let err = reg
            .register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap_err();
        assert!(
            matches!(err, AppError::VersionAlreadyLoaded(ref m, ref v) if m == "m1" && v == "1"),
            "duplicate register must be rejected, got {err:?}"
        );

        // A different version of the same model is fine.
        reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
    }

    // --- Explicit state machine ---

    #[test]
    fn version_status_serializes_snake_case() {
        let cases = [
            (VersionStatus::Pending, "pending"),
            (VersionStatus::Loading, "loading"),
            (VersionStatus::WarmingUp, "warming_up"),
            (VersionStatus::Ready, "ready"),
            (VersionStatus::Impaired, "impaired"),
            (VersionStatus::Degraded, "degraded"),
            (VersionStatus::Failed, "failed"),
            (VersionStatus::Unloading, "unloading"),
        ];
        for (status, expected) in cases {
            let json = serde_json::to_string(&status).unwrap();
            assert_eq!(json, format!("\"{}\"", expected));
            let back: VersionStatus = serde_json::from_str(&json).unwrap();
            assert_eq!(back, status);
        }
    }

    // --- P-WARM: WarmingUp state + last_failure ---

    #[test]
    fn test_mark_warming_up_sets_status_not_ready() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_warming_up("m1", "1").unwrap();
        let mv = reg.get("m1", Some("1")).unwrap();
        assert_eq!(mv.status, VersionStatus::WarmingUp);
        // WarmingUp is not Ready → not routable / not activatable.
        assert!(!reg.is_ready("m1", Some("1")));
    }

    #[test]
    fn test_mark_failed_sets_status_and_last_failure() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_failed("m1", "1", "warmup inference returned error")
            .unwrap();
        let mv = reg.get("m1", Some("1")).unwrap();
        assert_eq!(mv.status, VersionStatus::Failed);
        assert_eq!(
            mv.last_failure.as_deref(),
            Some("warmup inference returned error")
        );
    }

    #[test]
    fn test_mark_ready_clears_last_failure() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_failed("m1", "1", "prior load crash").unwrap();
        assert!(reg.get("m1", Some("1")).unwrap().last_failure.is_some());

        // A successful (re)load resolves the failure reason.
        reg.mark_ready("m1", "1").unwrap();
        let mv = reg.get("m1", Some("1")).unwrap();
        assert_eq!(mv.status, VersionStatus::Ready);
        assert!(mv.last_failure.is_none());
    }

    #[test]
    fn test_mark_warming_up_and_failed_nonexistent_errors() {
        let reg = ModelRegistry::new();
        assert!(reg.mark_warming_up("nope", "1").is_err());
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        assert!(reg.mark_failed("m1", "9", "x").is_err());
    }

    // --- cache_registry stale pin (B1): a pin seeded by restore is only a
    // hint; when the pinned version fails to reload, it must read as not
    // usable so reconcile's auto-activate fallback can promote a healthy one. ---

    #[test]
    fn active_version_is_ready_false_when_no_active_version() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", "1").unwrap();
        assert!(!reg.active_version_is_ready("m1"));
    }

    #[test]
    fn active_version_is_ready_true_when_pinned_version_ready() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", "1").unwrap();
        reg.activate_version("m1", "1").unwrap();
        assert!(reg.active_version_is_ready("m1"));
    }

    #[test]
    fn active_version_is_ready_false_when_pinned_version_failed() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.force_pin_active_version("m1", "1");
        reg.mark_failed("m1", "1", "warmup crash").unwrap();
        assert!(!reg.active_version_is_ready("m1"));
    }

    #[test]
    fn active_version_is_ready_false_when_pinned_version_loading() {
        // SyntaxError crash: load_model returns Err, version left at Loading.
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Loading).unwrap();
        reg.force_pin_active_version("m1", "1");
        assert!(!reg.active_version_is_ready("m1"));
    }

    #[test]
    fn active_version_is_ready_treats_impaired_as_serving() {
        // `active_version_is_ready` gates reconcile's auto-activate fallback
        // (reconcile.rs:120). A partially-impaired version (some workers
        // ejected) KEEPS SERVING — `routing_pick` and `has_serving` treat
        // `Ready | Impaired` as serving and the circuit self-heals the slot.
        // Reading an Impaired active version as "not usable" lets reconcile
        // steal activation to `versions_loaded[0]` at runtime, abandoning the
        // admin-intended (still-serving) version. The pin-stranded case B1
        // targets (Failed/Loading/WarmingUp/Pending) must still read false.
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", "1").unwrap();
        reg.activate_version("m1", "1").unwrap();
        // Runtime: a worker is ejected → version is impaired but KEEPS SERVING.
        reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
        assert!(
            reg.active_version_is_ready("m1"),
            "an Impaired active version is still serving (Ready|Impaired) and \
             must read as usable, else reconcile steals activation at runtime"
        );
    }

    #[test]
    fn active_version_is_ready_rejects_a_degraded_version() {
        // `Degraded` means NO worker is left in rotation, so the version does
        // not serve. Reconcile is then free to re-activate a usable version
        // rather than leaving the model bound to one that cannot answer.
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", "1").unwrap();
        reg.activate_version("m1", "1").unwrap();
        reg.set_status("m1", "1", VersionStatus::Degraded).unwrap();
        assert!(
            !reg.active_version_is_ready("m1"),
            "a Degraded active version has no usable worker and must not read \
             as serving"
        );
    }

    #[test]
    fn server_status_warming_up_is_initializing_not_serving() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_warming_up("m1", "1").unwrap();
        let status = reg.server_status();
        assert!(!status.has_serving(), "WarmingUp must not count as serving");
        assert_eq!(
            status.initializing(),
            vec![("m1".to_string(), "1".to_string())],
            "WarmingUp must count as initializing (startupz)"
        );
        assert!(status.serving_model_names().is_empty());
    }

    #[test]
    fn server_status_carries_last_failure() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_failed("m1", "1", "cuda oom during warmup")
            .unwrap();
        let status = reg.server_status();
        let e = status
            .entries
            .iter()
            .find(|e| e.name == "m1" && e.version == "1")
            .unwrap();
        assert_eq!(e.status, VersionStatus::Failed);
        assert_eq!(e.last_failure.as_deref(), Some("cuda oom during warmup"));
    }

    #[test]
    fn routing_pick_excludes_warming_up() {
        let reg = ModelRegistry::new();
        for v in ["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
        }
        reg.mark_ready("m1", "1").unwrap();
        reg.mark_warming_up("m1", "2").unwrap();
        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 1u32), ("2".into(), 100u32)]),
        )
        .unwrap();
        // v2 has 100% weight but is WarmingUp → never picked; v1 is the only
        // serving candidate. Run many times to be sure.
        for _ in 0..50 {
            assert_eq!(reg.routing_pick("m1"), Some("1".to_string()));
        }
    }

    #[test]
    fn test_mark_ready_stamps_loaded_at_once() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        reg.mark_ready("m1", "1").unwrap();
        let first = reg.get("m1", Some("1")).unwrap();
        assert_eq!(first.status, VersionStatus::Ready);
        let stamped = first.loaded_at.expect("loaded_at stamped on first Ready");

        // Impaired → Ready (coordinator / respawn path) preserves the stamp.
        reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
        reg.mark_ready("m1", "1").unwrap();
        let second = reg.get("m1", Some("1")).unwrap();
        assert_eq!(second.loaded_at, Some(stamped));
    }

    #[test]
    fn test_mark_ready_nonexistent_errors() {
        let reg = ModelRegistry::new();
        assert!(reg.mark_ready("nope", "1").is_err());
    }

    // --- LRU last_used_at (§4.2) ---

    #[test]
    fn test_touch_last_used_sets_and_coalesces() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        assert!(reg.get("m1", Some("1")).unwrap().last_used_at.is_none());

        reg.touch_last_used("m1", "1");
        let first = reg
            .get("m1", Some("1"))
            .unwrap()
            .last_used_at
            .expect("touch must set last_used_at");

        // Coarse (1s): an immediate second touch is a no-op, keeping the hot
        // path on a shared read instead of a per-request write.
        reg.touch_last_used("m1", "1");
        let second = reg.get("m1", Some("1")).unwrap().last_used_at.unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn test_touch_last_used_missing_is_noop() {
        let reg = ModelRegistry::new();
        reg.touch_last_used("nope", "1"); // unknown model — must not panic
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.touch_last_used("m1", "2"); // unknown version — must not panic
        assert!(reg.get("m1", Some("1")).unwrap().last_used_at.is_none());
    }

    #[test]
    fn test_lru_eviction_candidate_skips_active_prefers_never_used() {
        let reg = ModelRegistry::new();
        for v in ["1", "2", "3"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.activate_version("m1", "3").unwrap();

        // "2" never used → first candidate; active "3" is never picked.
        reg.touch_last_used("m1", "1");
        assert_eq!(reg.lru_eviction_candidate("m1"), Some("2".to_string()));

        // All non-active used → candidate is one of them, never active "3".
        reg.touch_last_used("m1", "2");
        let c = reg.lru_eviction_candidate("m1").unwrap();
        assert!(
            c == "1" || c == "2",
            "active version must never be a candidate"
        );
    }

    #[test]
    fn test_lru_eviction_candidate_none_when_only_active_loaded() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", "1").unwrap();
        reg.activate_version("m1", "1").unwrap();
        assert_eq!(reg.lru_eviction_candidate("m1"), None);
    }

    // --- Weighted routing (§4.3) ---

    #[test]
    fn test_set_weights_atomic_and_unlisted_zeroed() {
        let reg = ModelRegistry::new();
        for v in ["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
        }

        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 90u32), ("2".into(), 10)]),
        )
        .unwrap();
        assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 90);
        assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 10);

        // Atomic full-set: versions not listed in the new map are zeroed.
        reg.set_weights("m1", &HashMap::from([("2".into(), 50u32)]))
            .unwrap();
        assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 0);
        assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 50);
    }

    #[test]
    fn test_set_weights_unknown_version_rejected() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        let err = reg
            .set_weights("m1", &HashMap::from([("nope".into(), 100u32)]))
            .unwrap_err();
        assert!(matches!(err, AppError::Validation(_)), "got {err:?}");
        // Rejected wholesale: the valid version's weight is untouched.
        assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 0);

        assert!(reg.set_weights("nope", &HashMap::new()).is_err());
    }

    #[test]
    fn test_register_inherits_strategy_weights() {
        let reg = ModelRegistry::new();
        let strategy = ModelStrategyConfig {
            name: "m1".to_string(),
            weights: Some(HashMap::from([("1".to_string(), 80u32)])),
            ..Default::default()
        };
        reg.set_strategy("m1", &strategy).unwrap();

        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 80);
        assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 0);
    }

    #[test]
    fn test_routing_pick_deterministic_single_candidate() {
        let reg = ModelRegistry::new();
        for v in ["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 100u32), ("2".into(), 0)]),
        )
        .unwrap();
        for _ in 0..20 {
            assert_eq!(reg.routing_pick("m1"), Some("1".to_string()));
        }
    }

    #[test]
    fn test_routing_pick_excludes_not_serving_and_zero_weight() {
        let reg = ModelRegistry::new();
        for v in ["1", "2", "3"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.set_weights(
            "m1",
            &HashMap::from([
                ("1".into(), 100u32),
                ("2".into(), 1u32),
                ("3".into(), 100u32),
            ]),
        )
        .unwrap();
        // "1" Failed and "3" still Loading (reset below) → only "2" is eligible.
        reg.set_status("m1", "1", VersionStatus::Failed).unwrap();
        reg.set_status("m1", "3", VersionStatus::Loading).unwrap();
        for _ in 0..20 {
            assert_eq!(reg.routing_pick("m1"), Some("2".to_string()));
        }

        // Impaired still counts as serving.
        reg.set_status("m1", "2", VersionStatus::Impaired).unwrap();
        assert_eq!(reg.routing_pick("m1"), Some("2".to_string()));

        // Degraded does not: no worker is left in rotation, so routing must not
        // hand it traffic (callers fall back to the active version).
        reg.set_status("m1", "2", VersionStatus::Degraded).unwrap();
        assert_eq!(reg.routing_pick("m1"), None);
    }

    #[test]
    fn test_routing_pick_none_when_no_candidate() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        // All weights zero (default) → None (caller falls back to active).
        assert_eq!(reg.routing_pick("m1"), None);
        // Weight > 0 but not serving → None.
        reg.set_weights("m1", &HashMap::from([("1".into(), 100u32)]))
            .unwrap();
        assert_eq!(reg.routing_pick("m1"), None, "Pending is not serving");
        // Unknown model → None.
        assert_eq!(reg.routing_pick("nope"), None);
    }

    #[test]
    fn test_activate_version_does_not_touch_weights() {
        // Registry-level activate moves the pointer only (§4.3): the weight
        // hard-switch lives in the HTTP handler, so internal re-activations
        // (e.g. auto-recycle reload) never clobber a canary split.
        let reg = ModelRegistry::new();
        for v in ["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 90u32), ("2".into(), 10)]),
        )
        .unwrap();

        reg.activate_version("m1", "2").unwrap();
        assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 90);
        assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 10);
    }

    #[test]
    fn test_routing_pick_distribution_roughly_proportional() {
        let reg = ModelRegistry::new();
        for v in ["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 90u32), ("2".into(), 10)]),
        )
        .unwrap();

        let mut v2 = 0usize;
        let n = 10_000;
        for _ in 0..n {
            if reg.routing_pick("m1").as_deref() == Some("2") {
                v2 += 1;
            }
        }
        // Expected 1000 ± wide tolerance (best-effort weights, no flake).
        assert!(
            (500..=1500).contains(&v2),
            "v2 picked {v2}/{n} times, expected ~10%"
        );
    }

    // --- Server-wide status rollup ---

    #[test]
    fn server_status_empty_registry_not_serving_nor_initializing() {
        let reg = ModelRegistry::new();
        let status = reg.server_status();
        assert!(!status.has_serving());
        assert!(status.initializing().is_empty());
        assert!(status.serving_model_names().is_empty());
    }

    fn strategy_with_default(default: Option<&str>) -> crate::config::ModelStrategyConfig {
        crate::config::ModelStrategyConfig {
            name: "m1".to_string(),
            load_policy: "explicit".to_string(),
            default_version: default.map(|s| s.to_string()),
            ..Default::default()
        }
    }

    /// With no configured `default_version`, the replacement for a deleted
    /// active version must be DETERMINISTIC. It used to be "the first serving
    /// version found while iterating a `HashMap`" — neither the newest nor the
    /// configured default, and different from run to run.
    #[test]
    fn removing_the_active_version_picks_the_highest_serving_replacement() {
        let reg = ModelRegistry::new();
        for v in ["1", "2", "3"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.activate_version("m1", "2").unwrap();

        reg.remove("m1", "2").unwrap();

        assert_eq!(
            reg.get_active_version("m1").as_deref(),
            Some("3"),
            "the replacement must be the highest serving version"
        );
    }

    /// When the operator declared a `default_version` and traffic is on another
    /// version, deleting the active one must restore the declared default —
    /// not silently move to whatever else is co-loaded.
    #[test]
    fn removing_the_active_version_prefers_the_configured_default() {
        let reg = ModelRegistry::new();
        for v in ["1", "2", "3"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        // Declared default is 1; traffic is on 2.
        reg.set_strategy("m1", &strategy_with_default(Some("1")))
            .unwrap();
        reg.activate_version("m1", "2").unwrap();

        reg.remove("m1", "2").unwrap();

        assert_eq!(
            reg.get_active_version("m1").as_deref(),
            Some("1"),
            "deleting the active version must restore the configured default_version while it \
             is still serving"
        );
    }

    #[test]
    fn server_status_impaired_counts_as_serving() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
        let status = reg.server_status();
        assert!(status.has_serving());
        assert_eq!(status.serving_model_names(), vec!["m1".to_string()]);
        assert!(status.initializing().is_empty());
    }

    #[test]
    fn server_status_degraded_is_not_serving() {
        // Readiness must never claim a version serves when the request gate
        // refuses it — that mismatch is what made /readyz return 200 while
        // every inference to the model returned 503.
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", "1").unwrap();
        reg.set_status("m1", "1", VersionStatus::Degraded).unwrap();
        let status = reg.server_status();
        assert!(!status.has_serving(), "Degraded has no usable worker");
        assert!(status.serving_model_names().is_empty());
        assert!(
            !reg.is_ready("m1", Some("1")),
            "the request gate must agree with the readiness rollup"
        );
    }

    #[test]
    fn server_status_pending_and_loading_are_initializing() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap(); // Pending
        reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "2", VersionStatus::Loading).unwrap();
        let status = reg.server_status();
        assert!(!status.has_serving());
        let mut init = status.initializing();
        init.sort();
        assert_eq!(
            init,
            vec![
                ("m1".to_string(), "1".to_string()),
                ("m1".to_string(), "2".to_string()),
            ]
        );
    }

    #[test]
    fn server_status_sorted_and_carries_workers_and_loaded_at() {
        let reg = ModelRegistry::new();
        reg.register("b", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("a", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("a", "1").unwrap();
        let status = reg.server_status();
        let names: Vec<&str> = status.entries.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"]);
        let a = &status.entries[0];
        assert_eq!(a.status, VersionStatus::Ready);
        assert!(a.loaded_at.is_some());
        assert_eq!(a.workers, 0);
    }

    #[test]
    fn test_set_status() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();

        let mv = reg.get("m1", Some("1")).unwrap();
        assert_eq!(mv.status, VersionStatus::Ready);
    }

    #[test]
    fn test_is_ready() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        assert!(!reg.is_ready("m1", Some("1")));

        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();

        assert!(reg.is_ready("m1", Some("1")));
    }

    #[test]
    fn test_is_ready_nonexistent() {
        let reg = ModelRegistry::new();
        assert!(!reg.is_ready("nope", Some("1")));
    }

    // --- Activate version ---

    #[test]
    fn test_activate_version() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();

        let ok = reg.activate_version("m1", "1").unwrap();
        assert!(ok);
        assert_eq!(reg.get_active_version("m1"), Some("1".to_string()));
    }

    #[test]
    fn test_activate_not_ready_fails() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        let ok = reg.activate_version("m1", "1").unwrap();
        assert!(!ok);
        assert_eq!(reg.get_active_version("m1"), None);
    }

    #[test]
    fn test_activate_nonexistent_model_errors() {
        let reg = ModelRegistry::new();
        let result = reg.activate_version("nope", "1");
        assert!(result.is_err());
    }

    // --- Deactivate ---

    #[test]
    fn test_deactivate() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
        reg.activate_version("m1", "1").unwrap();

        reg.deactivate("m1");
        assert_eq!(reg.get_active_version("m1"), None);
    }

    // --- Multiple versions ---

    #[test]
    fn test_multiple_versions() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        let versions = reg.list_versions("m1");
        assert_eq!(versions.len(), 2);
    }

    #[test]
    fn test_activate_switches_version() {
        let reg = ModelRegistry::new();
        for v in &["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.set_status("m1", v, VersionStatus::Ready).unwrap();
        }

        reg.activate_version("m1", "1").unwrap();
        assert_eq!(reg.get_active_version("m1"), Some("1".to_string()));

        reg.activate_version("m1", "2").unwrap();
        assert_eq!(reg.get_active_version("m1"), Some("2".to_string()));
    }

    // --- Remove ---

    #[test]
    fn test_remove_version() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        reg.remove("m1", "1").unwrap();
        assert!(reg.get("m1", Some("1")).is_none());
    }

    #[test]
    fn test_remove_auto_activates_another_ready() {
        let reg = ModelRegistry::new();
        for v in &["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.set_status("m1", v, VersionStatus::Ready).unwrap();
        }
        reg.activate_version("m1", "1").unwrap();

        reg.remove("m1", "1").unwrap();
        // Should auto-activate v2
        assert_eq!(reg.get_active_version("m1"), Some("2".to_string()));
    }

    #[test]
    fn test_remove_active_no_other_ready_clears_active() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
        reg.activate_version("m1", "1").unwrap();

        reg.remove("m1", "1").unwrap();
        assert_eq!(reg.get_active_version("m1"), None);
    }

    #[test]
    fn test_remove_last_version_removes_model() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        reg.remove("m1", "1").unwrap();
        assert!(reg.list_loaded().is_empty());
    }

    // --- list_loaded ---

    #[test]
    fn test_list_loaded_empty() {
        let reg = ModelRegistry::new();
        assert!(reg.list_loaded().is_empty());
    }

    #[test]
    fn test_list_loaded_multiple_models() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("m2", "1", test_config(), ModelType::Ensemble, tmp_dir())
            .unwrap();

        let loaded = reg.list_loaded();
        assert_eq!(loaded.len(), 2);
    }

    // --- Set workers ---

    #[test]
    fn test_set_workers() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        let workers = vec![WorkerInfo {
            worker_id: 0,
            device: "cpu:0".to_string(),
            endpoint: "ipc:///tmp/w0.sock".to_string(),
            pid: Some(1234),
            status: WorkerStatus::Ready,
            capacity: None,
        }];
        reg.set_workers("m1", "1", workers).unwrap();

        let mv = reg.get("m1", Some("1")).unwrap();
        assert_eq!(mv.workers.len(), 1);
        assert_eq!(mv.workers[0].pid, Some(1234));
    }

    // --- get with active version ---

    #[test]
    fn test_get_uses_active_version_when_none_specified() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
        reg.activate_version("m1", "1").unwrap();

        let mv = reg.get("m1", None).unwrap();
        assert_eq!(mv.version, "1");
    }

    #[test]
    fn test_get_returns_none_when_no_active() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        let mv = reg.get("m1", None);
        assert!(mv.is_none());
    }

    // --- Strategy ---

    #[test]
    fn test_set_and_get_strategy() {
        let reg = ModelRegistry::new();
        let strategy = ModelStrategyConfig {
            name: "m1".to_string(),
            load_policy: "latest".to_string(),
            max_loaded_versions: Some(2),
            ..Default::default()
        };

        reg.set_strategy("m1", &strategy).unwrap();
        let got = reg.get_strategy("m1").unwrap();
        assert_eq!(got.load_policy, "latest");
        assert_eq!(got.max_loaded_versions, Some(2));
    }

    // --- set_status on nonexistent ---

    #[test]
    fn test_set_status_nonexistent_model_errors() {
        let reg = ModelRegistry::new();
        let result = reg.set_status("nope", "1", VersionStatus::Ready);
        assert!(result.is_err());
    }

    #[test]
    fn test_set_status_nonexistent_version_errors() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();

        let result = reg.set_status("m1", "99", VersionStatus::Ready);
        assert!(result.is_err());
    }

    // --- Concurrent access ---

    #[test]
    fn test_list_loaded_keys() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("m2", "1", test_config(), ModelType::Ensemble, tmp_dir())
            .unwrap();

        let keys = reg.list_loaded_keys();
        assert_eq!(keys.len(), 3);
        assert!(keys.contains(&("m1".to_string(), "1".to_string())));
        assert!(keys.contains(&("m1".to_string(), "2".to_string())));
        assert!(keys.contains(&("m2".to_string(), "1".to_string())));
    }

    #[test]
    fn test_list_loaded_keys_empty() {
        let reg = ModelRegistry::new();
        assert!(reg.list_loaded_keys().is_empty());
    }

    #[tokio::test]
    async fn test_concurrent_reads_and_writes() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
        reg.activate_version("m1", "1").unwrap();

        let reg_clone = reg.clone();
        let mut handles = Vec::new();

        // Spawn concurrent readers
        for _ in 0..10 {
            let r = reg_clone.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..100 {
                    assert!(r.is_ready("m1", Some("1")));
                    let _ = r.get("m1", None);
                    let _ = r.get_active_version("m1");
                }
            }));
        }

        // Spawn concurrent writers
        for i in 0..5 {
            let r = reg_clone.clone();
            handles.push(tokio::spawn(async move {
                let v = format!("{}", i + 2);
                r.register("m1", &v, test_config(), ModelType::LitAPI, tmp_dir())
                    .unwrap();
                r.set_status("m1", &v, VersionStatus::Ready).unwrap();
            }));
        }

        for h in handles {
            h.await.unwrap();
        }
    }

    /// E6 (model-upload-and-retire-plan part 3): removing a version must
    /// also drop its key from the entry's strategy `weights` map — a dead
    /// key there is a dirty read for anything that reads weights directly.
    #[test]
    fn remove_version_drops_dead_weight_key() {
        let reg = ModelRegistry::new();
        reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 60u32), ("2".into(), 40)]),
        )
        .unwrap();

        reg.remove("m1", "1").unwrap();

        let snap = reg.snapshot_strategies();
        assert_eq!(snap.len(), 1, "model entry must survive while v2 remains");
        let weights = &snap[0].3;
        assert!(
            !weights.contains_key("1"),
            "deleted version must not leave a dead weight key: {weights:?}"
        );
        assert_eq!(weights.get("2"), Some(&40));
    }

    #[test]
    fn test_routing_pick_with_large_weights_does_not_overflow() {
        // u32 weight sum: two versions at 3e9 each overflow the `total`
        // accumulator (debug builds panic, release wraps to garbage). Weights
        // come from operator config, so this is config-error territory — but
        // the pick must not panic or misdistribute.
        let reg = ModelRegistry::new();
        for v in ["1", "2"] {
            reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg.set_weights(
            "m1",
            &HashMap::from([
                ("1".into(), 3_000_000_000u32),
                ("2".into(), 3_000_000_000u32),
            ]),
        )
        .unwrap();
        for _ in 0..50 {
            assert!(
                reg.routing_pick("m1").is_some(),
                "weighted pick must not panic on a large weight sum"
            );
        }
    }
}
