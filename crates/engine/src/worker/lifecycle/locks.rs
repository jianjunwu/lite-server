//! Lifecycle serialization locks and the post-warmup completion guard.

use super::WorkerManager;
use crate::error::AppError;
use crate::inference_queue::model_version_key;
use crate::registry::types::VersionStatus;
use std::sync::Arc;

impl WorkerManager {
    /// Acquire (creating on first use) the named async lock for a lifecycle
    /// scope. The map mutex is held only to clone the per-key lock, never
    /// across the await.
    fn lifecycle_lock(
        locks: &std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
        key: String,
    ) -> Arc<tokio::sync::Mutex<()>> {
        locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Serialize lifecycle work for one (model, version).
    pub(super) async fn lock_lifecycle(
        &self,
        model_name: &str,
        version: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let key = model_version_key(model_name, version);
        Self::lifecycle_lock(&self.lifecycle_locks, key)
            .lock_owned()
            .await
    }

    /// Serialize load/reload for one model, before taking a version lock.
    pub(super) async fn lock_model_lifecycle(
        &self,
        model_name: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        Self::lifecycle_lock(&self.model_lifecycle_locks, model_name.to_string())
            .lock_owned()
            .await
    }

    /// Enforce the model's `max_loaded_versions` strategy: evict
    /// least-recently-used non-active versions until there is room for one
    /// more. The active version is never evicted; if it is the only version
    /// left, the limit is exceeded with a warning rather than blocking the
    /// load (e.g. limit=1 must not break "load v2 → activate v2" cutover).
    pub(super) async fn enforce_max_loaded_versions(
        &self,
        model_name: &str,
    ) -> Result<(), AppError> {
        let max = self
            .registry
            .strategy(model_name)
            .and_then(|s| s.max_loaded_versions);
        let Some(max) = max else { return Ok(()) };

        loop {
            let loaded = self.registry.list_versions(model_name).len();
            if loaded < max {
                return Ok(());
            }
            match self.registry.lru_eviction_candidate(model_name) {
                Some(victim) => {
                    tracing::info!(
                        model = %model_name, version = %victim,
                        max_loaded_versions = max,
                        "evicting LRU version to satisfy max_loaded_versions"
                    );
                    self.unload_version(model_name, &victim).await?;
                }
                None => {
                    tracing::warn!(
                        model = %model_name, max_loaded_versions = max,
                        "max_loaded_versions exceeded: only the active version remains"
                    );
                    return Ok(());
                }
            }
        }
    }

    /// Finish a load whose warmup just succeeded. The registry is re-read
    /// because a force unload (the escalation path, exempt from the lifecycle
    /// lock) can remove the entry or flip it to Unloading/Failed while warmup
    /// runs; only a version still WarmingUp may become Ready. Any other state
    /// tears the runtime footprint down instead of stranding it.
    pub(super) async fn complete_warmup(
        &self,
        model_name: &str,
        version: &str,
    ) -> Result<(), AppError> {
        match self.registry.get(model_name, Some(version)) {
            Some(mv) if mv.status == VersionStatus::WarmingUp => {}
            Some(mv) => {
                let e = AppError::Internal(format!(
                    "warmup of {model_name} {version} aborted: version is {:?}",
                    mv.status
                ));
                self.teardown_version_runtime(model_name, version).await;
                return Err(e);
            }
            None => {
                self.teardown_version_runtime(model_name, version).await;
                return Err(AppError::version_not_found(model_name, version));
            }
        }
        if let Err(e) = self.registry.mark_ready(model_name, version) {
            self.mark_load_failed(model_name, version);
            self.teardown_version_runtime(model_name, version).await;
            return Err(e);
        }
        Ok(())
    }
}
