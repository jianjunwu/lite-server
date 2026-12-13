//! Lifecycle serialization locks and the post-warmup completion guard.

use super::WorkerManager;
use crate::error::AppError;
use crate::inference_queue::model_version_key;
use crate::registry::types::VersionStatus;
use std::sync::Arc;

/// Insertion-count threshold that triggers a sweep of dead (no-strong-ref)
/// lock entries. Reaching it prunes released keys; keys still held are
/// always retained, so a burst of live locks may temporarily exceed it.
const LIFECYCLE_LOCK_PRUNE_THRESHOLD: usize = 256;

impl WorkerManager {
    /// Acquire (creating on first use) the named async lock for a lifecycle
    /// scope. The map mutex is held only to upgrade or install the per-key
    /// lock, never across the await.
    ///
    /// The map stores a `Weak` so released scopes do not pin their mutex.
    /// Upgrade and install both happen under the map lock, so a caller can
    /// never observe a fresh `Arc` for a key while another caller still holds
    /// the old one. Once the map crosses the prune threshold, dead entries
    /// are dropped; entries with a live strong reference are kept even when
    /// that leaves the map temporarily above the threshold.
    fn lifecycle_lock(
        locks: &std::sync::Mutex<
            std::collections::HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>,
        >,
        key: String,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lock) = map.get(&key).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        if map.len() >= LIFECYCLE_LOCK_PRUNE_THRESHOLD {
            map.retain(|_, weak| weak.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        map.insert(key, Arc::downgrade(&lock));
        lock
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;

    use std::collections::HashMap;
    use std::sync::{Mutex, Weak};

    type TestLockMap = Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>;

    fn test_manager() -> WorkerManager {
        WorkerManager::new(
            Arc::new(ModelRegistry::new()),
            std::env::temp_dir(),
            Arc::new(InferenceQueue::new()),
            "warn".to_string(),
            Arc::new(CallbackRunner::new()),
        )
    }

    /// While the lock is held by one caller, every lookup for the same key
    /// must return the same allocation.
    #[test]
    fn lifecycle_lock_shares_an_arc_while_held() {
        let map = TestLockMap::default();
        let first = WorkerManager::lifecycle_lock(&map, "m:1".to_string());
        let second = WorkerManager::lifecycle_lock(&map, "m:1".to_string());
        assert!(Arc::ptr_eq(&first, &second));
    }

    /// Once every owner is gone, the stored Weak is dead and a later lookup
    /// replaces it with a fresh allocation (never resurrecting the old one).
    #[test]
    fn lifecycle_lock_replaces_the_weak_after_release() {
        let map = TestLockMap::default();
        let first = WorkerManager::lifecycle_lock(&map, "m:1".to_string());
        let weak_before = Arc::downgrade(&first);
        drop(first);
        assert!(weak_before.upgrade().is_none());

        let fresh = WorkerManager::lifecycle_lock(&map, "m:1".to_string());
        let stored = map
            .lock()
            .unwrap()
            .get("m:1")
            .and_then(Weak::upgrade)
            .expect("the fresh lock must be installed in the map");
        assert!(Arc::ptr_eq(&fresh, &stored));
    }

    /// The threshold sweep drops released keys but keeps a key whose lock is
    /// still held, and that key's identity is preserved across the sweep.
    #[test]
    fn lifecycle_lock_prune_keeps_held_and_drops_released() {
        let map = TestLockMap::default();
        let held = WorkerManager::lifecycle_lock(&map, "held".to_string());
        for i in 0..(LIFECYCLE_LOCK_PRUNE_THRESHOLD * 2) {
            drop(WorkerManager::lifecycle_lock(&map, format!("dead{i}")));
        }
        let len = map.lock().unwrap().len();
        assert!(
            len <= LIFECYCLE_LOCK_PRUNE_THRESHOLD,
            "released lifecycle locks accumulated: {len} entries"
        );
        let again = WorkerManager::lifecycle_lock(&map, "held".to_string());
        assert!(Arc::ptr_eq(&held, &again));
    }

    /// Concurrent lookups for the same key converge on one allocation while
    /// at least one caller is still holding it.
    #[test]
    fn lifecycle_lock_concurrent_lookups_share_one_arc() {
        let map = TestLockMap::default();
        let barrier = std::sync::Barrier::new(8);
        let ptrs = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let lock = WorkerManager::lifecycle_lock(&map, "shared".to_string());
                    ptrs.lock().unwrap().push(Arc::as_ptr(&lock) as usize);
                    barrier.wait();
                });
            }
        });
        let ptrs = ptrs.into_inner().unwrap();
        assert!(ptrs.windows(2).all(|pair| pair[0] == pair[1]));
    }

    /// Released lifecycle keys must not accumulate: after many load/teardown
    /// cycles the maps are swept back to a bounded size instead of retaining
    /// every historical (model, version) name forever.
    #[tokio::test]
    async fn released_lifecycle_locks_do_not_grow_without_bound() {
        let wm = test_manager();
        for i in 0..(LIFECYCLE_LOCK_PRUNE_THRESHOLD * 3) {
            drop(wm.lock_lifecycle("m", &i.to_string()).await);
            drop(wm.lock_model_lifecycle(&format!("m{i}")).await);
        }
        let versions = wm.lifecycle_locks.lock().unwrap().len();
        let models = wm.model_lifecycle_locks.lock().unwrap().len();
        assert!(
            versions <= LIFECYCLE_LOCK_PRUNE_THRESHOLD,
            "released version lifecycle locks accumulated: {versions} entries"
        );
        assert!(
            models <= LIFECYCLE_LOCK_PRUNE_THRESHOLD,
            "released model lifecycle locks accumulated: {models} entries"
        );
    }
}
