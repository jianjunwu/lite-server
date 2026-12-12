// Tests moved out of lifecycle.rs to keep its file under the size ratchet.
// Compiled inside `mod tests` via include!; `use super::*` comes from there.

#[test]
fn should_report_registration_alive_only_while_loading_and_not_cancelled() {
    let registry = ModelRegistry::new();
    registry
        .register(
            "m",
            "1",
            crate::config::ModelConfig::default(),
            crate::registry::types::ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    registry
        .set_status("m", "1", VersionStatus::Loading)
        .unwrap();
    let token = tokio_util::sync::CancellationToken::new();

    assert!(
        load_registration_alive(&registry, &token, "m", "1"),
        "Loading version + live token → registration may proceed"
    );

    token.cancel();
    assert!(
        !load_registration_alive(&registry, &token, "m", "1"),
        "cancelled shutdown token → stop registering"
    );

    let token2 = tokio_util::sync::CancellationToken::new();
    registry.mark_ready("m", "1").unwrap();
    assert!(
        !load_registration_alive(&registry, &token2, "m", "1"),
        "status flipped out of Loading → stop registering"
    );
    assert!(
        !load_registration_alive(&registry, &token2, "m", "2"),
        "registry entry gone (concurrent unload) → stop registering"
    );
}

/// force_unload_version must clean the registry (and be a no-op
/// for versions that never existed — the delete escalation path calls
/// it blindly after a failed graceful unload).
#[test]
fn test_force_unload_version_cleans_registry_and_is_idempotent() {
    let registry = Arc::new(ModelRegistry::new());
    registry
        .register(
            "m",
            "1",
            crate::config::ModelConfig::default(),
            crate::registry::types::ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    registry.mark_ready("m", "1").unwrap();
    let wm = Arc::new(WorkerManager::new(
        registry.clone(),
        std::env::temp_dir(),
        Arc::new(InferenceQueue::new()),
        "error".to_string(),
        Arc::new(CallbackRunner::new()),
    ));

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        wm.force_unload_version("m", "1").await.unwrap();
        assert!(
            registry.get("m", Some("1")).is_none(),
            "version must be removed"
        );
        // Idempotent: a second call on the deleted version is a no-op.
        wm.force_unload_version("m", "1").await.unwrap();
    });
}

    /// Concurrent handshakes complete out of order, but registration must
    /// stay index-aligned by worker_id (routing pins by Vec index).
    #[cfg(unix)]
    #[tokio::test]
    async fn test_parallel_startup_preserves_worker_order() {
        let (wm, registry, repo) = parallel_harness("order", 1, Some(2)).await;

        let workers = registry
            .get("order", Some("1"))
            .expect("version registered")
            .workers;
        assert_eq!(workers.len(), 2);
        assert_eq!(workers[0].worker_id.as_u32(), 0, "slot 0 must be worker 0");
        assert_eq!(workers[1].worker_id.as_u32(), 1, "slot 1 must be worker 1");
        assert_eq!(
            wm.get_zmq_clients("order", "1").await.map(|c| c.len()),
            Some(2),
            "one zmq client per worker, index-aligned"
        );

        // Each worker that reached the ready handshake reports one startup
        // duration sample.
        let startup_samples = crate::metrics::prometheus::WORKER_STARTUP_DURATION
            .with_label_values(&["order", "1"])
            .get_sample_count();
        assert!(
            startup_samples >= 2,
            "both ready workers must record a startup duration, got {startup_samples}"
        );

        let _ = wm.unload_model("order", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// The per-(model, version) lifecycle lock must admit exactly one holder
    /// at a time, while a different version of the same model stays
    /// independent.
    #[tokio::test]
    async fn lifecycle_lock_serializes_the_same_version_only() {
        let wm = Arc::new(WorkerManager::new(
            Arc::new(ModelRegistry::new()),
            std::path::PathBuf::new(),
            Arc::new(InferenceQueue::new()),
            "debug".to_string(),
            Arc::new(CallbackRunner::new()),
        ));

        let guard = wm.lock_lifecycle("m", "1").await;
        let wm_queued = wm.clone();
        let entered = Arc::new(tokio::sync::Notify::new());
        let entered_queued = entered.clone();
        let queued = tokio::spawn(async move {
            let _guard = wm_queued.lock_lifecycle("m", "1").await;
            entered_queued.notify_one();
        });

        assert!(
            tokio::time::timeout(Duration::from_millis(100), entered.notified())
                .await
                .is_err(),
            "a second holder entered the same (model, version) critical section"
        );

        let _other_version = tokio::time::timeout(Duration::from_secs(1), wm.lock_lifecycle("m", "2"))
            .await
            .expect("a different version is a different lifecycle scope");

        drop(guard);
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("the queued holder must acquire after the first releases");
        queued.await.unwrap();
    }
