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

/// A fake worker process that emits a ready handshake and then idles.
/// Used to drive the load path without a real Python worker.
#[cfg(unix)]
struct HandshakeLauncher;

#[cfg(unix)]
impl crate::worker::launch::WorkerLauncher for HandshakeLauncher {
    fn command(&self, _spec: &crate::worker::launch::WorkerLaunchSpec) -> tokio::process::Command {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("printf '%s\\n' '{\"status\":\"ready\",\"worker_id\":0}'; exec sleep 300");
        cmd
    }
}

/// A version must not be routable (Ready) before its inference queue is
/// registered: the old no-warmup path marked Ready first and registered
/// the queue afterwards, so a request in that window answered 503.
#[cfg(unix)]
#[tokio::test]
async fn should_register_queue_before_marking_version_ready() {
    let repo = std::env::temp_dir().join(format!("lite-server-queue-ready-{}", std::process::id()));
    let model_dir = repo.join("qr").join("1");
    std::fs::create_dir_all(&model_dir).unwrap();
    // The launcher substitutes the process, but load_model still requires
    // model.py for a Python-backed model.
    std::fs::write(model_dir.join("model.py"), "# substituted launcher\n").unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let queue = Arc::new(InferenceQueue::new());
    let wm = Arc::new(
        WorkerManager::new(
            registry.clone(),
            repo.clone(),
            queue.clone(),
            "warn".to_string(),
            Arc::new(CallbackRunner::new()),
        )
        .with_launcher(Arc::new(HandshakeLauncher)),
    );

    let (reached_tx, reached_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    *super::lifecycle_test_hooks::READY_HOOK
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(super::lifecycle_test_hooks::ReadyHook {
        model: "qr".to_string(),
        version: "1".to_string(),
        reached: reached_tx,
        release: release_rx,
    });

    let config = ModelConfig {
        startup_timeout: 5.0,
        worker_kill_timeout: 0.2,
        ..Default::default()
    };
    let load_wm = wm.clone();
    let load = tokio::spawn(async move { load_wm.load_model("qr", "1", &config).await });

    timeout(Duration::from_secs(5), reached_rx)
        .await
        .expect("load never reached the ready transition")
        .expect("the ready hook was dropped without signalling");

    assert!(
        queue.has_queue("qr", "1"),
        "the inference queue must be registered before the version can serve"
    );
    assert!(
        !registry.is_ready("qr", Some("1")),
        "the version must not be Ready while its queue is still being wired"
    );

    release_tx.send(()).unwrap();
    load.await
        .expect("load task panicked")
        .expect("load should succeed");

    assert!(
        registry.is_ready("qr", Some("1")),
        "the version becomes Ready once the queue exists"
    );
    assert!(queue.has_queue("qr", "1"));

    let _ = wm.unload_model("qr", Some("1")).await;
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

/// `shutdown` used to unload only keys present in `self.workers`. An
/// ensemble version never enters that map (it spawns no workers), so its
/// status coordinator kept ticking and its registry entry stayed Ready
/// across teardown / an embedded re-run. Both must be reclaimed.
#[tokio::test]
async fn shutdown_reclaims_ensemble_status_coordinator_and_registry_entry() {
    let tag = "ensshutdown";
    let repo = std::env::temp_dir().join(format!(
        "lite-server-ensshutdown-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let model_dir = repo.join(tag).join("1");
    std::fs::create_dir_all(&model_dir).unwrap();
    std::fs::write(
        model_dir.join("config.yaml"),
        "ensemble:\n  output: \"$a.output\"\n  steps:\n    - name: a\n      model: m1\n      version: \"1\"\n      inputs:\n        x: \"$request\"\n",
    )
    .unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let wm = WorkerManager::new(
        registry.clone(),
        repo.clone(),
        Arc::new(InferenceQueue::new()),
        "error".to_string(),
        Arc::new(CallbackRunner::new()),
    )
    .with_ensemble_plans(Arc::new(crate::ensemble::EnsemblePlanCache::new()));

    let config = ModelConfig {
        health_check_interval: 0.05,
        ..Default::default()
    };
    wm.load_model(tag, "1", &config)
        .await
        .expect("valid ensemble must load");
    assert_eq!(
        registry.get(tag, Some("1")).unwrap().status,
        VersionStatus::Ready,
        "precondition: ensemble loaded Ready"
    );
    assert_eq!(
        wm.status_coordinators.read().await.len(),
        1,
        "precondition: an ensemble status coordinator is running"
    );

    wm.shutdown().await;

    assert!(
        wm.status_coordinators.read().await.is_empty(),
        "shutdown must reclaim every remaining status coordinator"
    );
    assert!(
        registry.get(tag, Some("1")).is_none(),
        "shutdown must unload the ensemble registry entry, not leave it Ready"
    );

    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
    fn rewarm_fallback_budget_is_max_of_startup_timeout_and_300s() {
        let small = crate::config::ModelConfig {
            startup_timeout: 10.0,
            ..Default::default()
        };
        assert_eq!(warmup_fallback_budget(&small), Duration::from_secs(300));
        let large = crate::config::ModelConfig {
            startup_timeout: 600.0,
            ..Default::default()
        };
        assert_eq!(warmup_fallback_budget(&large), Duration::from_secs(600));
    }

#[tokio::test]
async fn test_enforce_max_loaded_versions_no_limit_is_noop() {
    let registry = Arc::new(ModelRegistry::new());
    registry.set_strategy("m", &lru_strategy(None)).unwrap();
    for v in ["1", "2", "3"] {
        registry
            .register(
                "m",
                v,
                ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
    }

    let wm = lru_test_manager(&registry);
    wm.enforce_max_loaded_versions("m").await.unwrap();
    assert_eq!(
        registry.list_versions("m").len(),
        3,
        "no limit → nothing evicted"
    );
}

/// The force path deletes the worker's ZMQ socket file. It must first let
/// the monitor reap the process: a live worker can re-create the IPC path,
/// so deleting it eagerly races a reload that binds the same socket.
/// Observable ordering: the path survives until the reap channel resolves.
#[cfg(unix)]
#[tokio::test]
async fn force_unload_waits_for_the_reap_before_removing_the_socket() {
    let tag = "fur";
    let dir = std::env::temp_dir().join(format!("lite-server-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let socket = dir.join("worker.sock");
    std::fs::write(&socket, b"stale").unwrap();

    let registry = Arc::new(ModelRegistry::new());
    registry
        .register(
            tag,
            "1",
            ModelConfig::default(),
            crate::registry::types::ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    let wm = Arc::new(WorkerManager::new(
        registry,
        std::env::temp_dir(),
        Arc::new(InferenceQueue::new()),
        "error".to_string(),
        Arc::new(CallbackRunner::new()),
    ));

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let (done_tx, done_rx) = oneshot::channel::<()>();
    wm.workers.write().await.insert(
        model_version_key(tag, "1"),
        vec![WorkerProcess {
            worker_id: 0,
            endpoint: format!("ipc://{}", socket.display()),
            server_token: String::new(),
            shutdown_tx: Some(shutdown_tx),
            done_rx: Some(done_rx),
            kill_timeout: Duration::from_secs(5),
        }],
    );

    let unload = {
        let wm = wm.clone();
        tokio::spawn(async move { wm.force_unload_version(tag, "1").await })
    };

    // Force-unload signals the monitor first; the reap is still pending.
    shutdown_rx
        .await
        .expect("the force path must signal the worker to die");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        socket.exists(),
        "the socket path must survive until the monitor has reaped the worker"
    );

    let _ = done_tx.send(());
    unload
        .await
        .expect("unload task must not panic")
        .expect("force unload must succeed");
    assert!(
        !socket.exists(),
        "the socket is removed once the monitor's reap resolves"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
