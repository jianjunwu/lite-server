use super::*;

// ===== Direct unit coverage of watcher decisions =====

/// Table-driven lock on the notify -> watcher event-kind boundary. The
/// rename-to-Create promotion is load-bearing: atomic deploys move a version
/// dir INTO the repo, and notify reports that as Modify(Name(..)) — losing
/// the promotion silences the manual-mode "new version" warning.
#[test]
fn watch_event_kind_from_notify_event_kind_table() {
    use notify::event::{
        AccessKind, AccessMode, CreateKind, DataChange, MetadataKind, ModifyKind, RemoveKind,
        RenameMode,
    };

    let cases = [
        (
            notify::EventKind::Create(CreateKind::Any),
            WatchEventKind::Create,
        ),
        (
            notify::EventKind::Create(CreateKind::File),
            WatchEventKind::Create,
        ),
        (
            notify::EventKind::Create(CreateKind::Folder),
            WatchEventKind::Create,
        ),
        (
            notify::EventKind::Modify(ModifyKind::Name(RenameMode::To)),
            WatchEventKind::Create,
        ),
        (
            notify::EventKind::Modify(ModifyKind::Name(RenameMode::From)),
            WatchEventKind::Create,
        ),
        (
            notify::EventKind::Modify(ModifyKind::Name(RenameMode::Both)),
            WatchEventKind::Create,
        ),
        (
            notify::EventKind::Modify(ModifyKind::Any),
            WatchEventKind::Modify,
        ),
        (
            notify::EventKind::Modify(ModifyKind::Data(DataChange::Content)),
            WatchEventKind::Modify,
        ),
        (
            notify::EventKind::Modify(ModifyKind::Metadata(MetadataKind::Any)),
            WatchEventKind::Modify,
        ),
        (
            notify::EventKind::Remove(RemoveKind::Any),
            WatchEventKind::Remove,
        ),
        (
            notify::EventKind::Remove(RemoveKind::File),
            WatchEventKind::Remove,
        ),
        (
            notify::EventKind::Remove(RemoveKind::Folder),
            WatchEventKind::Remove,
        ),
        (
            notify::EventKind::Access(AccessKind::Read),
            WatchEventKind::Other,
        ),
        (
            notify::EventKind::Access(AccessKind::Open(AccessMode::Read)),
            WatchEventKind::Other,
        ),
        (
            notify::EventKind::Access(AccessKind::Any),
            WatchEventKind::Other,
        ),
        (notify::EventKind::Other, WatchEventKind::Other),
        (notify::EventKind::Any, WatchEventKind::Other),
    ];

    for (input, expected) in cases {
        assert_eq!(
            WatchEventKind::from(input),
            expected,
            "notify kind {:?} must map to {:?}",
            input,
            expected
        );
    }
}

/// Ignored paths (endpoint modules, Python caches and bytecode) and
/// unclassifiable paths (invalid identifiers, outside the repo) must produce
/// no reload, no lifecycle action, and no log — not merely return Ok. The
/// negative control proves the harness would notice a processed event: an
/// ordinary file on the live version reaches the hot_reload=false gate.
#[test]
fn ignored_and_unclassifiable_paths_have_no_side_effects() {
    let tmp = test_repo_dir("ignored-paths");
    let version_dir = tmp.join("m").join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(version_dir.join("model.py"), "x = 1\n").unwrap();

    testkit::test_tracing::ensure_always_on_subscriber();
    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let version_dir = version_dir.clone();
        async move {
            let registry = Arc::new(ModelRegistry::new());
            // hot_reload=false keeps even the mutant-fallout cheap: an
            // ignored arm that gets breached shows up as a flag-gate skip
            // log instead of a worker spawn.
            let cfg = ModelConfig {
                hot_reload_patterns: Vec::new(),
                ..Default::default()
            };
            registry
                .register("m", "1", cfg, ModelType::LitAPI, version_dir.clone())
                .unwrap();
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let trigger: Option<mpsc::Sender<()>> = None;
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);

            let ignored: Vec<(PathBuf, WatchEventKind)> = vec![
                (
                    version_dir.join("custom_endpoint.py"),
                    WatchEventKind::Modify,
                ),
                (version_dir.join("__pycache__"), WatchEventKind::Create),
                (version_dir.join("model.pyc"), WatchEventKind::Modify),
                (version_dir.join("model.pyo"), WatchEventKind::Modify),
                // Cache dir as a path component, not the file name.
                (
                    version_dir.join("__pycache__").join("model.cpython-311.py"),
                    WatchEventKind::Modify,
                ),
                // Invalid identifier — dropped by classification.
                (
                    tmp.join("not a model").join("1").join("model.py"),
                    WatchEventKind::Modify,
                ),
                // Outside the repo — strip_prefix fails, dropped silently.
                (
                    std::env::temp_dir()
                        .join(format!("lite-server-elsewhere-{}.py", std::process::id())),
                    WatchEventKind::Modify,
                ),
            ];
            process_watch_events(
                ignored,
                tmp.clone(),
                wm.clone(),
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await
            .unwrap();
            assert!(
                last_reload.is_empty(),
                "ignored paths must not reach the reload set"
            );

            // Negative control: an ordinary file on the live version IS
            // processed — without this, the batch above could pass because
            // every path was dropped for an unrelated reason.
            process_watch_events(
                vec![(version_dir.join("model.py"), WatchEventKind::Modify)],
                tmp.clone(),
                wm,
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await
            .unwrap();
            assert!(
                last_reload.is_empty(),
                "hot_reload=false: no cooldown entry may be recorded"
            );
        }
    });

    let processed = messages
        .iter()
        .filter(|m| m.contains("Hot reload: skipping"))
        .count();
    assert_eq!(
        processed, 1,
        "exactly the negative-control model.py may be processed; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

/// The pattern gate: with hot_reload_patterns configured, a change whose
/// files match nothing must skip (and record no cooldown entry), while a
/// matching change must proceed into the reload path. m2's on-disk
/// config.yaml is deliberately invalid so the proceeding reload fails fast
/// at validate-then-swap instead of spawning workers.
#[tokio::test]
async fn hot_reload_patterns_gate_skips_non_matching_files() {
    let tmp = test_repo_dir("patterns");
    let m1_dir = tmp.join("m1").join("1");
    let m2_dir = tmp.join("m2").join("1");
    tokio::fs::create_dir_all(&m1_dir).await.unwrap();
    tokio::fs::create_dir_all(&m2_dir).await.unwrap();
    tokio::fs::write(m1_dir.join("config.yaml"), "hot_reload: true\n")
        .await
        .unwrap();
    tokio::fs::write(m2_dir.join("model.py"), "x = 1\n")
        .await
        .unwrap();
    tokio::fs::write(m2_dir.join("config.yaml"), ":\nnot: [valid")
        .await
        .unwrap();

    let registry = Arc::new(ModelRegistry::new());
    // Patterns stay at the ["*.py"] default: config.yaml must not match.
    let cfg1 = ModelConfig {
        hot_reload: true,
        ..Default::default()
    };
    registry
        .register("m1", "1", cfg1, ModelType::LitAPI, m1_dir.clone())
        .unwrap();
    let cfg2 = ModelConfig {
        hot_reload: true,
        ..Default::default()
    };
    registry
        .register("m2", "1", cfg2, ModelType::LitAPI, m2_dir.clone())
        .unwrap();
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let trigger: Option<mpsc::Sender<()>> = None;
    let mut last_reload = std::collections::HashMap::new();
    let flag = AtomicBool::new(true);

    testkit::test_tracing::ensure_always_on_subscriber();
    let (subscriber, messages) = capture_subscriber();
    let _guard = tracing::subscriber::set_default(subscriber);

    process_watch_events(
        vec![
            (m1_dir.join("config.yaml"), WatchEventKind::Modify),
            (m2_dir.join("model.py"), WatchEventKind::Modify),
        ],
        tmp.clone(),
        wm,
        registry.clone(),
        &mut last_reload,
        &crate::config::ServerTunables::default(),
        &flag,
        &trigger,
    )
    .await
    .unwrap();

    let out = messages.0.lock().unwrap().clone();
    let skipped: Vec<&String> = out
        .iter()
        .filter(|m| m.contains("(no pattern match)"))
        .collect();
    assert_eq!(
        skipped.len(),
        1,
        "exactly the non-matching m1 config.yaml must hit the pattern gate; got: {:?}",
        out
    );
    assert!(
        skipped[0].contains("m1"),
        "the pattern-gate skip must name m1; got: {:?}",
        out
    );
    assert!(
        !last_reload.contains_key(&("m1".to_string(), "1".to_string())),
        "a skipped version must record no cooldown entry"
    );
    assert!(
        last_reload.contains_key(&("m2".to_string(), "1".to_string())),
        "a matching file must proceed past the pattern gate"
    );
    assert!(
        out.iter().any(|m| m.contains("reloading m2 version 1")),
        "the matching version must enter the reload path; got: {:?}",
        out
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// The per-version cooldown boundary, driven by tokio's paused clock so the
/// elapsed-vs-cooldown comparison is exact — no real sleeps. The model has
/// hot_reload=false so the post-cooldown branch stops at the flag gate
/// (observable, no worker spawn); elapsed == cooldown is NOT within the
/// cooldown and must not skip.
#[tokio::test(start_paused = true)]
async fn hot_reload_cooldown_skips_recent_and_fires_at_boundary() {
    let tmp = test_repo_dir("cooldown");
    let version_dir = tmp.join("m").join("1");
    tokio::fs::create_dir_all(&version_dir).await.unwrap();
    tokio::fs::write(version_dir.join("model.py"), "x = 1\n")
        .await
        .unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let cfg = ModelConfig {
        hot_reload_patterns: Vec::new(),
        ..Default::default()
    };
    registry
        .register("m", "1", cfg, ModelType::LitAPI, version_dir.clone())
        .unwrap();
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let trigger: Option<mpsc::Sender<()>> = None;
    let tunables = crate::config::ServerTunables {
        hot_reload_cooldown_secs: 10.0,
        ..Default::default()
    };
    let flag = AtomicBool::new(true);

    let key = ("m".to_string(), "1".to_string());
    let mut last_reload: std::collections::HashMap<(String, String), Instant> =
        std::collections::HashMap::new();
    // A reload "just happened": within the 10s cooldown.
    last_reload.insert(key.clone(), Instant::now());

    testkit::test_tracing::ensure_always_on_subscriber();
    let (subscriber, messages) = capture_subscriber();
    let _guard = tracing::subscriber::set_default(subscriber);

    process_watch_events(
        vec![(version_dir.join("model.py"), WatchEventKind::Modify)],
        tmp.clone(),
        wm.clone(),
        registry.clone(),
        &mut last_reload,
        &tunables,
        &flag,
        &trigger,
    )
    .await
    .unwrap();

    // Advance the paused clock to exactly the cooldown: elapsed == cooldown
    // must fall through to the flag gate, not the cooldown skip.
    tokio::time::advance(Duration::from_secs(10)).await;

    process_watch_events(
        vec![(version_dir.join("model.py"), WatchEventKind::Modify)],
        tmp.clone(),
        wm,
        registry.clone(),
        &mut last_reload,
        &tunables,
        &flag,
        &trigger,
    )
    .await
    .unwrap();

    let out = messages.0.lock().unwrap().clone();
    let skips: Vec<&String> = out
        .iter()
        .filter(|m| m.contains("Hot reload: skipping"))
        .collect();
    assert_eq!(
        skips.len(),
        2,
        "both events must reach a gate; got: {out:?}"
    );
    assert!(
        skips[0].contains("(cooldown)"),
        "the event within the cooldown must be its only cooldown skip; got: {out:?}"
    );
    assert!(
        skips[1].contains("(hot_reload=false)"),
        "elapsed == cooldown must reach the hot_reload gate; got: {out:?}"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== Direct unload and watcher-flag recomputation =====

#[tokio::test]
async fn manual_mode_removed_version_unloads_directly() {
    // Regression: manual (non-auto) mode keeps the legacy direct-unload
    // behavior — the "dir gone → unload" invariant does not wait for a
    // reconciler that only runs at startup.
    let tmp = test_repo_dir("manual");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let registry = Arc::new(ModelRegistry::new());
    registry
        .register(
            "m",
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            tmp.join("m").join("1"),
        )
        .unwrap();
    // A second, still-present version with hot_reload enabled: the flag
    // recompute after the unload must find it and keep the flag set.
    let hot_cfg = ModelConfig {
        hot_reload: true,
        ..Default::default()
    };
    let other_dir = tmp.join("m2").join("1");
    tokio::fs::create_dir_all(&other_dir).await.unwrap();
    registry
        .register("m2", "1", hot_cfg, ModelType::LitAPI, other_dir)
        .unwrap();
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let trigger: Option<mpsc::Sender<()>> = None;
    let mut last_reload = std::collections::HashMap::new();
    let flag = AtomicBool::new(true);
    testkit::test_tracing::ensure_always_on_subscriber();
    let (subscriber, messages) = capture_subscriber();
    let _guard = tracing::subscriber::set_default(subscriber);

    process_watch_events(
        vec![(
            tmp.join("m").join("1").join("model.py"),
            WatchEventKind::Remove,
        )],
        tmp.clone(),
        wm.clone(),
        registry.clone(),
        &mut last_reload,
        &crate::config::ServerTunables::default(),
        &flag,
        &trigger,
    )
    .await
    .unwrap();

    assert!(
        registry.get("m", Some("1")).is_none(),
        "manual mode: removed version dir must be unloaded directly"
    );
    assert!(
        flag.load(Ordering::Relaxed),
        "a remaining hot_reload-enabled version must keep the watcher flag set"
    );

    // Second removal: the last version is gone, so the flag must be cleared.
    tokio::fs::remove_dir_all(&tmp.join("m2")).await.unwrap();
    process_watch_events(
        vec![(
            tmp.join("m2").join("1").join("model.py"),
            WatchEventKind::Remove,
        )],
        tmp.clone(),
        wm,
        registry.clone(),
        &mut last_reload,
        &crate::config::ServerTunables::default(),
        &flag,
        &trigger,
    )
    .await
    .unwrap();

    assert!(
        !flag.load(Ordering::Relaxed),
        "with no hot_reload-enabled version left, the watcher flag must be cleared"
    );
    let out = messages.0.lock().unwrap().clone();
    assert_eq!(
        out.iter()
            .filter(|m| m.contains("no more enabled models"))
            .count(),
        1,
        "only removal of the last hot_reload-enabled version may log watcher shutdown; got: {out:?}"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
