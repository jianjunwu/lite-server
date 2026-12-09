use super::*;
use crate::application::admin::ConfigPatchMode;
use crate::callback::CallbackRunner;
use crate::inference_queue::InferenceQueue;
use std::path::Path;

#[tokio::test]
async fn test_file_watcher_aborts_cleanly() {
    let tmp_dir = std::env::temp_dir().join(format!("lite-server-fw-test-{}", std::process::id()));
    tokio::fs::create_dir_all(&tmp_dir).await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        tmp_dir.clone(),
        inference_queue,
        "warn".to_string(),
        callback_runner,
    ));

    let (tx, _rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
    let has_hot_reload = Arc::new(AtomicBool::new(true));
    let handle = tokio::spawn(start_file_watcher(
        tmp_dir.clone(),
        worker_manager,
        tx,
        has_hot_reload,
        false,
        Duration::from_millis(2500),
        registry,
    ));

    // Give watcher time to start
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    handle.abort();

    // Wait for abort to take effect
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    assert!(handle.is_finished());

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

#[tokio::test]
async fn test_file_watcher_detects_changes() {
    let tmp_dir_raw =
        std::env::temp_dir().join(format!("lite-server-fw-detect-{}", std::process::id()));
    tokio::fs::create_dir_all(&tmp_dir_raw).await.unwrap();
    let tmp_dir = tmp_dir_raw.canonicalize().unwrap();
    let sub_dir = tmp_dir.join("model").join("1");
    tokio::fs::create_dir_all(&sub_dir).await.unwrap();
    let model_py = sub_dir.join("model.py");
    tokio::fs::write(&model_py, "original").await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        tmp_dir.clone(),
        inference_queue,
        "warn".to_string(),
        callback_runner,
    ));

    let (tx, mut rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
    let has_hot_reload = Arc::new(AtomicBool::new(true));
    let handle = tokio::spawn(start_file_watcher(
        tmp_dir.clone(),
        worker_manager,
        tx,
        has_hot_reload,
        false,
        Duration::from_millis(2500),
        registry,
    ));

    // Give watcher time to start
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // Modify the file
    tokio::fs::write(&model_py, "modified").await.unwrap();

    // Wait for event with timeout
    let paths = tokio::time::timeout(tokio::time::Duration::from_secs(10), rx.recv())
        .await
        .expect("Timeout waiting for watcher event")
        .expect("Channel closed");

    // Check if strip_prefix works
    for (p, _kind) in &paths {
        let _stripped = p.strip_prefix(&tmp_dir);
    }

    handle.abort();
    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// The sliding
/// debounce (every event resets the deadline) had no max-wait — under
/// continuous churn (events arriving faster than the debounce, e.g. a
/// training job checkpointing into the repo) the flush never fired:
/// pending_paths grew unbounded and hot-reload/reconcile stalled for the
/// entire churn. The window keeps sliding, but a flush must be bounded
/// by the max-wait (3 debounce intervals) even while events keep
/// arriving.
#[tokio::test]
async fn watcher_must_flush_within_a_bounded_window_under_continuous_churn() {
    let tmp_dir_raw =
        std::env::temp_dir().join(format!("lite-server-fw-churn-{}", std::process::id()));
    tokio::fs::create_dir_all(&tmp_dir_raw).await.unwrap();
    let tmp_dir = tmp_dir_raw.canonicalize().unwrap();
    let sub_dir = tmp_dir.join("model").join("1");
    tokio::fs::create_dir_all(&sub_dir).await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        tmp_dir.clone(),
        inference_queue,
        "warn".to_string(),
        callback_runner,
    ));

    let (tx, mut rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
    let has_hot_reload = Arc::new(AtomicBool::new(true));
    let debounce = Duration::from_millis(1000);
    let handle = tokio::spawn(start_file_watcher(
        tmp_dir.clone(),
        worker_manager,
        tx,
        has_hot_reload,
        true,
        debounce,
        registry,
    ));

    // Give the watcher time to start.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Churn: a unique file every 100ms for 6s — events keep arriving
    // faster than the debounce window.
    let churn_dir = sub_dir.clone();
    let churn = tokio::spawn(async move {
        for i in 0..60 {
            let _ = tokio::fs::write(churn_dir.join(format!("ckpt-{i}.bin")), b"x").await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });

    // The max-wait (3× debounce) must flush a batch even mid-churn:
    // first event + ≤3s. Old code only flushed after the LAST event +
    // debounce (~7s in), so nothing arrived within 4.5s.
    let first = tokio::time::timeout(Duration::from_millis(4500), rx.recv()).await;
    churn.abort();
    handle.abort();
    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
    assert!(
        first.is_ok(),
        "no batch was flushed within 4.5s of continuous churn — the sliding \
             debounce starved (deadline reset by every event, no max-wait)"
    );
}

// ===== Watcher lifecycle events → reconcile trigger (control_mode = "auto") =====

use crate::config::ModelConfig;
use crate::registry::types::ModelType;

fn build_test_worker_manager(repo: PathBuf, registry: Arc<ModelRegistry>) -> Arc<WorkerManager> {
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(CallbackRunner::new());
    Arc::new(WorkerManager::new(
        registry,
        repo,
        inference_queue,
        "warn".to_string(),
        callback_runner,
    ))
}

fn test_repo_dir(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("lite-server-p12-{}-{}", tag, std::process::id()))
}

#[tokio::test]
async fn auto_mode_new_version_triggers_reconcile_instead_of_loading() {
    let tmp = test_repo_dir("new");
    let version_dir = tmp.join("m").join("1");
    tokio::fs::create_dir_all(&version_dir).await.unwrap();
    tokio::fs::write(version_dir.join("config.yaml"), "hot_reload: true\n")
        .await
        .unwrap();
    tokio::fs::write(version_dir.join("model.py"), "class M: pass")
        .await
        .unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let (tx, mut rx) = mpsc::channel::<()>(8);
    let trigger = Some(tx);
    let mut last_reload = std::collections::HashMap::new();
    let flag = AtomicBool::new(true);

    process_watch_events(
        vec![(version_dir.join("config.yaml"), WatchEventKind::Create)],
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
        registry.get("m", Some("1")).is_none(),
        "auto mode: watcher must not load versions directly — reconcile decides"
    );
    assert!(
        rx.try_recv().is_ok(),
        "auto mode: lifecycle event must trigger reconcile"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn auto_mode_removed_version_triggers_reconcile_instead_of_unloading() {
    let tmp = test_repo_dir("removed");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    // Version dir does NOT exist (already deleted); registry still lists it.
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
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let (tx, mut rx) = mpsc::channel::<()>(8);
    let trigger = Some(tx);
    let mut last_reload = std::collections::HashMap::new();
    let flag = AtomicBool::new(true);

    process_watch_events(
        vec![(
            tmp.join("m").join("1").join("model.py"),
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
        registry.get("m", Some("1")).is_some(),
        "auto mode: watcher must not unload versions directly — reconcile decides"
    );
    assert!(
        rx.try_recv().is_ok(),
        "auto mode: removal must trigger reconcile"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[test]
fn auto_mode_live_version_file_change_is_file_level_not_lifecycle() {
    let tmp = test_repo_dir("live");
    let version_dir = tmp.join("m").join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    let model_py = version_dir.join("model.py");
    std::fs::write(&model_py, "class M: pass").unwrap();

    // hot_reload=false: the file-level reload path stops at the flag gate
    // (debug skip log, no cooldown entry); the assertion targets the trigger
    // channel. The registry is built inside the capturing closure so the
    // registration logs (if any) are included in the capture.
    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let model_py = model_py.clone();
        async move {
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
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let (tx, mut rx) = mpsc::channel::<()>(8);
            let trigger = Some(tx);
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);

            process_watch_events(
                vec![(model_py, WatchEventKind::Modify)],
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
                rx.try_recv().is_err(),
                "file change on a live version must go down the hot-reload path, not trigger reconcile"
            );
            assert!(
                last_reload.is_empty(),
                "hot_reload=false: no cooldown entry may be recorded"
            );
        }
    });

    assert!(
        messages.iter().any(|m| m.contains("(hot_reload=false)")),
        "hot_reload=false: the file change must stop at the flag gate; got: {:?}",
        messages
    );
    assert!(
        !messages
            .iter()
            .any(|m| m.contains("reloading") || m.contains("on_file_changed")),
        "hot_reload=false: no reload or hook refresh may run; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

/// `last_reload` cooldown entries must be
/// dropped once the (model, version) is no longer loaded. Unload happens
/// via entries the watcher does not own (Admin API, reconcile task,
/// dir-gone), so the watcher — the map's owner — prunes stale keys on
/// every event batch; otherwise the map grows monotonically with version
/// churn.
#[tokio::test]
async fn last_reload_prunes_entries_for_unloaded_versions() {
    let tmp = test_repo_dir("prune");
    tokio::fs::create_dir_all(&tmp).await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    registry
        .register(
            "live",
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            tmp.join("live").join("1"),
        )
        .unwrap();
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let trigger = None;
    let flag = AtomicBool::new(true);

    let mut last_reload: std::collections::HashMap<(String, String), Instant> =
        std::collections::HashMap::new();
    last_reload.insert(("gone".to_string(), "1".to_string()), Instant::now());
    last_reload.insert(("live".to_string(), "1".to_string()), Instant::now());

    process_watch_events(
        Vec::new(),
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
        !last_reload.contains_key(&("gone".to_string(), "1".to_string())),
        "the cooldown entry of an unloaded version must be pruned"
    );
    assert!(
        last_reload.contains_key(&("live".to_string(), "1".to_string())),
        "the cooldown entry of a still-loaded version must be kept"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// A config.yaml change must BYPASS the
/// FILE_CHANGED hook and reload directly — max_batch_size & co. are
/// constructor parameters that an in-process refresh cannot change; if the
/// model overrides on_file_changed (returns handled=true) and config.yaml
/// took the hook path, the change would be silently swallowed.
/// The model code deliberately overrides on_file_changed to return handled,
/// proving the bypass: old behavior = hook wins, config unchanged; new
/// behavior = direct reload, the on-disk value lands.
#[tokio::test]
async fn config_yaml_change_bypasses_hook_and_reloads_from_disk() {
    let tmp = test_repo_dir("cfg-reload");
    let version_dir = tmp.join("m").join("1");
    tokio::fs::create_dir_all(&version_dir).await.unwrap();
    // hot_reload_patterns defaults to ["*.py"], which would gate out a
    // config.yaml event; clear it explicitly (the pattern gate is explicit
    // user semantics, out of scope for this bypass).
    tokio::fs::write(
            version_dir.join("config.yaml"),
            "hot_reload: true\nhot_reload_patterns: []\nmax_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
        )
        .await
        .unwrap();
    tokio::fs::write(
        version_dir.join("model.py"),
        r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output

    def on_file_changed(self, changed_files):
        return {"handled": True}
"#,
    )
    .await
    .unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let wm = build_test_worker_manager(tmp.clone(), registry.clone());
    let config = crate::config::load_model_config(&version_dir.join("config.yaml")).unwrap();
    wm.load_model("m", "1", &config).await.unwrap();
    assert_eq!(
        registry.get("m", Some("1")).unwrap().config.max_batch_size,
        1,
        "sanity: loaded from disk config"
    );

    // Edit config.yaml on disk. The model's on_file_changed claims
    // handled — without the bypass this would swallow the change.
    tokio::fs::write(
            version_dir.join("config.yaml"),
            "hot_reload: true\nhot_reload_patterns: []\nmax_batch_size: 4\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
        )
        .await
        .unwrap();

    let mut last_reload = std::collections::HashMap::new();
    let flag = AtomicBool::new(true);
    process_watch_events(
        vec![(version_dir.join("config.yaml"), WatchEventKind::Modify)],
        tmp.clone(),
        wm.clone(),
        registry.clone(),
        &mut last_reload,
        &crate::config::ServerTunables::default(),
        &flag,
        &None,
    )
    .await
    .unwrap();

    assert_eq!(
        registry.get("m", Some("1")).unwrap().config.max_batch_size,
        4,
        "config.yaml change must bypass the FILE_CHANGED hook and reload from disk"
    );

    let _ = wm.unload_model("m", Some("1")).await;
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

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

// ===== Reconcile loop (tick resync + event trigger) =====

#[tokio::test]
async fn file_watcher_forwards_events_when_always_forward_without_hot_reload() {
    // control_mode=auto: lifecycle events must reach the reconciler even
    // when no loaded model has hot_reload enabled.
    let tmp_dir_raw =
        std::env::temp_dir().join(format!("lite-server-fw-auto-{}", std::process::id()));
    tokio::fs::create_dir_all(&tmp_dir_raw).await.unwrap();
    let tmp_dir = tmp_dir_raw.canonicalize().unwrap();
    let sub_dir = tmp_dir.join("model").join("1");
    tokio::fs::create_dir_all(&sub_dir).await.unwrap();
    let model_py = sub_dir.join("model.py");
    tokio::fs::write(&model_py, "original").await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let worker_manager = build_test_worker_manager(tmp_dir.clone(), registry.clone());

    let (tx, mut rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
    let has_hot_reload = Arc::new(AtomicBool::new(false));
    let handle = tokio::spawn(start_file_watcher(
        tmp_dir.clone(),
        worker_manager,
        tx,
        has_hot_reload,
        true,
        Duration::from_millis(2500),
        registry,
    ));

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    tokio::fs::write(&model_py, "modified").await.unwrap();

    let result = tokio::time::timeout(tokio::time::Duration::from_secs(10), rx.recv()).await;
    assert!(
        result.is_ok(),
        "auto mode: watcher must forward events even with no hot_reload models"
    );

    handle.abort();
    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// Regression: manual mode (always_forward=false) with a loaded model
/// whose hot_reload=false drops ALL file events at the watcher gate.
/// This breaks the "dir gone → unload" invariant — if the user deletes a
/// version directory, the watcher never forwards the event, so the model
/// stays registered serving deleted files. The gate must forward whenever
/// the registry is non-empty (something may need unloading); hot_reload
/// gating stays per-model downstream.
#[tokio::test]
async fn manual_mode_watcher_forwards_events_when_models_loaded() {
    let tmp_dir_raw = std::env::temp_dir().join(format!(
        "lite-server-fw-manual-loaded-{}",
        std::process::id()
    ));
    tokio::fs::create_dir_all(&tmp_dir_raw).await.unwrap();
    let tmp_dir = tmp_dir_raw.canonicalize().unwrap();
    let sub_dir = tmp_dir.join("model").join("1");
    tokio::fs::create_dir_all(&sub_dir).await.unwrap();
    let model_py = sub_dir.join("model.py");
    tokio::fs::write(&model_py, "original").await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    // Loaded model WITHOUT hot_reload — the gate must still forward so a
    // later dir removal can unload it.
    registry
        .register(
            "model",
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            sub_dir.clone(),
        )
        .unwrap();
    let worker_manager = build_test_worker_manager(tmp_dir.clone(), registry.clone());

    let (tx, mut rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
    let has_hot_reload = Arc::new(AtomicBool::new(false));
    let handle = tokio::spawn(start_file_watcher(
        tmp_dir.clone(),
        worker_manager,
        tx,
        has_hot_reload,
        false, // always_forward = false (manual mode)
        Duration::from_millis(300),
        registry.clone(),
    ));

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    tokio::fs::write(&model_py, "modified").await.unwrap();

    let result = tokio::time::timeout(tokio::time::Duration::from_secs(5), rx.recv()).await;
    assert!(
        result.is_ok(),
        "manual mode with loaded models: watcher must forward events; \
             the 'dir gone → unload' invariant depends on this"
    );

    handle.abort();
    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// Counterpart: manual mode with an EMPTY registry keeps skipping
/// events — nothing is loaded, so no model can need reload or unload.
#[tokio::test]
async fn manual_mode_watcher_skips_events_when_registry_empty() {
    let tmp_dir_raw = std::env::temp_dir().join(format!(
        "lite-server-fw-manual-empty-{}",
        std::process::id()
    ));
    tokio::fs::create_dir_all(&tmp_dir_raw).await.unwrap();
    let tmp_dir = tmp_dir_raw.canonicalize().unwrap();
    let sub_dir = tmp_dir.join("model").join("1");
    tokio::fs::create_dir_all(&sub_dir).await.unwrap();
    let model_py = sub_dir.join("model.py");
    tokio::fs::write(&model_py, "original").await.unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let worker_manager = build_test_worker_manager(tmp_dir.clone(), registry.clone());

    let (tx, mut rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
    let has_hot_reload = Arc::new(AtomicBool::new(false));
    let handle = tokio::spawn(start_file_watcher(
        tmp_dir.clone(),
        worker_manager,
        tx,
        has_hot_reload,
        false, // always_forward = false (manual mode)
        Duration::from_millis(300),
        registry.clone(),
    ));

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    tokio::fs::write(&model_py, "modified").await.unwrap();

    let result = tokio::time::timeout(tokio::time::Duration::from_secs(2), rx.recv()).await;
    assert!(
        result.is_err(),
        "manual mode with empty registry: watcher must skip events"
    );

    handle.abort();
    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

// ===== Manual mode: new version dirs are NOT auto-loaded =====

struct MessageVisitor<'a>(&'a mut String);
impl tracing::field::Visit for MessageVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            *self.0 = format!("{:?}", value);
        }
    }
}

#[derive(Clone, Default)]
struct Messages(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

struct CaptureLayer(Messages);
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut msg = String::new();
        event.record(&mut MessageVisitor(&mut msg));
        self.0 .0.lock().unwrap().push(msg);
    }
}

fn capture_subscriber() -> (impl tracing::Subscriber, Messages) {
    use tracing_subscriber::prelude::*;
    let messages = Messages::default();
    let subscriber = tracing_subscriber::registry().with(CaptureLayer(messages.clone()));
    (subscriber, messages)
}

/// Capture the messages of all tracing events emitted while `f` runs on
/// a fresh current-thread runtime (the subscriber is installed as the
/// thread-local default, so no global-subscriber conflicts).
fn run_capturing_logs<F, Fut>(f: F) -> Vec<String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let (subscriber, messages) = capture_subscriber();
    tracing::subscriber::with_default(subscriber, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(f());
    });
    let out = messages.0.lock().unwrap().clone();
    out
}

#[test]
fn manual_mode_new_version_warns_and_does_not_load() {
    let tmp = test_repo_dir("no-autoload");
    let version_dir = tmp.join("m").join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    // hot_reload=true would have opted into the removed auto-load path.
    std::fs::write(
        version_dir.join("config.yaml"),
        "hot_reload: true\nstartup_timeout: 5\n",
    )
    .unwrap();
    std::fs::write(version_dir.join("model.py"), "raise SystemExit(1)\n").unwrap();

    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let version_dir = version_dir.clone();
        async move {
            let registry = Arc::new(ModelRegistry::new());
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let trigger: Option<mpsc::Sender<()>> = None;
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);
            // A directory Create event announces a genuinely new version.
            let _ = process_watch_events(
                vec![(version_dir, WatchEventKind::Create)],
                tmp.clone(),
                wm,
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await;
            assert!(
                registry.get("m", Some("1")).is_none(),
                "manual mode: new version dir must NOT be auto-loaded — \
                     the user is the lifecycle owner"
            );
        }
    });

    assert!(
        messages
            .iter()
            .any(|m| m.contains("manual") && m.contains("Admin API")),
        "manual mode: a new version dir must log guidance to load explicitly; got: {:?}",
        messages
    );
    assert!(
        !messages
            .iter()
            .any(|m| m.contains("auto-loading") || m.contains("Hot load failed")),
        "manual mode: no load attempt may happen; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn manual_mode_file_edit_in_unloaded_version_does_not_warn() {
    // Regression: editing files inside a version directory that exists
    // but is not loaded must NOT nag with "New version ... not loading"
    // on every save — only a directory Create event announces a new
    // version. The "dir gone → unload" invariant is unaffected (covered
    // by manual_mode_removed_version_unloads_directly).
    let tmp = test_repo_dir("no-nag");
    let version_dir = tmp.join("m").join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(version_dir.join("model.py"), "x = 1\n").unwrap();

    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let version_dir = version_dir.clone();
        async move {
            let registry = Arc::new(ModelRegistry::new());
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let trigger: Option<mpsc::Sender<()>> = None;
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);
            let _ = process_watch_events(
                vec![(version_dir.join("model.py"), WatchEventKind::Modify)],
                tmp.clone(),
                wm,
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await;
            assert!(
                registry.get("m", Some("1")).is_none(),
                "manual mode: a file edit must not load the version"
            );
        }
    });

    assert!(
        !messages
            .iter()
            .any(|m| m.contains("manual") && m.contains("Admin API")),
        "file edit in an existing unloaded version must not warn; got: {:?}",
        messages
    );
    assert!(
        messages.iter().any(|m| m.contains("unloaded version")),
        "file edit in an existing unloaded version should still be traceable \
             at debug level; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

// ===== Two confirmed defects (regression locks) =====

#[test]
fn audit_manual_mode_version_dir_moved_into_repo_warns_new_version() {
    // Data/range assumption: a new version directory deployed by rename/move
    // (the standard atomic-deploy pattern, e.g. `mv staging repo/m/2`
    // on the same filesystem) is delivered by notify as
    // EventKind::Modify(ModifyKind::Name(RenameMode::To)) — IN_MOVED_TO
    // on Linux, ItemRenamed under FSEvents — NOT EventKind::Create.
    // Collapsing every Modify subkind into plain WatchEventKind::Modify
    // loses the "a directory appeared" signal: manual mode then never
    // warns that the new version is not loaded. Pre-604c558, ANY event
    // on an unknown existing version dir produced the WARN, so this is
    // a regression of the new-version notification for move-deploys.
    let tmp = test_repo_dir("audit-rename-in");
    let version_dir = tmp.join("m").join("2");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(version_dir.join("model.py"), "x = 1\n").unwrap();

    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let version_dir = version_dir.clone();
        async move {
            let registry = Arc::new(ModelRegistry::new());
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let trigger: Option<mpsc::Sender<()>> = None;
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);
            // What notify actually delivers for a dir moved INTO the repo.
            let kind = WatchEventKind::from(notify::EventKind::Modify(
                notify::event::ModifyKind::Name(notify::event::RenameMode::To),
            ));
            let _ = process_watch_events(
                vec![(version_dir, kind)],
                tmp.clone(),
                wm,
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await;
            assert!(
                registry.get("m", Some("2")).is_none(),
                "manual mode: a moved-in version must not be auto-loaded"
            );
        }
    });

    assert!(
        messages
            .iter()
            .any(|m| m.contains("manual") && m.contains("Admin API")),
        "a version dir appearing via rename/move must warn like a dir Create; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn audit_manual_mode_subdir_create_inside_unloaded_version_does_not_warn() {
    // Range assumption: creating a SUBDIRECTORY inside an existing, unloaded
    // version dir (e.g. `mkdir repo/m/1/checkpoints`) delivers a Create
    // event whose path is the subdirectory — the version dir itself is
    // NOT new, so the "New version ... not loading" WARN must not fire.
    // Keying the new-version signal off any descendant Create mislabels
    // ordinary churn as a new version and brings back the WARN noise
    // this commit set out to remove (checkpoint/output dirs are created
    // routinely during development).
    let tmp = test_repo_dir("audit-subdir-create");
    let version_dir = tmp.join("m").join("1");
    let sub_dir = version_dir.join("checkpoints");
    std::fs::create_dir_all(&sub_dir).unwrap();

    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let sub_dir = sub_dir.clone();
        async move {
            let registry = Arc::new(ModelRegistry::new());
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let trigger: Option<mpsc::Sender<()>> = None;
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);
            let _ = process_watch_events(
                vec![(sub_dir, WatchEventKind::Create)],
                tmp.clone(),
                wm,
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await;
            assert!(
                registry.get("m", Some("1")).is_none(),
                "manual mode: mkdir inside an unloaded version must not load it"
            );
        }
    });

    assert!(
        !messages
            .iter()
            .any(|m| m.contains("manual") && m.contains("Admin API")),
        "mkdir inside an existing unloaded version must not warn 'New version'; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn audit_manual_mode_dir_mtime_churn_on_unloaded_version_does_not_warn() {
    // Guard for the From<notify::EventKind> mapping boundary: only
    // ModifyKind::Name (rename = appeared) may promote to Create.
    // Ordinary dir mtime churn — Modify(Any/Data/Metadata), delivered
    // whenever files are written inside an existing unloaded version
    // dir — must stay Modify and remain debug-level, or the WARN noise
    // this change removed comes back on every save.
    let tmp = test_repo_dir("audit-mtime-churn");
    let version_dir = tmp.join("m").join("1");
    std::fs::create_dir_all(&version_dir).unwrap();

    let messages = run_capturing_logs(|| {
        let tmp = tmp.clone();
        let version_dir = version_dir.clone();
        async move {
            let registry = Arc::new(ModelRegistry::new());
            let wm = build_test_worker_manager(tmp.clone(), registry.clone());
            let trigger: Option<mpsc::Sender<()>> = None;
            let mut last_reload = std::collections::HashMap::new();
            let flag = AtomicBool::new(true);
            // What notify delivers for dir mtime/attr churn.
            let kind =
                WatchEventKind::from(notify::EventKind::Modify(notify::event::ModifyKind::Any));
            let _ = process_watch_events(
                vec![(version_dir, kind)],
                tmp.clone(),
                wm,
                registry.clone(),
                &mut last_reload,
                &crate::config::ServerTunables::default(),
                &flag,
                &trigger,
            )
            .await;
        }
    });

    assert!(
        !messages
            .iter()
            .any(|m| m.contains("manual") && m.contains("Admin API")),
        "dir mtime churn on an existing unloaded version must stay debug; got: {:?}",
        messages
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

// ===== Config PATCH writes must not echo back as watcher reloads =====
//
// A config.yaml PATCH carries its own reload semantics (write_only = no
// reload; apply_reload = the PATCH itself reloaded). Its atomic rename
// still produces a file event; the watcher must recognize the echo as
// control-plane-originated (the on-disk content hash matches a recorded
// PATCH write) and leave the PATCH's mode decision alone.

fn hot_reload_config(max_batch_size: i64) -> String {
    // hot_reload_patterns cleared: the default ["*.py"] gate would keep
    // config.yaml events from ever reaching the reload path.
    format!(
            "hot_reload: true\nhot_reload_patterns: []\nmax_batch_size: {max_batch_size}\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n"
        )
}

const H3_MODEL_PY: &str = r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output

    def on_file_changed(self, changed_files):
        return {"handled": True}
"#;

fn h3_app_state(
    repo: PathBuf,
    wm: Arc<WorkerManager>,
    registry: Arc<ModelRegistry>,
) -> Arc<crate::http::state::AppState> {
    Arc::new(crate::http::state::AppState::new(
        registry,
        wm,
        Arc::new(InferenceQueue::new()),
        crate::config::Config::default(),
        repo,
        Arc::new(CallbackRunner::new()),
        Arc::new(AtomicBool::new(true)),
        Arc::new(crate::rate_limit::RateLimiter::default()),
    ))
}

fn h3_patch_req(
    max_batch_size: i64,
    mode: ConfigPatchMode,
) -> crate::application::admin::ConfigPatchRequest {
    crate::application::admin::ConfigPatchRequest {
        patch: serde_json::json!({"max_batch_size": max_batch_size}),
        if_match: None,
        force: false,
        mode,
    }
}

async fn h3_patch(
    state: &Arc<crate::app::AppState>,
    max_batch_size: i64,
    mode: ConfigPatchMode,
) -> serde_json::Value {
    state
        .admin()
        .model_version_config_patch("m", "1", &h3_patch_req(max_batch_size, mode))
        .await
        .unwrap()
}

async fn h3_load_version(
    tmp: &std::path::Path,
    max_batch_size: i64,
) -> (
    Arc<ModelRegistry>,
    Arc<WorkerManager>,
    Arc<crate::http::state::AppState>,
) {
    let version_dir = tmp.join("m").join("1");
    tokio::fs::create_dir_all(&version_dir).await.unwrap();
    tokio::fs::write(
        version_dir.join("config.yaml"),
        hot_reload_config(max_batch_size),
    )
    .await
    .unwrap();
    tokio::fs::write(version_dir.join("model.py"), H3_MODEL_PY)
        .await
        .unwrap();

    let registry = Arc::new(ModelRegistry::new());
    let wm = build_test_worker_manager(tmp.to_path_buf(), registry.clone());
    let state = h3_app_state(tmp.to_path_buf(), wm.clone(), registry.clone());
    let config = crate::config::load_model_config(&version_dir.join("config.yaml")).unwrap();
    wm.load_model("m", "1", &config).await.unwrap();
    (registry, wm, state)
}

async fn h3_fire_config_event(
    tmp: &Path,
    wm: Arc<WorkerManager>,
    registry: Arc<ModelRegistry>,
    last_reload: &mut std::collections::HashMap<(String, String), Instant>,
) {
    let flag = AtomicBool::new(true);
    // Resolve the root the way `start_file_watcher` does in production
    // (`server/mod.rs`, `config::resolve_repo_path`): `process_watch_events`
    // strips this prefix off every event path, so a raw root paired with a
    // canonical event path would silently drop the event — and this test
    // would pass for the wrong reason. Both spellings must come from the
    // same resolved root, exactly as the live watcher and the PATCH's
    // ledger entry do.
    let root = crate::config::resolve_repo_path(tmp);
    process_watch_events(
        vec![(
            root.join("m").join("1").join("config.yaml"),
            WatchEventKind::Modify,
        )],
        root,
        wm,
        registry,
        last_reload,
        &crate::config::ServerTunables::default(),
        &flag,
        &None,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn write_only_patch_write_is_not_reloaded_by_watcher() {
    let tmp = test_repo_dir("h3-write-only");
    let (registry, wm, state) = h3_load_version(&tmp, 1).await;

    h3_patch(&state, 4, ConfigPatchMode::WriteOnly).await;

    let mut last_reload = std::collections::HashMap::new();
    h3_fire_config_event(&tmp, wm.clone(), registry.clone(), &mut last_reload).await;

    assert_eq!(
        registry.get("m", Some("1")).unwrap().config.max_batch_size,
        1,
        "write_only contract broken: the watcher reloaded the PATCH's own write"
    );
    assert!(
        last_reload.is_empty(),
        "write_only: the watcher must not fire a reload for a control-plane write"
    );

    let _ = wm.unload_model("m", Some("1")).await;
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn apply_reload_patch_write_does_not_retrigger_watcher_reload() {
    let tmp = test_repo_dir("h3-apply-reload");
    let (registry, wm, state) = h3_load_version(&tmp, 1).await;

    let out = h3_patch(&state, 4, ConfigPatchMode::ApplyReload).await;
    assert_eq!(out["reloaded"], serde_json::json!(true));
    assert_eq!(
        registry.get("m", Some("1")).unwrap().config.max_batch_size,
        4,
        "sanity: apply_reload reloaded"
    );

    // The PATCH's rename now echoes through the watcher. The PATCH
    // already ran the reload; the watcher must not restart the workers
    // a second time (observable: no cooldown entry is recorded).
    let mut last_reload = std::collections::HashMap::new();
    h3_fire_config_event(&tmp, wm.clone(), registry.clone(), &mut last_reload).await;

    assert!(
        last_reload.is_empty(),
        "apply_reload: the watcher must not fire a second reload for the PATCH's own write"
    );

    let _ = wm.unload_model("m", Some("1")).await;
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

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

#[tokio::test]
async fn human_edit_after_write_only_patch_still_hot_reloads() {
    let tmp = test_repo_dir("h3-human-edit");
    let (registry, wm, state) = h3_load_version(&tmp, 1).await;

    h3_patch(&state, 4, ConfigPatchMode::WriteOnly).await;

    // A human edit after the PATCH changes the content again — the
    // watcher must reload as usual (suppression keys on the content
    // hash, not on a time window).
    tokio::fs::write(
        tmp.join("m").join("1").join("config.yaml"),
        hot_reload_config(7),
    )
    .await
    .unwrap();

    let mut last_reload = std::collections::HashMap::new();
    h3_fire_config_event(&tmp, wm.clone(), registry.clone(), &mut last_reload).await;

    assert_eq!(
        registry.get("m", Some("1")).unwrap().config.max_batch_size,
        7,
        "a human edit after a PATCH must still hot-reload"
    );

    let _ = wm.unload_model("m", Some("1")).await;
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
