use super::scanner::matches_patterns;
use crate::error::AppError;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration, Instant};
use tracing::{debug, error, info, warn};

/// File-event kind preserved through the watcher's debounce.
///
/// Only ``Create`` carries lifecycle signal — a directory appearing in the
/// repo announces a new version; ``Modify``/``Remove``/``Other`` inside an
/// existing directory are ordinary file churn. Renames count as
/// ``Create``: moving a directory into the repo (the atomic-deploy
/// pattern) is reported by notify as ``Modify(Name(..))`` — IN_MOVED_TO
/// on Linux, ItemRenamed under FSEvents — not as ``Create``.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(super) enum WatchEventKind {
    Create,
    Modify,
    Remove,
    Other,
}

impl From<notify::EventKind> for WatchEventKind {
    fn from(kind: notify::EventKind) -> Self {
        match kind {
            notify::EventKind::Create(_) => WatchEventKind::Create,
            notify::EventKind::Modify(notify::event::ModifyKind::Name(_)) => WatchEventKind::Create,
            notify::EventKind::Modify(_) => WatchEventKind::Modify,
            notify::EventKind::Remove(_) => WatchEventKind::Remove,
            _ => WatchEventKind::Other,
        }
    }
}

/// Remove bytecode for changed Python sources before their workers respawn.
/// CPython validates caches by whole-second source mtime and size, so a rapid
/// same-length edit can otherwise execute the old code after a real reload.
///
/// The directory scan and unlinks are blocking syscalls; they run on the
/// blocking pool so a single-thread runtime is never stalled by them.
async fn invalidate_python_bytecode(changed: &[String]) {
    let changed = changed.to_vec();
    if let Err(error) =
        tokio::task::spawn_blocking(move || invalidate_python_bytecode_blocking(&changed)).await
    {
        warn!("Hot reload: bytecode invalidation task failed: {}", error);
    }
}

fn invalidate_python_bytecode_blocking(changed: &[String]) {
    for source in changed.iter().map(Path::new) {
        if source.extension().and_then(|ext| ext.to_str()) != Some("py") {
            continue;
        }
        let (Some(parent), Some(stem)) = (
            source.parent(),
            source.file_stem().and_then(|name| name.to_str()),
        ) else {
            continue;
        };
        let cache_dir = parent.join("__pycache__");
        // Do not follow a cache-directory symlink outside the model tree.
        if !std::fs::symlink_metadata(&cache_dir)
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            continue;
        }
        let prefix = format!("{stem}.");
        let Ok(entries) = std::fs::read_dir(cache_dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if name.starts_with(&prefix) && (name.ends_with(".pyc") || name.ends_with(".pyo")) {
                if let Err(error) = std::fs::remove_file(entry.path()) {
                    warn!(
                        "Hot reload: failed to remove stale bytecode {}: {}",
                        entry.path().display(),
                        error
                    );
                }
            }
        }
    }
}

/// Process a debounced batch of file events.
///
/// Classification is registry-based, not directory-shape-based:
/// - events on a **live** version (loaded AND its dir still exists) are
///   file-level: the hot-reload path (gate + patterns + cooldown) restarts
///   the worker;
/// - everything else (unknown version, or the version dir is gone) is a
///   lifecycle event. In auto mode (`reconcile_trigger` = Some) these only
///   trigger a reconcile — the reconciler is the single authority on version
///   load/unload, applying load_policy and max_loaded_versions. In manual
///   mode the user is the lifecycle owner: only a **directory Create** event
///   announces a new version (warn log — never auto-loaded); file edits
///   inside an existing unloaded version dir are ordinary dev churn
///   (debug log). A version dir that disappeared is unloaded directly in
///   every mode — the files are gone, the worker cannot serve.
// allow: the watcher loop's single event-handling call; the parameters are the
// heterogeneous runtime parts (event batch/registry/tunables/triggers).
#[allow(clippy::too_many_arguments, clippy::expect_used)]
pub(super) async fn process_watch_events(
    events: Vec<(PathBuf, WatchEventKind)>,
    repo_path: PathBuf,
    worker_manager: Arc<WorkerManager>,
    registry: Arc<ModelRegistry>,
    last_reload: &mut std::collections::HashMap<(String, String), Instant>,
    server_tunables: &crate::config::ServerTunables,
    has_hot_reload: &AtomicBool,
    reconcile_trigger: &Option<mpsc::Sender<()>>,
) -> Result<(), AppError> {
    use std::collections::HashSet;

    // Map from (model, version) to the set of changed files for that model
    let mut models_to_reload: HashSet<(String, String)> = HashSet::new();
    let mut trigger_files: std::collections::HashMap<(String, String), Vec<PathBuf>> =
        std::collections::HashMap::new();
    let mut lifecycle_candidates: HashSet<(String, String)> = HashSet::new();
    // Keys whose event batch contains a directory Create — the signal that a
    // genuinely new version dir appeared (vs. churn inside an existing one).
    let mut new_version_candidates: HashSet<(String, String)> = HashSet::new();

    for (path, kind) in events {
        // Skip endpoint files and Python cache
        if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
            if name.ends_with("_endpoint.py")
                || name == "__pycache__"
                || name.ends_with(".pyc")
                || name.ends_with(".pyo")
            {
                continue;
            }
        }
        if path.components().any(|c| c.as_os_str() == "__pycache__") {
            continue;
        }

        // Try to extract model name and version from path
        let strip_result = path.strip_prefix(&repo_path);
        if let Ok(relative) = strip_result {
            let components: Vec<std::path::Component> = relative.components().collect();
            if components.len() >= 2 {
                // Expected: model_name/version/file
                if let (Some(model_name), Some(version)) = (
                    components.first().and_then(|c| match c {
                        std::path::Component::Normal(s) => s.to_str(),
                        _ => None,
                    }),
                    components.get(1).and_then(|c| match c {
                        std::path::Component::Normal(s) => s.to_str(),
                        _ => None,
                    }),
                ) {
                    if crate::validation::validate_identifier(model_name).is_err()
                        || crate::validation::validate_identifier(version).is_err()
                    {
                        continue;
                    }
                    let key = (model_name.to_string(), version.to_string());
                    let version_dir = repo_path.join(model_name).join(version);
                    let is_live = registry.get(model_name, Some(version)).is_some()
                        && tokio::fs::metadata(&version_dir).await.is_ok();
                    let path_is_dir = tokio::fs::metadata(&path)
                        .await
                        .map(|metadata| metadata.is_dir())
                        .unwrap_or(false);
                    if path_is_dir {
                        // Dir events on a live version (e.g. mtime changes
                        // when files are written inside) carry no signal.
                        if !is_live {
                            lifecycle_candidates.insert(key.clone());
                            // Only the creation of the version dir itself
                            // (components = [model, version]) announces a
                            // genuinely new version; Creates of nested
                            // subdirs and mtime/attr churn on an existing
                            // directory do not.
                            if kind == WatchEventKind::Create && components.len() == 2 {
                                new_version_candidates.insert(key);
                            }
                        }
                    } else if is_live {
                        models_to_reload.insert(key.clone());
                        trigger_files.entry(key).or_default().push(path.clone());
                    } else {
                        lifecycle_candidates.insert(key);
                    }
                }
            }
        }
    }

    // Prune cooldown entries whose version is no longer loaded. Unload
    // happens via entries the watcher does not own (Admin API, reconcile
    // task, dir-gone below), so the map's owner drops stale keys on every
    // event batch — otherwise it grows monotonically with version churn.
    last_reload.retain(|(m, v), _| registry.get(m, Some(v)).is_some());

    // A config.yaml event whose on-disk content matches a recent config
    // PATCH write is the echo of the PATCH's own atomic rename (or its
    // rollback). The reload decision belongs to the PATCH mode — write_only
    // promised NO reload and apply_reload already ran one — so the watcher
    // drops the config.yaml path from the trigger set. Matching is keyed on
    // the content hash: the debounce delay makes any time-window heuristic
    // unreliable, while a hash mismatch (a human edit after the PATCH)
    // correctly falls through to the normal reload below.
    let keys: Vec<(String, String)> = models_to_reload.iter().cloned().collect();
    for key in keys {
        let config_path = repo_path.join(&key.0).join(&key.1).join("config.yaml");
        let has_config_event = trigger_files
            .get(&key)
            .map(|files| files.contains(&config_path))
            .unwrap_or(false);
        if !has_config_event {
            continue;
        }
        let Ok(bytes) = tokio::fs::read(&config_path).await else {
            continue;
        };
        if !worker_manager.take_config_write(&config_path, &crate::config::content_etag(&bytes)) {
            continue;
        }
        debug!(
            "Hot reload: skipping {} version {} config.yaml echo of a control-plane write",
            key.0, key.1
        );
        let files = trigger_files.get_mut(&key).expect("checked above");
        files.retain(|f| *f != config_path);
        if files.is_empty() {
            trigger_files.remove(&key);
            models_to_reload.remove(&key);
        }
    }

    // Reload changed models (with per-model/version cooldown)
    let cooldown = Duration::from_secs_f32(server_tunables.hot_reload_cooldown_secs);
    for (name, version) in models_to_reload {
        let key = (name.clone(), version.clone());
        if let Some(last) = last_reload.get(&key) {
            if Instant::now().duration_since(*last) < cooldown {
                info!(
                    "Hot reload: skipping {} version {} (cooldown)",
                    name, version
                );
                continue;
            }
        }

        // Check if hot_reload is enabled for this model version.
        // Classification guarantees the version is loaded; a concurrent
        // unload between classification and here is impossible on this task.
        if let Some(mv) = registry.get(&name, Some(&version)) {
            if !mv.config.hot_reload {
                debug!(
                    "Hot reload: skipping {} version {} (hot_reload=false)",
                    name, version
                );
                continue;
            }

            // If hot_reload_patterns is configured, only reload when matching files change
            if !mv.config.hot_reload_patterns.is_empty() {
                let empty: Vec<PathBuf> = Vec::new();
                let files = trigger_files.get(&key).unwrap_or(&empty);
                let any_match = files.iter().any(|f| {
                    let fname = f.file_name().and_then(|n| n.to_str()).unwrap_or("");
                    matches_patterns(fname, &mv.config.hot_reload_patterns)
                });
                if !any_match {
                    debug!(
                        "Hot reload: skipping {} version {} (no pattern match)",
                        name, version
                    );
                    continue;
                }
            }

            last_reload.insert(key.clone(), Instant::now());
            // Give live workers a chance to refresh in-process via their
            // on_file_changed hook; fall back to a full worker restart
            // unless every worker of the version reports handled.
            let changed: Vec<String> = trigger_files
                .get(&key)
                .map(|fs| {
                    fs.iter()
                        .map(|f| f.to_string_lossy().into_owned())
                        .collect()
                })
                .unwrap_or_default();
            // A config.yaml change bypasses the FILE_CHANGED hook —
            // max_batch_size & co. are __init__ constructor parameters that an
            // in-process refresh cannot change; a hook claiming handled would
            // silently swallow the change. config.yaml goes straight to
            // reload_model (which re-reads disk, validate-then-swap).
            let config_changed = changed.iter().any(|f| {
                std::path::Path::new(f).file_name().and_then(|n| n.to_str()) == Some("config.yaml")
            });
            if !config_changed
                && worker_manager
                    .notify_file_changed(&name, &version, &changed)
                    .await
            {
                info!(
                    "Hot reload: {} version {} refreshed in-process via on_file_changed (no restart)",
                    name, version
                );
            } else {
                info!("Hot reload: reloading {} version {}", name, version);
                invalidate_python_bytecode(&changed).await;
                if let Err(e) = worker_manager.reload_model(&name, Some(&version)).await {
                    warn!("Hot reload failed for {} version {}: {}", name, version, e);
                }
            }
        }
    }

    if lifecycle_candidates.is_empty() {
        return Ok(());
    }

    match reconcile_trigger {
        // Auto mode: the reconciler is the single authority on version
        // lifecycle. try_send coalesces naturally — a full channel means a
        // trigger is already pending.
        Some(tx) => {
            debug!(
                count = lifecycle_candidates.len(),
                "Lifecycle events detected, triggering reconcile"
            );
            let _ = tx.try_send(());
        }
        // Manual mode: the user is the lifecycle owner. New version dirs
        // are only reported — never auto-loaded (the legacy hot_reload
        // auto-load was removed in 0.7.7 after being deprecated in 0.7.6).
        None => {
            let mut had_unloads = false;
            for (name, version) in lifecycle_candidates {
                let version_dir = repo_path.join(&name).join(&version);
                if tokio::fs::metadata(&version_dir).await.is_ok() {
                    if new_version_candidates.contains(&(name.clone(), version.clone())) {
                        warn!(
                            "New version {} {} detected under manual control_mode — \
                             not loading; load explicitly via the Admin API or \
                             switch to control_mode: \"auto\"",
                            name, version
                        );
                    } else {
                        // Ordinary file churn inside a version dir that is
                        // not loaded (dev workflow) — traceable, not noisy.
                        debug!(
                            "File change in unloaded version {} {} — not loading \
                             (load via the Admin API or control_mode: \"auto\")",
                            name, version
                        );
                    }
                } else {
                    // Dir gone → unload. This invariant holds in every mode:
                    // the files no longer exist, the worker cannot serve.
                    had_unloads = true;
                    info!(
                        "Hot reload: auto-unloading removed model {} version {}",
                        name, version
                    );
                    let _ = worker_manager.unload_model(&name, Some(&version)).await;
                }
            }

            // Re-check the hot_reload flag after potential unloads
            if had_unloads {
                let any_hot_reload = registry
                    .list_loaded()
                    .iter()
                    .any(|(_, _, mv)| mv.config.hot_reload);
                has_hot_reload.store(any_hot_reload, Ordering::Relaxed);
                if !any_hot_reload {
                    info!("Hot reload: no more enabled models, watcher will skip events");
                }
            }
        }
    }

    Ok(())
}
/// Start a file watcher on the model repository directory.
/// The `has_hot_reload` flag controls whether events are actually sent for processing.
/// When no models have hot_reload enabled, events are collected but not forwarded —
/// unless `always_forward` (control_mode = "auto"), where directory-level
/// lifecycle events feed the reconcile task regardless of hot_reload.
/// In manual mode events are also forwarded while the registry is non-empty:
/// a loaded model's version dir can disappear at any time and the
/// "dir gone → unload" invariant holds in every mode. Only an empty
/// registry (nothing to reload, nothing to unload) skips events.
pub(super) async fn start_file_watcher(
    repo_path: PathBuf,
    _worker_manager: Arc<WorkerManager>,
    tx: mpsc::Sender<Vec<(PathBuf, WatchEventKind)>>,
    has_hot_reload: Arc<AtomicBool>,
    always_forward: bool,
    debounce: Duration,
    registry: Arc<ModelRegistry>,
) {
    use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};

    let (notify_tx, mut notify_rx) = mpsc::channel::<notify::Result<Event>>(1024);

    let mut watcher: RecommendedWatcher = match Watcher::new(
        move |res: notify::Result<Event>| {
            let _ = notify_tx.blocking_send(res);
        },
        Config::default(),
    ) {
        Ok(w) => w,
        Err(e) => {
            error!("Failed to create file watcher: {}", e);
            return;
        }
    };

    if let Err(e) = watcher.watch(&repo_path, RecursiveMode::Recursive) {
        error!("Failed to watch repo path: {}", e);
        return;
    }

    info!("File watcher started on {}", repo_path.display());

    // Debounce: collect events over 1.5s windows. The window slides on every
    // event (a quiet tail is required before flush), but a max-wait bounds
    // the starvation: under continuous churn (events arriving faster than
    // the debounce, e.g. a training job checkpointing into the repo) the
    // sliding deadline would never fire and pending_paths would grow
    // unbounded while hot-reload/reconcile stall — flush when the window has
    // been open for 3 debounce intervals regardless.
    let max_wait = debounce * 3;
    let mut debounce_deadline: Option<Instant> = None;
    let mut window_start: Option<Instant> = None;
    let mut pending_paths: Vec<(PathBuf, WatchEventKind)> = Vec::new();
    let mut tick = interval(Duration::from_millis(200));

    loop {
        tokio::select! {
            Some(res) = notify_rx.recv() => {
                match res {
                    Ok(event) => {
                        // Skip collecting events if no hot_reload models
                        // (auto mode always forwards — lifecycle events feed
                        // the reconcile task). Manual mode must still forward
                        // while any model is loaded: a removed version dir is
                        // unloaded directly, in every mode. An empty registry
                        // means nothing can need reload or unload — skip.
                        if !always_forward
                            && !has_hot_reload.load(Ordering::Relaxed)
                            && registry.is_empty()
                        {
                            continue;
                        }

                        // The kind applies to every path in this event
                        // (notify delivers one kind per event batch).
                        let kind = WatchEventKind::from(event.kind);
                        for path in event.paths {
                            // Skip UDS sockets, temp files, hidden files, Python cache
                            if path.extension().map(|e| e == "sock").unwrap_or(false) {
                                continue;
                            }
                            if path.file_name()
                                .and_then(|n| n.to_str())
                                .map(|n| n.starts_with('.'))
                                .unwrap_or(false)
                            {
                                continue;
                            }
                            if path.file_name()
                                .and_then(|n| n.to_str())
                                .map(|n| n == "__pycache__" || n.ends_with(".pyc") || n.ends_with(".pyo"))
                                .unwrap_or(false)
                            {
                                continue;
                            }
                            pending_paths.push((path, kind));
                        }
                        debounce_deadline = Some(Instant::now() + debounce);
                        window_start.get_or_insert_with(Instant::now);
                    }
                    Err(e) => {
                        warn!("Watch error: {}", e);
                    }
                }
            }
            _ = tick.tick() => {
                if let Some(deadline) = debounce_deadline {
                    let max_wait_fired = window_start
                        .map(|ws| ws.elapsed() >= max_wait)
                        .unwrap_or(false);
                    if (Instant::now() >= deadline || max_wait_fired) && !pending_paths.is_empty() {
                        // Deduplicate
                        pending_paths.sort();
                        pending_paths.dedup();
                        let paths: Vec<(PathBuf, WatchEventKind)> =
                            std::mem::take(&mut pending_paths);
                        let _ = tx.send(paths).await;
                        debounce_deadline = None;
                        window_start = None;
                    }
                }
            }
            else => break,
        }
    }
}

#[cfg(test)]
mod tests;
