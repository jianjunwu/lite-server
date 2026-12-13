use crate::error::AppError;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use tokio::time::Duration;
use tracing::{info, warn};

#[derive(Clone)]
pub(super) struct RepoModel {
    pub(super) name: String,
    pub(super) version: String,
}

/// Async std-`Path` predicates for the unpack/move paths. The synchronous
/// forms block the runtime thread on a stat call; these hand the stat to the
/// blocking pool and keep the same "any error is false" semantics, including
/// following symlinks like `Path::is_dir`/`is_file`/`exists`.
async fn path_is_dir(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .map(|m| m.is_dir())
        .unwrap_or(false)
}

async fn path_is_file(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .map(|m| m.is_file())
        .unwrap_or(false)
}

async fn path_exists(path: &Path) -> bool {
    tokio::fs::metadata(path).await.is_ok()
}

/// Auto-unpack .lma artifact files found in the model repository root.
/// Shells out to `python -m lite_server unpack` to extract each .lma into
/// the standard repo/model_name/version/ directory layout.
///
/// `seen` tracks (path, mtime) of artifacts already unpacked: the unpacker
/// does not delete the .lma after extraction, so without this the model
/// poller would re-unpack — and overwrite the extracted directory — every
/// tick. Each artifact is attempted once per mtime; a failed unpack is not
/// retried unless the file is replaced (new mtime).
pub(super) async fn auto_unpack_lma_files(
    repo_path: &Path,
    seen: &mut HashSet<(PathBuf, std::time::SystemTime)>,
    unpack_timeout: Duration,
) {
    let python = crate::worker::interpreter::resolve_python_interpreter();
    auto_unpack_lma_files_with(
        repo_path,
        seen,
        unpack_timeout,
        std::ffi::OsStr::new(&python),
    )
    .await;
}

/// Interpreter-explicit variant used by tests that inject a shim without
/// mutating the process-global `LITESERVER_PYTHON`.
pub(super) async fn auto_unpack_lma_files_with(
    repo_path: &Path,
    seen: &mut HashSet<(PathBuf, std::time::SystemTime)>,
    unpack_timeout: Duration,
    python: &std::ffi::OsStr,
) {
    let mut entries = match tokio::fs::read_dir(repo_path).await {
        Ok(e) => e,
        Err(_) => return,
    };

    // (path, mtime) of every .lma currently on disk — `seen` is pruned
    // against this at the end of the scan so deleted/replaced artifacts do
    // not accumulate entries forever.
    let mut on_disk: HashSet<(PathBuf, std::time::SystemTime)> = HashSet::new();
    // A mid-iteration read_dir error must not prune `seen` against a
    // partial `on_disk` — unvisited artifacts would be dropped and re-unpacked
    // on the next scan. Only a complete scan may prune.
    let mut scan_complete = false;

    loop {
        let entry = match entries.next_entry().await {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                scan_complete = true;
                break;
            }
            Err(_) => break,
        };
        let path = entry.path();
        if !path_is_file(&path).await {
            continue;
        }
        if !path.extension().map(|e| e == "lma").unwrap_or(false) {
            continue;
        }
        let mtime = match tokio::fs::metadata(&path).await.and_then(|m| m.modified()) {
            Ok(t) => t,
            Err(_) => continue,
        };
        on_disk.insert((path.clone(), mtime));
        if !seen.insert((path.clone(), mtime)) {
            continue;
        }

        // Skip re-unpacking when the extracted VERSION dir exists and is
        // at least as new as the artifact — a restart must not clobber an
        // up-to-date tree (extractall overwrites in place), and it skips
        // pointless unpack work on every boot. A replaced artifact has a
        // newer mtime and is unpacked normally. The precondition is the
        // version dir being on disk: an artifact whose version is missing
        // (e.g. another version was uploaded after it was placed) must still
        // be unpacked.
        if let Some((name, version)) = model_version_from_artifact(path.file_name()) {
            let version_dir = repo_path.join(&name).join(&version);
            if path_is_dir(&version_dir).await {
                let fresh = tokio::fs::metadata(&version_dir)
                    .await
                    .and_then(|m| m.modified())
                    .is_ok_and(|dir_mtime| dir_mtime >= mtime);
                if fresh {
                    info!(
                        "Skipping .lma artifact {} — extracted directory is up to date",
                        path.file_name().unwrap_or_default().to_string_lossy()
                    );
                    continue;
                }
            }
        }

        // Unpack into a staging dir, then move each extracted model
        // directory into the repo with swap semantics — a failed or hung
        // unpack can never leave a half-written model dir that
        // scan_repo_models would collect.
        let staging = repo_path.join(format!(".tmp-unpack-{}", uuid::Uuid::new_v4()));
        let child = tokio::process::Command::new(python)
            .args([
                "-m",
                "lite_server",
                "unpack",
                path.to_str().unwrap_or(""),
                "--to",
                staging.to_str().unwrap_or(""),
            ])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            // kill_on_drop: a dropped Child (e.g. future cancellation) must
            // not orphan the python subprocess; the timeout path below
            // still kills + reaps explicitly.
            .kill_on_drop(true)
            .spawn();

        let output = match child {
            Ok(mut child) => {
                // Parity with the upload path (files.rs wait_child_bounded):
                // a hung unpack is KILLED AND REAPED — a bare timeout would
                // drop the Child without killing it, orphaning a process that
                // keeps extracting into the staging dir this arm deletes.
                // Stdout/stderr drain concurrently with the wait so a chatty
                // child cannot block on a full pipe.
                let mut stdout_handle = child.stdout.take();
                let mut stderr_handle = child.stderr.take();
                let drain = async move {
                    let mut out = Vec::new();
                    let mut err = Vec::new();
                    if let Some(mut h) = stdout_handle.take() {
                        let _ = tokio::io::AsyncReadExt::read_to_end(&mut h, &mut out).await;
                    }
                    if let Some(mut h) = stderr_handle.take() {
                        let _ = tokio::io::AsyncReadExt::read_to_end(&mut h, &mut err).await;
                    }
                    (out, err)
                };
                let wait_and_drain = async { tokio::join!(child.wait(), drain) };
                match tokio::time::timeout(unpack_timeout, wait_and_drain).await {
                    Ok((status, (stdout, stderr))) => {
                        Some(status.map(|status| std::process::Output {
                            status,
                            stdout,
                            stderr,
                        }))
                    }
                    Err(_) => {
                        warn!(
                            "Unpack of .lma artifact {} timed out after {:?}; skipping",
                            path.display(),
                            unpack_timeout
                        );
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                        None
                    }
                }
            }
            Err(e) => Some(Err(e)),
        };

        let output = match output {
            Some(o) => o,
            None => {
                let _ = tokio::fs::remove_dir_all(&staging).await;
                continue;
            }
        };

        match output {
            Ok(out) if out.status.success() => {
                // The unpack reported success — but the move into the repo
                // must succeed too, or nothing landed (silent no-op).
                match move_staging_into_repo(&staging, repo_path).await {
                    Ok(()) => info!(
                        "Auto-unpacked .lma artifact: {}",
                        path.file_name().unwrap_or_default().to_string_lossy()
                    ),
                    Err(e) => warn!(
                        "Unpacked .lma artifact {} but failed to move it into the repo: {}",
                        path.display(),
                        e
                    ),
                }
            }
            Ok(out) => {
                let stderr = String::from_utf8_lossy(&out.stderr);
                warn!(
                    "Failed to unpack .lma artifact {}: {}",
                    path.display(),
                    stderr.trim()
                );
            }
            Err(e) => {
                warn!(
                    "Failed to run unpack for .lma artifact {}: {}",
                    path.display(),
                    e
                );
            }
        }
        // Staging cleanup on every path (success move leaves it empty).
        let _ = tokio::fs::remove_dir_all(&staging).await;
    }

    // Drop entries for artifacts no longer on disk at their recorded
    // mtime (deleted, or replaced — the new mtime was inserted above).
    // Only after a cleanly completed iteration (see above).
    if scan_complete {
        seen.retain(|e| on_disk.contains(e));
    }
}

/// Model name and version from the packer naming convention
/// `{name}_v{version}.lma`. Non-conforming names return None:
/// convention holes accepted — the check is skipped, the artifact is still
/// unpacked.
fn model_version_from_artifact(file_name: Option<&std::ffi::OsStr>) -> Option<(String, String)> {
    let stem = file_name?.to_str()?.strip_suffix(".lma")?;
    let idx = stem.rfind("_v")?;
    if idx == 0 {
        return None;
    }
    let version = &stem[idx + 2..];
    if version.is_empty() {
        return None;
    }
    Some((stem[..idx].to_string(), version.to_string()))
}

/// Move each extracted directory from the staging dir into the repo
/// root with swap semantics — an existing dir is renamed aside
/// (dot-prefixed, invisible to scan_repo_models), the new one is renamed
/// in, and the aside copy is removed. A failed move rolls the old tree
/// back. Failures are ERRORS (the caller must not report a successful
/// unpack when nothing landed).
async fn move_staging_into_repo(staging: &Path, repo_path: &Path) -> Result<(), AppError> {
    let mut entries = tokio::fs::read_dir(staging).await.map_err(AppError::Io)?;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let src = entry.path();
        if !path_is_dir(&src).await {
            continue;
        }
        let Some(name) = src.file_name().map(|n| n.to_string_lossy().to_string()) else {
            continue;
        };
        // Defense in depth: the unpacker validates manifest.name, but a
        // staging entry that is not a plain identifier can never be a legal
        // model dir — refuse to move it into the repo.
        if crate::validation::validate_identifier(&name).is_err() {
            warn!(
                "Skipping staging entry with invalid model name: {}",
                src.display()
            );
            continue;
        }
        let dst = repo_path.join(&name);
        let backup = repo_path.join(format!(".{}.old-{}", name, uuid::Uuid::new_v4()));
        if path_exists(&dst).await {
            tokio::fs::rename(&dst, &backup)
                .await
                .map_err(AppError::Io)?;
        }
        if let Err(e) = tokio::fs::rename(&src, &dst).await {
            // Roll the old tree back, then report — a silent skip would
            // report a successful unpack with nothing landed.
            if path_exists(&backup).await {
                let _ = tokio::fs::rename(&backup, &dst).await;
            }
            return Err(AppError::Io(e));
        }
        if path_exists(&backup).await {
            let _ = tokio::fs::remove_dir_all(&backup).await;
        }
    }
    Ok(())
}

pub(super) async fn scan_repo_models(repo_path: &Path) -> Vec<RepoModel> {
    let repo_path = repo_path.to_path_buf();
    // The walk below is a series of blocking stat/read syscalls. Offload it so
    // a slow or large repository cannot stall the async runtime (including a
    // single-thread host runtime).
    match tokio::task::spawn_blocking(move || scan_repo_models_blocking(&repo_path)).await {
        Ok(models) => models,
        Err(e) => {
            warn!("model repository scan failed: {}", e);
            Vec::new()
        }
    }
}

fn scan_repo_models_blocking(repo_path: &Path) -> Vec<RepoModel> {
    let mut models = Vec::new();
    let mut entries = match std::fs::read_dir(repo_path) {
        Ok(e) => e,
        Err(_) => return models,
    };

    while let Some(Ok(entry)) = entries.next() {
        let model_dir = entry.path();
        if !model_dir.is_dir() {
            continue;
        }
        // A directory entry without a file name cannot be a model directory;
        // skip it (read_dir paths always carry a file name in practice)
        let Some(model_name) = model_dir
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
        else {
            continue;
        };
        // Legal model names cannot start with a dot (IDENTIFIER_RE in
        // validation.rs), so dot directories (.artifacts, .git, staging
        // dirs) can never be models — skip them.
        if model_name.starts_with('.') {
            continue;
        }

        let mut versions = Vec::new();
        if let Ok(mut version_entries) = std::fs::read_dir(&model_dir) {
            while let Some(Ok(ventry)) = version_entries.next() {
                let version_dir = ventry.path();
                if !version_dir.is_dir() {
                    continue;
                }
                let Some(version) = version_dir
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                else {
                    continue;
                };
                // Same rule as model dirs: dot-prefixed names are staging or
                // backup leftovers, never model versions.
                if version.starts_with('.') {
                    continue;
                }
                let model_py = version_dir.join("model.py");
                let config_yaml = version_dir.join("config.yaml");

                let mut is_ensemble = false;
                let mut backend = crate::domain::BackendKind::Python;
                let mut backend_executable: Option<String> = None;
                if config_yaml.exists() {
                    if let Ok(content) = std::fs::read_to_string(&config_yaml) {
                        is_ensemble = crate::config::config_content_is_ensemble(&content);
                        let probe = crate::config::probe_model_backend(&content);
                        backend = probe.backend;
                        backend_executable = probe.backend_executable;
                    }
                }

                // `model.py` is a Python-adapter detail. A declared non-Python
                // backend is discovered from its executable instead, so a
                // Rust model directory without model.py is still a model. The
                // Rust executable comes from the same engine resolver the
                // spawn paths use (configured value, else the conventional
                // `bin/<model_name>` default), so discovery and launch cannot
                // disagree on what binary a version runs.
                let has_backend_program = match backend {
                    crate::domain::BackendKind::Python => model_py.exists(),
                    crate::domain::BackendKind::Rust => {
                        let executable = backend_executable.unwrap_or_else(|| {
                            crate::config::default_backend_executable(&model_name)
                        });
                        version_dir.join(executable).is_file()
                    }
                    crate::domain::BackendKind::External => backend_executable
                        .as_deref()
                        .map(|rel| version_dir.join(rel).is_file())
                        .unwrap_or(false),
                };

                if has_backend_program || is_ensemble {
                    versions.push(RepoModel {
                        name: model_name.clone(),
                        version,
                    });
                }
            }
        }

        models.extend(versions);
    }

    models
}

pub(super) fn group_by_model(models: Vec<RepoModel>) -> HashMap<String, Vec<RepoModel>> {
    let mut map: HashMap<String, Vec<RepoModel>> = HashMap::new();
    for m in models {
        map.entry(m.name.clone()).or_default().push(m);
    }
    map
}

/// Check if a filename matches any of the glob-like patterns.
/// Supports simple `*` wildcard (e.g., `*.py`, `model_*.yaml`).
pub(super) fn matches_patterns(filename: &str, patterns: &[String]) -> bool {
    if patterns.is_empty() {
        return true; // no patterns = match all
    }
    patterns.iter().any(|p| glob_match(filename, p))
}

/// `*` matches any run of characters (including none and the empty pattern,
/// so a bare `*` matches everything); every other character is literal.
fn glob_match(filename: &str, pattern: &str) -> bool {
    if !pattern.contains('*') {
        return filename == pattern; // exact match
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    // The literal head is a prefix and the literal tail a suffix; the segments
    // between them must appear in order in the window they leave behind.
    if first.len() + last.len() > filename.len()
        || !filename.starts_with(first)
        || !filename.ends_with(last)
    {
        return false;
    }
    let mut rest = &filename[first.len()..filename.len() - last.len()];
    for part in &parts[1..parts.len() - 1] {
        if part.is_empty() {
            continue; // "**" — nothing to find
        }
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    true
}

#[cfg(test)]
#[path = "scanner/tests.rs"]
mod tests;
