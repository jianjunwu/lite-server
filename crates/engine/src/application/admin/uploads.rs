//! Upload pipeline shared by the HTTP and gRPC adapters: staging, unpack with
//! manifest verification, atomic commit, artifact retention, and auto-load.

use super::AdminUseCase;
use crate::error::AppError;
use serde_json::Value;
use std::sync::Arc;
use tracing::warn;

/// Insertion-count threshold that triggers a sweep of dead (no-strong-ref)
/// lock entries. Reaching it prunes released keys; keys still held are
/// always retained, so a burst of live locks may temporarily exceed it.
const OP_LOCK_PRUNE_THRESHOLD: usize = 256;

/// Per-(model, version) mutex serializing directory-level mutations:
/// the upload path's exists-check + commit + artifact housekeeping + auto-load
/// on one side, version deletion's unload + removal on the other. The map values
/// are `Weak`, so a version that stops being mutated does not pin its mutex:
/// released entries are swept once the map crosses `OP_LOCK_PRUNE_THRESHOLD`.
/// Upgrade and install happen under the entry's shard lock, so a caller never
/// sees a fresh `Arc` while another caller still holds the old one for the
/// same key.
///
/// Lock order everywhere: the per-model RwLock (below) first, then this
/// version mutex — never the reverse.
pub type VersionOpLocks =
    dashmap::DashMap<(String, String), std::sync::Weak<tokio::sync::Mutex<()>>>;

/// Per-model RwLock serializing whole-model deletes against in-flight
/// uploads of any of its versions: whole-model delete holds the WRITE guard
/// across unload + directory removal + artifact sweeps, while uploads and
/// version deletion hold a READ guard. `Weak` values for the same reason as
/// `VersionOpLocks`.
type ModelOpLocks = dashmap::DashMap<String, std::sync::Weak<tokio::sync::RwLock<()>>>;

/// Acquire (creating on first use) the RwLock for one model. Upgrade and
/// install both happen under the entry's shard lock; once the map crosses
/// the threshold, released entries are swept (live ones are kept).
fn model_op_lock_in(locks: &ModelOpLocks, model: &str) -> Arc<tokio::sync::RwLock<()>> {
    if locks.len() >= OP_LOCK_PRUNE_THRESHOLD {
        locks.retain(|_, weak| weak.strong_count() > 0);
    }
    let mut slot = locks.entry(model.to_string()).or_default();
    if let Some(lock) = slot.upgrade() {
        return lock;
    }
    let lock = Arc::new(tokio::sync::RwLock::new(()));
    *slot = Arc::downgrade(&lock);
    lock
}

/// Clone the Arc'd RwLock for one model; the caller holds a read or write
/// guard across its critical section.
pub fn model_op_lock(model: &str) -> Arc<tokio::sync::RwLock<()>> {
    static LOCKS: std::sync::OnceLock<ModelOpLocks> = std::sync::OnceLock::new();
    model_op_lock_in(LOCKS.get_or_init(dashmap::DashMap::new), model)
}

pub fn version_op_locks() -> &'static VersionOpLocks {
    static LOCKS: std::sync::OnceLock<VersionOpLocks> = std::sync::OnceLock::new();
    LOCKS.get_or_init(dashmap::DashMap::new)
}

/// Acquire (creating on first use) the mutex for one (model, version) op;
/// the caller holds the guard across its critical section.
fn version_op_lock_in(
    locks: &VersionOpLocks,
    model: &str,
    version: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    if locks.len() >= OP_LOCK_PRUNE_THRESHOLD {
        locks.retain(|_, weak| weak.strong_count() > 0);
    }
    let mut slot = locks
        .entry((model.to_string(), version.to_string()))
        .or_default();
    if let Some(lock) = slot.upgrade() {
        return lock;
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    *slot = Arc::downgrade(&lock);
    lock
}

/// Clone the Arc'd mutex for one (model, version) op.
pub async fn version_op_lock(model: &str, version: &str) -> Arc<tokio::sync::Mutex<()>> {
    version_op_lock_in(version_op_locks(), model, version)
}

/// Test-only interleaving points for the upload/delete race tests. Compiled
/// only for unit tests (`cfg(test)`), so no production path can block here.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::OnceLock;
    use tokio::sync::Notify;

    pub(crate) struct AutoLoadGate {
        model: String,
        /// Signalled once auto-load has been reached and the caller holds the
        /// version lock.
        pub(crate) entered: Notify,
        /// Awaited before auto-load proceeds; the test releases it explicitly.
        pub(crate) release: Notify,
    }

    static AUTO_LOAD_GATE: OnceLock<AutoLoadGate> = OnceLock::new();

    /// Install (or return) the gate for `model`. Other models are unaffected.
    pub(crate) fn install_auto_load_gate(model: &str) -> &'static AutoLoadGate {
        AUTO_LOAD_GATE.get_or_init(|| AutoLoadGate {
            model: model.to_string(),
            entered: Notify::new(),
            release: Notify::new(),
        })
    }

    /// The installed gate when it targets `model`, else `None`.
    pub(crate) fn auto_load_gate(model: &str) -> Option<&'static AutoLoadGate> {
        AUTO_LOAD_GATE.get().filter(|gate| gate.model == model)
    }
}

/// Auto-load an uploaded version (shared by both upload endpoints and the
/// gRPC UploadModel RPC). Returns the load error detail (None when not
/// requested or on success).
impl AdminUseCase {
    async fn auto_load_uploaded(
        &self,
        model_name: &str,
        version: &str,
        auto_load: bool,
    ) -> Option<String> {
        if !auto_load {
            return None;
        }
        // Test-only interleaving point: lets the race regression test hold the
        // auto-load here while a concurrent delete attempts the same version.
        #[cfg(test)]
        if let Some(gate) = test_hooks::auto_load_gate(model_name) {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let load_dir = self.repo_path.join(model_name).join(version);
        let config_path = load_dir.join("config.yaml");
        // A config.yaml that fails to load must be visible (same rule as
        // reconcile and the ensemble sub-model load): silently substituting
        // ModelConfig::default() drops `policies`, which leaves the version
        // with NO auth/rate-limit gate while reporting a successful load.
        let mut config = match crate::config::load_model_config(&config_path) {
            Ok(c) => c,
            Err(e) => {
                warn!("Auto-load after upload failed: invalid config.yaml: {}", e);
                return Some(format!("invalid config.yaml for {version}: {e}"));
            }
        };
        self.config.apply_model_defaults(&mut config);
        if let Err(e) = self
            .worker_manager
            .load_model(model_name, version, &config)
            .await
        {
            warn!("Auto-load after upload failed: {}", e);
            return Some(e.to_string());
        }
        let active = self.registry.active_version(model_name);
        if active.is_none() {
            // A discarded activation result reports success while the version
            // is not actually active (Ok(false) = not Ready; Err = unknown
            // model/version). Surface both instead of returning None.
            match self.registry.activate_version(model_name, version) {
                Ok(true) => {}
                Ok(false) => {
                    warn!(
                        "Auto-load after upload: version {} is not Ready; active version unchanged",
                        version
                    );
                    return Some(format!(
                        "version {} loaded but is not Ready; no active version was set",
                        version
                    ));
                }
                Err(e) => {
                    warn!("Auto-activation after upload failed: {}", e);
                    return Some(e.to_string());
                }
            }
        }
        None
    }
}

/// A file staged during upload ingestion (multipart field or gRPC chunk
/// group) — sanitized name plus its location inside the staging dir.
pub struct StagedUploadFile {
    pub name: String,
    pub path: std::path::PathBuf,
    pub is_lma: bool,
}

/// Result of a finalized upload (both HTTP endpoints + gRPC UploadModel).
pub struct UploadOutcome {
    pub version: String,
    pub files: Vec<String>,
    pub load_error: Option<String>,
}

/// Unpack one staged .lma artifact into the staging root (timeout via
/// the shared tunable + subprocess semaphore), failing on nonzero exit.
pub(super) async fn unpack_artifact(
    tmp_file: &std::path::Path,
    staging: &std::path::Path,
    expect_version: Option<&str>,
    unpack_timeout: std::time::Duration,
) -> Result<(), AppError> {
    let _permit = acquire_file_op_permit(unpack_timeout).await?;
    let output = run_unpack(
        &crate::worker::interpreter::resolve_python_interpreter(),
        tmp_file,
        staging,
        expect_version,
        unpack_timeout,
    )
    .await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(AppError::Validation(format!(
            "artifact unpack failed: {}",
            stderr.trim()
        )));
    }
    Ok(())
}

/// The unpacked total an artifact manifest declares, or None when the
/// manifest yields no usable size (no `files` object, or every entry
/// declaring 0). `size` and `sha256` are INDEPENDENT manifest fields, and
/// the unpacker verifies each declared size against the bytes it writes —
/// so a usable declaration is evidence, while a missing/zero one is not
/// evidence of an empty unpack and must never read as "under the cap".
pub fn declared_unpacked_bytes(manifest: &Value) -> Option<u64> {
    let total: u64 = manifest["files"]
        .as_object()?
        .values()
        .filter_map(|e| e["size"].as_u64())
        .sum();
    (total > 0).then_some(total)
}

/// Reject an upload whose declared unpacked size exceeds `max`, and
/// fail closed when the declaration is unusable — a cap that silently
/// passes what it cannot measure is no cap (max_upload_bytes defaults to
/// None and the upload routes disable the body limit, so when an operator
/// configures it, this is the only real bound).
///
/// # Errors
///
/// Returns [`AppError::PayloadTooLarge`] when the declared unpacked size
/// exceeds `max`, and [`AppError::Validation`] when the manifest is
/// unreadable, unparseable, or declares no usable size (fail-closed).
pub async fn enforce_unpacked_size_cap(
    manifest_path: &std::path::Path,
    max: u64,
) -> Result<(), AppError> {
    let unusable = |detail: &str| {
        AppError::Validation(format!(
            "cannot enforce max_upload_bytes={max}: artifact manifest {detail}"
        ))
    };
    let raw = tokio::fs::read_to_string(manifest_path)
        .await
        .map_err(|e| unusable(&format!("unreadable ({e})")))?;
    let manifest: Value =
        serde_json::from_str(&raw).map_err(|e| unusable(&format!("invalid ({e})")))?;
    match declared_unpacked_bytes(&manifest) {
        Some(declared) if declared > max => Err(AppError::PayloadTooLarge {
            max_size: max as usize,
            actual_size: Some(declared),
        }),
        Some(_) => Ok(()),
        None => Err(unusable("declares no usable unpacked size")),
    }
}

impl AdminUseCase {
    /// Shared upload tail — unpack staged .lma artifacts (with manifest
    /// verification), commit into the repo (swap semantics), retain the
    /// original artifact, patch the drift the raw files introduce
    /// and auto-load. `url_version: None` = model-level (exactly one
    /// .lma, version read from the manifest); `Some(v)` = versioned endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::InvalidRequestBody`] for a malformed staging
    /// combination or version mismatch, [`AppError::Validation`] for a
    /// missing/invalid manifest or name, [`AppError::PayloadTooLarge`] from
    /// the unpacked-size cap, [`AppError::Conflict`] when the version
    /// exists and `force` is false, [`AppError::Internal`] from the unpack
    /// subprocess, and [`AppError::Io`] on commit/retain failures.
    pub async fn finalize_upload(
        &self,
        model_name: &str,
        staging: &std::path::Path,
        staged: &[StagedUploadFile],
        url_version: Option<&str>,
        load: bool,
        force: bool,
    ) -> Result<UploadOutcome, AppError> {
        let unpack_timeout =
            std::time::Duration::from_secs_f32(self.config.tunables.unpack_timeout_secs);
        let has_raw = staged.iter().any(|f| !f.is_lma);
        let has_lma = staged.iter().any(|f| f.is_lma);

        let effective_version = match url_version {
            None => {
                // Model-level: exactly one .lma and no raw files — there
                // is no URL version to place raw content under.
                if has_raw || staged.len() != 1 || !staged[0].is_lma {
                    Err(AppError::InvalidRequestBody(format!(
                        "model-level upload accepts a single .lma artifact; \
                     raw files need the versioned endpoint \
                     /v2/repository/models/{}/versions/{{v}}/upload",
                        model_name
                    )))?;
                }
                // Unpack without a version expectation — the version is read
                // from the manifest below and validated against the URL model
                // name.
                unpack_artifact(&staged[0].path, staging, None, unpack_timeout).await?;

                // The unpacked manifest.json sits at the staging root.
                let manifest_raw = tokio::fs::read_to_string(staging.join("manifest.json"))
                    .await
                    .map_err(|_| {
                        AppError::Validation("artifact manifest.json missing".to_string())
                    })?;
                let manifest: Value = serde_json::from_str(&manifest_raw).map_err(|_| {
                    AppError::Validation("artifact manifest.json invalid".to_string())
                })?;
                let manifest_name = manifest["name"].as_str().ok_or_else(|| {
                    AppError::Validation("artifact manifest lacks a name".to_string())
                })?;
                if manifest_name != model_name {
                    Err(AppError::InvalidRequestBody(format!(
                        "artifact is for model '{}', not '{}'",
                        manifest_name, model_name
                    )))?;
                }
                let mversion = manifest["version"].as_str().ok_or_else(|| {
                    AppError::Validation("artifact manifest lacks a version".to_string())
                })?;
                let v = mversion.strip_prefix('v').unwrap_or(mversion).to_string();
                crate::validation::version_id(&v)?;
                v
            }
            Some(url_v) => {
                // For .lma uploads the manifest version (always v-stripped by
                // the packer) names the on-disk version directory; normalize
                // the URL version the same way so unpack, load, and the
                // response all agree. The artifact's internal layout carries
                // the version directory prefix ({version}/...), so unpack
                // --flat into the staging root — mirroring the scanner's
                // repository-root auto-unpack — instead of the version
                // directory (which would nest {name}/{v}/{v}/).
                // --expect-version fails before extraction if the manifest
                // version does not match the upload URL.
                let effective = if staged.iter().any(|f| f.is_lma) {
                    url_v.strip_prefix('v').unwrap_or(url_v).to_string()
                } else {
                    url_v.to_string()
                };
                for f in staged.iter().filter(|f| f.is_lma) {
                    unpack_artifact(&f.path, staging, Some(&effective), unpack_timeout).await?;
                }
                effective
            }
        };

        // Zip-bomb guard: max_upload_bytes counts COMPRESSED upload
        // bytes — a small archive can unpack to an unbounded tree. The
        // manifest's declared file sizes are the only statement of the unpacked
        // total; the unpacker verifies every declaration against the bytes it
        // actually wrote (so a usable declaration is trustworthy, not just
        // attacker-asserted), and a manifest that yields NO usable size fails
        // the upload instead of passing as "smaller than the cap". None = no
        // check (default).
        if has_lma {
            if let Some(max) = self.config.server.max_upload_bytes {
                enforce_unpacked_size_cap(&staging.join("manifest.json"), max).await?;
            }
        }

        // A MIXED raw + .lma upload with a v-prefixed URL version staged
        // the raw files under the raw URL string while the artifact unpacked
        // under the normalized version — merge the raw files into the
        // effective version dir before commit so no phantom version dir (the
        // scanner would collect it as a separate version) lands on disk.
        if has_raw && has_lma {
            if let Some(url_v) = url_version {
                if url_v != effective_version {
                    let raw_dir = staging.join(url_v);
                    if raw_dir.is_dir() {
                        let dst = staging.join(&effective_version);
                        tokio::fs::create_dir_all(&dst)
                            .await
                            .map_err(AppError::Io)?;
                        for f in staged.iter().filter(|f| !f.is_lma) {
                            tokio::fs::rename(&f.path, dst.join(&f.name))
                                .await
                                .map_err(AppError::Io)?;
                        }
                        let _ = tokio::fs::remove_dir_all(&raw_dir).await;
                    }
                }
            }
        }

        // The Python unpacker confines manifest paths to the declared
        // version layout, but `commit_staging` moves every top-level
        // directory into the repository with swap semantics. Reject any
        // staged entry that is not this version (or a known model-root
        // file) before the overwrite guard can even be asked about it, so a
        // crafted artifact cannot replace a sibling version as a side
        // effect of uploading this one.
        if has_lma {
            validate_staging_layout(staging, &effective_version)?;
        }

        // Overwrite guard + commit under the op locks. Lock order: the model
        // READ guard first, then the version mutex (never the reverse).
        // delete_model_core holds the model WRITE guard across unload +
        // directory removal, and delete_version_impl holds the same version
        // mutex across unload + removal; both are excluded until the
        // auto-load below has registered the version.
        // Without force, committing onto an existing version directory is
        // refused — the committed content is someone's truth, never silently
        // clobbered.
        let model_lock = model_op_lock(model_name);
        let _model_guard = model_lock.read().await;
        let version_lock = version_op_lock(model_name, &effective_version).await;
        let _version_guard = version_lock.lock().await;

        if !force
            && self
                .repo_path
                .join(model_name)
                .join(&effective_version)
                .exists()
        {
            Err(AppError::Conflict(format!(
                "version {} of model {} already exists; pass ?force=true to overwrite",
                effective_version, model_name
            )))?;
        }

        // Move staged content into place — version dirs via swap semantics
        // (replaced wholesale, never partial), model-root files by overwrite.
        commit_staging(&self.repo_path, model_name, staging).await?;

        // Retain the original artifact(s) so downloads can serve them
        // back without repacking (preserving the author signature). Only after
        // a successful commit: a failed upload must leave no orphan
        // artifact to serve as the version's truth. A retention
        // failure (e.g. ENOSPC) is NON-FATAL: the version content is already
        // the truth on disk and downloads fall back to repacking when the original
        // is absent — warn loudly instead of lying with a 500.
        if has_lma {
            let artifacts_dir = self.repo_path.join(".artifacts");
            let artifact_name = format!("{}_v{}.lma", model_name, effective_version);
            let retain = async {
                for f in staged.iter().filter(|f| f.is_lma) {
                    retain_artifact(&f.path, &artifacts_dir, &artifact_name).await?;
                }
                Ok::<(), std::io::Error>(())
            };
            if let Err(e) = retain.await {
                warn!(
                    model = %model_name,
                    version = %effective_version,
                    error = %e,
                    "original artifact retention failed — downloads fall back to repacking (F10b)"
                );
            }
        }

        // Drift patch: a raw-ONLY upload replaced the version content —
        // drop the stale original artifact (if any), or downloads would keep
        // serving the old package as the truth. Downloads then fall back to
        // repacking the new disk tree. A mixed upload carries a valid .lma
        // whose artifact was just retained above — the patch must not delete
        // it. Only after a successful commit — a failed upload must not
        // destroy the previous artifact.
        if has_raw && !has_lma {
            let _ = super::remove_linked_artifacts(&self.repo_path, model_name, &effective_version)
                .await;
        }

        // Artifact retention, the drift patch, AND auto-load all stay INSIDE
        // the version lock: delete_version_impl removes exactly those
        // artifacts and the version directory under the same lock, so it
        // cannot slip between commit and housekeeping (leaving an orphan .lma
        // that resurrects the version on restart) or observe the version as
        // unloaded before the auto-load has registered it (loading from a
        // deleted directory, or reporting a delete that raced the load).
        // Holding the lock across the load serializes the two operations.
        let load_error = self
            .auto_load_uploaded(model_name, &effective_version, load)
            .await;

        Ok(UploadOutcome {
            version: effective_version,
            files: staged.iter().map(|f| f.name.clone()).collect(),
            load_error,
        })
    }
}

/// Free-function form of [`AdminUseCase::finalize_upload`] for adapters that
/// build the use case inline at the call site.
///
/// # Errors
///
/// Identical to [`AdminUseCase::finalize_upload`].
pub async fn finalize_upload(
    deps: &AdminUseCase,
    model_name: &str,
    staging: &std::path::Path,
    staged: &[StagedUploadFile],
    url_version: Option<&str>,
    load: bool,
    force: bool,
) -> Result<UploadOutcome, AppError> {
    deps.finalize_upload(model_name, staging, staged, url_version, load, force)
        .await
}

/// Retain one staged artifact atomically — copy to a temp name in the
/// same directory (dot-prefixed: invisible to the scanner and never served
/// by resolve_download_source), then rename over the final name. A partial
/// copy (ENOSPC, cancellation) can therefore never become the served
/// artifact; the temp file is removed best-effort on any failure.
///
/// # Errors
///
/// Returns the underlying `std::io::Error` when creating the directory,
/// copying, or renaming fails.
pub async fn retain_artifact(
    src: &std::path::Path,
    artifacts_dir: &std::path::Path,
    artifact_name: &str,
) -> Result<(), std::io::Error> {
    tokio::fs::create_dir_all(artifacts_dir).await?;
    let final_path = artifacts_dir.join(artifact_name);
    let tmp_path = artifacts_dir.join(format!(".{}.tmp-{}", artifact_name, uuid::Uuid::new_v4()));
    let result = async {
        tokio::fs::copy(src, &tmp_path).await?;
        tokio::fs::rename(&tmp_path, &final_path).await
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }
    result.map(|_| ())
}

/// Bounds concurrent file-operation subprocesses (pack/unpack) —
/// permit=4, acquire with a timeout so a busy server fails fast instead of
/// queueing forever (starvation protection).
static FILE_OP_SEM: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();

fn file_op_sem() -> &'static tokio::sync::Semaphore {
    FILE_OP_SEM.get_or_init(|| tokio::sync::Semaphore::new(4))
}

/// Acquire one file-operation permit, waiting at most `timeout`.
///
/// # Errors
///
/// Returns [`AppError::Internal`] when the semaphore is closed or no
/// permit frees up within `timeout`.
pub async fn acquire_file_op_permit(
    timeout: std::time::Duration,
) -> Result<tokio::sync::SemaphorePermit<'static>, AppError> {
    match tokio::time::timeout(timeout, file_op_sem().acquire()).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(_)) => Err(AppError::Internal("file-op semaphore closed".to_string())),
        Err(_) => Err(AppError::Internal(format!(
            "file operation capacity exhausted after {:.0}s",
            timeout.as_secs_f32()
        ))),
    }
}

/// Wait for a child process bounded by `timeout` — a hung subprocess
/// is killed instead of holding the request open forever. Stdout and
/// stderr are drained CONCURRENTLY with the wait — a child that writes more
/// than the pipe buffer blocks until someone reads, so a wait-then-drain
/// order turns every chatty-but-healthy child into a spurious timeout kill.
pub(super) async fn wait_child_bounded(
    child: &mut tokio::process::Child,
    timeout: std::time::Duration,
    what: &str,
) -> Result<std::process::Output, AppError> {
    let mut stdout_handle = child.stdout.take();
    let mut stderr_handle = child.stderr.take();
    let drain_out = async move {
        let mut buf = Vec::new();
        if let Some(mut h) = stdout_handle.take() {
            let _ = tokio::io::AsyncReadExt::read_to_end(&mut h, &mut buf).await;
        }
        buf
    };
    let drain_err = async move {
        let mut buf = Vec::new();
        if let Some(mut h) = stderr_handle.take() {
            let _ = tokio::io::AsyncReadExt::read_to_end(&mut h, &mut buf).await;
        }
        buf
    };
    let wait_and_drain = async { tokio::join!(child.wait(), drain_out, drain_err) };
    match tokio::time::timeout(timeout, wait_and_drain).await {
        Ok((result, stdout, stderr)) => {
            let status =
                result.map_err(|e| AppError::Internal(format!("python {what} failed: {}", e)))?;
            Ok(std::process::Output {
                status,
                stdout,
                stderr,
            })
        }
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(AppError::Internal(format!(
                "{what} timed out after {:.0}s",
                timeout.as_secs_f32()
            )))
        }
    }
}

/// Run the Python unpack CLI against `tmp_file`, extracting flat into
/// `dest_root` and enforcing the manifest version. Bounded by `timeout`
/// so a hung unpack is killed instead of holding the upload forever.
/// `expect_version: None` skips the version check (model-level upload
/// reads the version from the manifest afterwards instead).
///
/// # Errors
///
/// Returns [`AppError::Internal`] when the subprocess cannot be spawned,
/// its wait fails, or it exceeds `timeout` (killed and reaped).
pub async fn run_unpack(
    interpreter: &str,
    tmp_file: &std::path::Path,
    dest_root: &std::path::Path,
    expect_version: Option<&str>,
    timeout: std::time::Duration,
) -> Result<std::process::Output, AppError> {
    let mut cmd = tokio::process::Command::new(interpreter);
    cmd.args([
        "-m",
        "lite_server",
        "unpack",
        tmp_file.to_str().unwrap_or(""),
        "--to",
        dest_root.to_str().unwrap_or(""),
        "--flat",
    ]);
    if let Some(v) = expect_version {
        cmd.args(["--expect-version", v]);
    }
    // kill_on_drop: a dropped Child (e.g. future cancellation of the
    // caller) must not orphan the python subprocess. The explicit
    // kill+reap in wait_child_bounded's timeout path is unaffected.
    cmd.kill_on_drop(true);
    let mut child = cmd
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| AppError::Internal(format!("failed to run python unpack: {}", e)))?;
    wait_child_bounded(&mut child, timeout, "artifact unpack").await
}

/// Move a staged version directory into place with swap semantics:
/// the existing target is renamed aside (dot-prefixed, invisible to the
/// scanner) and removed after the new directory lands; a failed rename
/// rolls the old directory back.
async fn swap_dir_into(src: &std::path::Path, dst: &std::path::Path) -> Result<(), AppError> {
    if dst.exists() {
        let backup = dst.with_file_name(format!(
            ".{}.old-{}",
            dst.file_name().unwrap_or_default().to_string_lossy(),
            uuid::Uuid::new_v4()
        ));
        tokio::fs::rename(dst, &backup)
            .await
            .map_err(AppError::Io)?;
        match tokio::fs::rename(src, dst).await {
            Ok(()) => {
                let _ = tokio::fs::remove_dir_all(&backup).await;
                Ok(())
            }
            Err(e) => {
                // Rollback: restore the previous version directory.
                let _ = tokio::fs::rename(&backup, dst).await;
                Err(AppError::Io(e))
            }
        }
    } else {
        tokio::fs::rename(src, dst).await.map_err(AppError::Io)
    }
}

/// Root files an artifact (or a raw upload) may stage at the staging root.
/// `.lma` archives are the upload source itself, which `commit_staging`
/// skips; they are allowed by suffix instead of by name.
const STAGING_ROOT_FILES: &[&str] = &[
    "manifest.json",
    "requirements.txt",
    "README.md",
    "readme.md",
];

/// Reject staged content that does not match the artifact layout contract.
///
/// Top-level directories must be the expected version, bare or `v`-prefixed;
/// top-level files must be a known model-root file or the staged `.lma`.
///
/// The Python unpacker confines manifest paths to this layout, but
/// `commit_staging` moves every top-level directory into the model
/// repository with swap semantics. Without this check, a manifest naming a
/// sibling version (or a raw file staged under one) could replace it without
/// `force`. This is defense in depth on the core side of the boundary.
///
/// # Errors
///
/// Returns [`AppError::Validation`] naming the first offending entry, or
/// [`AppError::Io`] when the staging directory cannot be read.
pub fn validate_staging_layout(
    staging: &std::path::Path,
    expected_version: &str,
) -> Result<(), AppError> {
    let prefixed = format!("v{expected_version}");
    for entry in std::fs::read_dir(staging).map_err(AppError::Io)? {
        let entry = entry.map_err(AppError::Io)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let file_type = entry.file_type().map_err(AppError::Io)?;
        let allowed = if file_type.is_dir() {
            // Both spellings are legitimate: artifact content uses the
            // manifest's normalized version dir, while a mixed raw upload
            // may have staged its files under the raw URL spelling.
            name == expected_version || name == prefixed
        } else {
            STAGING_ROOT_FILES.contains(&name.as_str()) || name.ends_with(".lma")
        };
        if !allowed {
            let kind = if file_type.is_dir() {
                "directory"
            } else {
                "file"
            };
            return Err(AppError::Validation(format!(
                "artifact layout mismatch: unexpected {kind} '{name}' in upload staging \
                 (expected the version directory '{expected_version}' or '{prefixed}', \
                 a model-root file, or the .lma artifact)"
            )));
        }
    }
    Ok(())
}

/// Move all staged content into the model directory: directories become
/// version dirs (swap semantics), files (manifest.json, requirements.txt)
/// overwrite their model-root counterparts.
///
/// # Errors
///
/// Returns [`AppError::Io`] when creating the model root, reading the
/// staging directory, or any rename/remove fails.
pub async fn commit_staging(
    repo_path: &std::path::Path,
    model_name: &str,
    staging: &std::path::Path,
) -> Result<(), AppError> {
    let model_root = repo_path.join(model_name);
    tokio::fs::create_dir_all(&model_root)
        .await
        .map_err(AppError::Io)?;

    let mut entries = tokio::fs::read_dir(staging).await.map_err(AppError::Io)?;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let src = entry.path();
        if src.is_dir() {
            let dst = model_root.join(entry.file_name());
            swap_dir_into(&src, &dst).await?;
        } else {
            // The staged upload artifact itself is not model content — it
            // is retained into .artifacts/ separately after the
            // commit, and the staging guard removes what remains.
            if entry.file_name().to_string_lossy().ends_with(".lma") {
                continue;
            }
            let dst = model_root.join(entry.file_name());
            // Overwrite semantics: rename replaces atomically on Unix but
            // fails if the destination exists on Windows.
            if dst.exists() {
                tokio::fs::remove_file(&dst).await.map_err(AppError::Io)?;
            }
            tokio::fs::rename(&src, &dst).await.map_err(AppError::Io)?;
        }
    }
    Ok(())
}

/// Removes the staging directory on drop. Drop cannot await, so the
/// removal is spawned; a crashed process leaves the residue for startup
/// cleanup — invisible to scanner/index via the dot-directory skip.
pub struct StagingGuard(pub std::path::PathBuf);

impl Drop for StagingGuard {
    fn drop(&mut self) {
        let path = self.0.clone();
        crate::task_scope::spawn_observed("staging-cleanup", async move {
            let _ = tokio::fs::remove_dir_all(&path).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access_control::AccessControl;
    use crate::callback::{CallbackRunner, Protocol};
    use crate::config::{CliOverrides, Config};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "lite-server-upload-layout-test-{tag}-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn touch(path: &Path) {
        std::fs::write(path, b"x").unwrap();
    }

    #[test]
    fn validate_staging_layout_rejects_foreign_version_dir() {
        let dir = TempDir::new("foreign");
        std::fs::create_dir(dir.path().join("2")).unwrap();

        let err = validate_staging_layout(dir.path(), "1").unwrap_err();
        match err {
            AppError::Validation(msg) => assert!(msg.contains("'2'"), "message: {msg}"),
            other => panic!("expected validation error, got {other:?}"),
        }
    }

    #[test]
    fn validate_staging_layout_rejects_foreign_v_prefixed_dir() {
        let dir = TempDir::new("foreign-v");
        std::fs::create_dir(dir.path().join("v2")).unwrap();

        let err = validate_staging_layout(dir.path(), "1").unwrap_err();
        assert!(matches!(err, AppError::Validation(ref msg) if msg.contains("'v2'")));
    }

    #[test]
    fn validate_staging_layout_accepts_bare_and_v_prefixed_expected_dir() {
        let dir = TempDir::new("expected");
        std::fs::create_dir(dir.path().join("1")).unwrap();
        std::fs::create_dir(dir.path().join("v1")).unwrap();

        assert!(validate_staging_layout(dir.path(), "1").is_ok());
    }

    #[test]
    fn validate_staging_layout_accepts_whitelisted_root_files_and_lma() {
        let dir = TempDir::new("root-files");
        for name in [
            "manifest.json",
            "requirements.txt",
            "README.md",
            "readme.md",
        ] {
            touch(&dir.path().join(name));
        }
        touch(&dir.path().join("model_v1.lma"));

        assert!(validate_staging_layout(dir.path(), "1").is_ok());
    }

    #[test]
    fn validate_staging_layout_rejects_arbitrary_root_file() {
        let dir = TempDir::new("evil-root");
        touch(&dir.path().join("evil_root.py"));

        let err = validate_staging_layout(dir.path(), "1").unwrap_err();
        match err {
            AppError::Validation(msg) => {
                assert!(msg.contains("'evil_root.py'"), "message: {msg}")
            }
            other => panic!("expected validation error, got {other:?}"),
        }
    }

    /// While a (model, version) lock is held, lookups must reuse the same
    /// allocation; after release a fresh one replaces the dead Weak.
    #[tokio::test]
    async fn version_op_lock_shares_arc_then_replaces_after_release() {
        let locks = VersionOpLocks::new();
        let first = version_op_lock_in(&locks, "m", "1");
        let guard = first.clone().lock_owned().await;
        let while_held = version_op_lock_in(&locks, "m", "1");
        assert!(Arc::ptr_eq(&first, &while_held));

        let weak_before = Arc::downgrade(&first);
        drop(while_held);
        drop(first);
        drop(guard);
        assert!(weak_before.upgrade().is_none());

        let fresh = version_op_lock_in(&locks, "m", "1");
        let stored = locks
            .get(&("m".to_string(), "1".to_string()))
            .and_then(|weak| weak.upgrade())
            .expect("the fresh lock must be installed in the map");
        assert!(Arc::ptr_eq(&fresh, &stored));
    }

    /// Concurrent callers of the same key share one lock even while it is
    /// already held.
    #[tokio::test]
    async fn version_op_lock_concurrent_callers_share_one_arc() {
        let locks = Arc::new(VersionOpLocks::new());
        let first = version_op_lock_in(&locks, "m", "1");
        let guard = first.clone().lock_owned().await;

        let locks2 = locks.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let waiter = tokio::spawn(async move {
            let lock = version_op_lock_in(&locks2, "m", "1");
            tx.send(Arc::as_ptr(&lock) as usize).unwrap();
            let _guard = lock.lock_owned().await;
        });

        let waited = rx.await.unwrap();
        assert_eq!(waited, Arc::as_ptr(&first) as usize);
        assert!(!waiter.is_finished());
        drop(guard);
        waiter.await.unwrap();
    }

    /// A sweep triggered by many released model locks keeps a live one.
    #[test]
    fn model_op_lock_prune_keeps_held_entry() {
        let locks = ModelOpLocks::new();
        let held = model_op_lock_in(&locks, "held");
        for i in 0..(OP_LOCK_PRUNE_THRESHOLD * 2) {
            drop(model_op_lock_in(&locks, &format!("dead{i}")));
        }
        let len = locks.len();
        assert!(
            len <= OP_LOCK_PRUNE_THRESHOLD,
            "released model op locks accumulated: {len} entries"
        );
        let again = model_op_lock_in(&locks, "held");
        assert!(Arc::ptr_eq(&held, &again));
    }

    /// Historical (model, version) uploads/deletes must not accumulate lock
    /// entries once their critical sections ended.
    #[tokio::test]
    async fn version_op_locks_do_not_grow_with_released_history() {
        let model = format!("prune-version-{}", uuid::Uuid::new_v4());
        for i in 0..(OP_LOCK_PRUNE_THRESHOLD * 3) {
            drop(version_op_lock(&model, &i.to_string()).await);
            drop(model_op_lock(&format!("{model}-{i}")));
        }
        let len = version_op_locks().len();
        assert!(
            len <= OP_LOCK_PRUNE_THRESHOLD * 2,
            "released version op locks accumulated: {len} entries"
        );
    }

    fn use_case(repo: PathBuf) -> AdminUseCase {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo.clone(),
            queue,
            "warn".to_string(),
            callback_runner.clone(),
        ));
        AdminUseCase::new(
            registry,
            worker_manager,
            Config::default(),
            repo,
            CliOverrides::default(),
            Arc::new(AtomicBool::new(false)),
            callback_runner,
        )
    }

    /// A delete of the same version must not run while the upload's auto-load
    /// is still in flight. Before the fix, `finalize_upload` released the
    /// per-version lock before auto-loading, so the delete saw the version as
    /// unloaded, removed its directory, and reported success while the
    /// auto-load went on to load from a deleted directory.
    ///
    /// The upload is parked inside `auto_load_uploaded` (via the test gate)
    /// with the version lock in whatever scope the implementation gives it;
    /// the delete is then started and must remain blocked for the duration of
    /// the gate. An invalid `config.yaml` makes the load fail without spawning
    /// a worker, so the lock is still held across a real failure path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_version_cannot_interleave_with_upload_auto_load() {
        let repo = TempDir::new("auto-load-race");
        let staging = TempDir::new("auto-load-race-staging");
        let model = format!("race-model-{}", uuid::Uuid::new_v4());
        let version = "1";

        // Raw (non-.lma) version upload: commit_staging moves `staging/1/`
        // into `repo/<model>/1/`.
        let staged_dir = staging.path().join(version);
        std::fs::create_dir_all(&staged_dir).unwrap();
        let model_file = staged_dir.join("model.py");
        std::fs::write(&model_file, b"x = 1").unwrap();
        std::fs::write(
            staged_dir.join("config.yaml"),
            b"model_paths: [unterminated\n",
        )
        .unwrap();

        let gate = super::test_hooks::install_auto_load_gate(&model);
        let uc = use_case(repo.path().to_path_buf());
        let staged = vec![StagedUploadFile {
            name: "model.py".to_string(),
            path: model_file,
            is_lma: false,
        }];

        let upload = tokio::spawn({
            let uc = uc.clone();
            let staging = staging.path().to_path_buf();
            let model = model.clone();
            async move {
                uc.finalize_upload(&model, &staging, &staged, Some(version), true, false)
                    .await
            }
        });

        // The version is committed and auto-load has been reached while the
        // per-version lock is (once fixed) still held.
        gate.entered.notified().await;

        let delete = tokio::spawn({
            let uc = uc.clone();
            let model = model.clone();
            async move {
                uc.delete_version(
                    &AccessControl::default(),
                    None,
                    Protocol::Http,
                    &model,
                    version,
                    true,
                )
                .await
            }
        });

        // The delete must stay blocked on the version lock for the whole time
        // the auto-load is parked.
        let completed_while_loading = tokio::time::timeout(Duration::from_millis(500), async {
            while !delete.is_finished() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .is_ok();
        assert!(
            !completed_while_loading,
            "delete_version ran to completion while the upload auto-load was in flight; \
             the per-version lock must be held across auto_load_uploaded"
        );

        gate.release.notify_one();

        let outcome = upload.await.unwrap().unwrap();
        assert!(
            outcome.load_error.is_some(),
            "the invalid config.yaml must surface a load error"
        );
        delete.await.unwrap().unwrap();
        assert!(
            !repo.path().join(&model).join(version).exists(),
            "delete_version must remove the version after the auto-load finishes"
        );
    }
}
