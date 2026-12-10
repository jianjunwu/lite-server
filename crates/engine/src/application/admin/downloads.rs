//! Download resolution and file listing shared by the HTTP and gRPC adapters:
//! single-file/artifact passthrough, on-the-fly packing, and version directory
//! listings.

use super::uploads::wait_child_bounded;
use super::AdminUseCase;
use crate::error::AppError;

/// Removes the pack temp dir once the response body stream is dropped
/// (completion or client abort) — the .lma file lives inside it, so
/// removal must wait for the stream's end. Pre-response failure paths
/// clean the dir directly instead.
pub struct DownloadCleanup(pub std::path::PathBuf);

impl Drop for DownloadCleanup {
    fn drop(&mut self) {
        let path = self.0.clone();
        crate::task_scope::spawn_observed("download-cleanup", async move {
            let _ = tokio::fs::remove_dir_all(&path).await;
        });
    }
}

/// Shared download resolution (HTTP versioned/model-level endpoints + the
/// gRPC DownloadModel RPC). Resolves the file to stream: a single named
/// file, or the whole version as one .lma — original artifact passthrough
/// first, else a fresh pack into a temp dir whose cleanup guard
/// rides along (dropped when the consumer finishes streaming).
pub struct DownloadSource {
    pub path: std::path::PathBuf,
    pub size: u64,
    /// ETag for If-Range resume validation — the content hash of a
    /// representation whose bytes are stable (a single file, a retained
    /// artifact). None when the bytes are NOT stable: the repacked temp .lma
    /// gets a fresh `created_at` from the packer on every request, so
    /// identical model content packs to different bytes and no validator can
    /// be honoured. Such a source advertises neither ETag nor Accept-Ranges
    /// (and serves no range) so a client cannot splice two representations.
    pub etag: Option<String>,
    /// Content-disposition file name.
    pub file_name: String,
    pub content_type: &'static str,
    /// Audit detail suffix ("file=...", "full", "full (original artifact)").
    pub audit_detail: String,
    /// Pack temp-dir cleanup — None for retained files (single file and
    /// artifact passthrough are not temp).
    pub cleanup: Option<DownloadCleanup>,
}

impl AdminUseCase {
    /// Resolve what a download request serves: a validated single file, the
    /// original artifact, or a freshly packed `.lma` of the version
    /// directory.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the version directory or
    /// named file does not exist, [`AppError::Validation`] for a bad
    /// `file` name or a traversal attempt, [`AppError::Io`] /
    /// [`AppError::Internal`] on metadata or hashing failures, and any
    /// pack-subprocess error from [`run_pack`].
    pub async fn resolve_download_source(
        &self,
        model_name: &str,
        version: &str,
        file: Option<&str>,
    ) -> Result<DownloadSource, AppError> {
        self.resolve_download_source_in(model_name, version, file, &std::env::temp_dir())
            .await
    }

    /// [`Self::resolve_download_source`] with an explicit temp root for the
    /// on-the-fly pack dir, so tests can assert cleanup inside an isolated
    /// directory instead of scanning the shared system temp.
    async fn resolve_download_source_in(
        &self,
        model_name: &str,
        version: &str,
        file: Option<&str>,
        temp_root: &std::path::Path,
    ) -> Result<DownloadSource, AppError> {
        let model_dir = crate::validation::resolve_model_dir(&self.repo_path, model_name, version)?;

        if !model_dir.exists() {
            Err(AppError::ModelNotFound(format!(
                "{} version {} not found",
                model_name, version
            )))?;
        }

        // Single file download
        if let Some(file_name) = file {
            // Validate file name doesn't contain path separators
            if file_name.contains("..") || file_name.contains('/') || file_name.contains('\\') {
                Err(AppError::Validation("invalid file name".to_string()))?;
            }
            let file_path = model_dir.join(file_name);
            // A directory is not a downloadable file — 400, not the raw
            // Io 500 the read path would produce. A missing file is a 404.
            if file_path.is_dir() {
                Err(AppError::Validation(format!(
                    "{} is a directory; ?file= must name a single file",
                    file_name
                )))?;
            }
            if !file_path.exists() {
                Err(AppError::ModelNotFound(format!(
                    "file {} not found in {} version {}",
                    file_name, model_name, version
                )))?;
            }
            // Ensure resolved path is inside model_dir
            let canonical_file = file_path.canonicalize().map_err(AppError::Io)?;
            let canonical_dir = model_dir.canonicalize().map_err(AppError::Io)?;
            if !canonical_file.starts_with(&canonical_dir) {
                Err(AppError::Validation("path traversal rejected".to_string()))?;
            }

            let md = tokio::fs::metadata(&canonical_file)
                .await
                .map_err(AppError::Io)?;
            let size = md.len();
            let content_type = if file_name.ends_with(".py")
                || file_name.ends_with(".yaml")
                || file_name.ends_with(".yml")
                || file_name.ends_with(".json")
                || file_name.ends_with(".txt")
                || file_name.ends_with(".md")
            {
                "text/plain; charset=utf-8"
            } else {
                "application/octet-stream"
            };
            let etag = Some(content_hash(&canonical_file).await?);
            return Ok(DownloadSource {
                path: canonical_file,
                size,
                etag,
                file_name: file_name.to_string(),
                content_type,
                audit_detail: format!("file={}", file_name),
                cleanup: None,
            });
        }

        // Full directory download as .lma.

        // Serve the original artifact when one exists — byte-identical
        // to what was uploaded/placed (author signature preserved) and free
        // (no repack). The artifact is the record of truth; drift between it
        // and the disk tree is surfaced by the drift report.
        let artifact_name = format!("{}_v{}.lma", model_name, version);
        for dir in [
            self.repo_path.to_path_buf(),
            self.repo_path.join(".artifacts"),
        ] {
            let candidate = dir.join(&artifact_name);
            if candidate.is_file() {
                let md = tokio::fs::metadata(&candidate)
                    .await
                    .map_err(AppError::Io)?;
                let etag = Some(content_hash(&candidate).await?);
                return Ok(DownloadSource {
                    path: candidate,
                    size: md.len(),
                    etag,
                    file_name: artifact_name,
                    content_type: "application/octet-stream",
                    audit_detail: "full (original artifact)".to_string(),
                    cleanup: None,
                });
            }
        }

        let tmp_dir = temp_root.join(format!("lite-server-download-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&tmp_dir)
            .await
            .map_err(AppError::Io)?;
        // The cleanup guard is armed at creation — every early return
        // below (semaphore timeout, pack failure, missing artifact, I/O error)
        // removes the dir; the success path hands it to the stream consumer.
        let cleanup = DownloadCleanup(tmp_dir.clone());

        // Bound concurrent pack/unpack subprocesses — and bound this one
        // in time.
        let pack_timeout =
            std::time::Duration::from_secs_f32(self.config.tunables.unpack_timeout_secs);
        let _permit = super::uploads::acquire_file_op_permit(pack_timeout).await?;
        let output = run_pack(
            &crate::worker::interpreter::resolve_python_interpreter(),
            &model_dir,
            version,
            &tmp_dir,
            pack_timeout,
        )
        .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            Err(AppError::Internal(format!(
                "pack failed: {}",
                stderr.trim()
            )))?;
        }

        // Find the generated .lma file
        let mut lma_file = None;
        let mut entries = tokio::fs::read_dir(&tmp_dir).await.map_err(AppError::Io)?;
        while let Ok(Some(entry)) = entries.next_entry().await {
            if entry
                .path()
                .extension()
                .map(|e| e == "lma")
                .unwrap_or(false)
            {
                lma_file = Some(entry.path());
                break;
            }
        }

        let Some(lma_path) = lma_file else {
            return Err(AppError::Internal("pack produced no .lma file".to_string()))?;
        };

        let md = tokio::fs::metadata(&lma_path).await.map_err(AppError::Io)?;
        let size = md.len();
        let artifact_name = lma_path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();

        Ok(DownloadSource {
            path: lma_path,
            size,
            // No validator: this .lma was packed on the fly, and the packer
            // stamps `created_at` into the archive, so the same model content
            // yields different bytes — and hence a different hash — on every
            // request. Tagging it would let a resuming client splice two
            // different representations together.
            etag: None,
            file_name: artifact_name,
            content_type: "application/octet-stream",
            audit_detail: "full".to_string(),
            cleanup: Some(cleanup),
        })
    }
}

/// SHA-256 (hex) of a file's content — the ETag input for the download
/// representations whose bytes are stable under the path (a single file, a
/// retained artifact), so a matching `If-Range` really does mean the client's
/// prefix belongs to this representation. The on-the-fly repacked `.lma` has no
/// such claim and is served without a validator (see `DownloadSource::etag`).
///
/// Runs on the blocking pool. The cost is a full read per request, and that is
/// DELIBERATE — do not add a metadata-keyed memo here. It was tried and the
/// existing test caught it: two different files of equal length written
/// back-to-back received the same mtime, so a cache keyed on
/// (path, size, mtime) returned the first file's hash for the second, i.e. two
/// representations sharing one validator — exactly the `If-Range` splice this
/// content hash exists to prevent. Filesystem timestamp granularity is coarser
/// than the write interval, so that false hit is easy to produce, and a
/// metadata-keyed cache re-imports the very assumption the content hash
/// removed. If this read ever needs to become cheap, the fix is to ETag from a
/// digest the server already RECORDED at upload time, not to re-derive identity
/// from metadata.
async fn content_hash(path: &std::path::Path) -> Result<String, AppError> {
    use sha2::{Digest, Sha256};
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || -> std::io::Result<String> {
        use std::io::Read;
        let mut file = std::fs::File::open(&path)?;
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(format!("{:x}", hasher.finalize()))
    })
    .await
    .map_err(|e| AppError::Internal(format!("etag hashing task failed: {e}")))?
    .map_err(AppError::Io)
}

/// Run the Python pack CLI bounded by `timeout` (the download
/// counterpart of run_unpack).
///
/// # Errors
///
/// Returns [`AppError::Internal`] when the subprocess cannot be spawned,
/// its wait fails, or it exceeds `timeout` (killed and reaped).
pub async fn run_pack(
    interpreter: &str,
    model_dir: &std::path::Path,
    version: &str,
    output_dir: &std::path::Path,
    timeout: std::time::Duration,
) -> Result<std::process::Output, AppError> {
    let mut child = tokio::process::Command::new(interpreter)
        .args([
            "-m",
            "lite_server",
            "pack",
            model_dir.to_str().unwrap_or(""),
            "--version",
            version,
            "--output",
            output_dir.to_str().unwrap_or(""),
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        // kill_on_drop: a dropped Child must not orphan the python
        // subprocess (see run_unpack).
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| AppError::Internal(format!("failed to run python pack: {}", e)))?;
    wait_child_bounded(&mut child, timeout, "artifact pack").await
}

/// A model-directory entry (HTTP handler + gRPC ListFiles RPC).
pub struct FileEntryInfo {
    pub name: String,
    pub size: u64,
    pub modified: Option<u64>,
    pub is_dir: bool,
}

impl AdminUseCase {
    /// Shared list-files core — validated directory listing of one version.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] for an invalid model/version name,
    /// [`AppError::ModelNotFound`] when the version directory does not
    /// exist, and [`AppError::Io`] on read-dir or metadata failures.
    pub async fn list_files(
        &self,
        model_name: &str,
        version: &str,
    ) -> Result<Vec<FileEntryInfo>, AppError> {
        crate::validation::model_id(model_name)?;
        crate::validation::version_id(version)?;

        let model_dir = crate::validation::resolve_model_dir(&self.repo_path, model_name, version)?;

        if !model_dir.exists() {
            Err(AppError::ModelNotFound(format!(
                "{} version {} not found",
                model_name, version
            )))?;
        }

        let mut files = Vec::new();
        let mut entries = tokio::fs::read_dir(&model_dir)
            .await
            .map_err(AppError::Io)?;

        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            let metadata = entry.metadata().await.ok();
            let size = metadata.as_ref().map(|m| m.len()).unwrap_or(0);
            let modified = metadata
                .as_ref()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs());

            files.push(FileEntryInfo {
                name,
                size,
                modified,
                is_dir: path.is_dir(),
            });
        }

        Ok(files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::admin::acquire_file_op_permit;
    use crate::callback::CallbackRunner;
    use crate::config::{CliOverrides, Config};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "lite-server-download-test-{tag}-{}-{}",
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

    fn use_case(repo: &Path, config: Config) -> AdminUseCase {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo.to_path_buf(),
            queue,
            "warn".to_string(),
            callback_runner.clone(),
        ));
        AdminUseCase::new(
            registry,
            worker_manager,
            config,
            repo.to_path_buf(),
            CliOverrides::default(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            callback_runner,
        )
    }

    fn pack_dirs(root: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(root)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("lite-server-download-"))
            })
            .collect()
    }

    /// Exhausting the global file-op semaphore rejects the download after the
    /// pack temp dir was created; the cleanup guard must still remove it.
    #[tokio::test]
    #[serial_test::serial(file_op_sem)]
    async fn semaphore_timeout_cleans_pack_temp_dir() {
        let tmp = TempDir::new("sem-timeout");
        let repo = tmp.path().join("repo");
        let temp_root = tmp.path().join("temp");
        std::fs::create_dir_all(repo.join("mymodel").join("1")).unwrap();
        std::fs::create_dir_all(&temp_root).unwrap();
        std::fs::write(
            repo.join("mymodel").join("1").join("model.py"),
            "def predict(x): return x\n",
        )
        .unwrap();

        let mut config = Config::default();
        config.tunables.unpack_timeout_secs = 0.05;
        let uc = use_case(&repo, config);

        // Hold all four permits so the acquire times out before spawning pack.
        let permits = [
            acquire_file_op_permit(std::time::Duration::from_secs(120))
                .await
                .expect("p1"),
            acquire_file_op_permit(std::time::Duration::from_secs(120))
                .await
                .expect("p2"),
            acquire_file_op_permit(std::time::Duration::from_secs(120))
                .await
                .expect("p3"),
            acquire_file_op_permit(std::time::Duration::from_secs(120))
                .await
                .expect("p4"),
        ];
        let err = uc
            .resolve_download_source_in("mymodel", "1", None, &temp_root)
            .await
            .map(|_| ())
            .expect_err("exhausted semaphore must reject the download");
        drop(permits);
        assert!(
            matches!(err, AppError::Internal(ref msg) if msg.contains("capacity exhausted")),
            "unexpected error: {err}"
        );

        // DownloadCleanup spawns removal on drop; poll briefly.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while !pack_dirs(&temp_root).is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "semaphore-timeout rejection leaked temp dirs: {:?}",
                pack_dirs(&temp_root)
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
}
