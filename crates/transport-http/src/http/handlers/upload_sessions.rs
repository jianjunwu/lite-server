//! Resumable chunked upload sessions (>1GiB model files).
//!
//! A session stages chunks under `{repo}/.tmp-upload-{sid}/` — the same
//! staging prefix as the multipart upload, so startup tmp cleanup
//! covers crash residue. Chunks land atomically (body streams to a unique
//! `{ci}.{uuid}.part` outside the session lock, then a lock-guarded rename), the
//! received-set is rebuilt by scanning the chunk dir (never in-memory
//! state), so a session survives client refreshes AND server restarts.
//! `complete` concatenates chunks in order, verifies size/sha256, then
//! hands the standard staged layout to `finalize_upload` — validation,
//! zip-bomb caps, swap commit, artifact retention and auto-load are all
//! inherited from the multipart path.

use super::files::{StagedUploadFile, UploadQuery};
use super::{ApiError, ApiJson, ApiQuery, AppError, AppState};
use crate::http::context::HttpContext;
use axum::{
    body::Body,
    extract::{Path, State},
    response::Json,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Digest;
use std::sync::Arc;
use tracing::{info, warn};

/// Fixed chunk size — server-side constant so the received-bitmap semantics
/// stay trivial (clients learn it from the init response).
pub const CHUNK_SIZE: u64 = 16 * 1024 * 1024;

/// Chunk size recorded into new sessions. Tests shrink it so multi-chunk
/// flows exercise on kilobytes, not megs — handlers always honor the value
/// in session.json, never this constant directly.
fn default_chunk_size() -> u64 {
    #[cfg(test)]
    {
        64
    }
    #[cfg(not(test))]
    {
        CHUNK_SIZE
    }
}

/// Bound on files per session and on concurrent sessions per model/version
/// (abuse guards; the v1 rule is "reject, clean up first").
const MAX_SESSION_FILES: usize = 1024;
const MAX_ACTIVE_SESSIONS: usize = 8;

/// Insertion-count threshold that triggers a sweep of dead (no-strong-ref)
/// per-session lock entries. Reaching it prunes released sessions; a lock
/// still held by an in-flight PUT/complete/DELETE is always retained.
const COMPLETE_LOCK_PRUNE_THRESHOLD: usize = 256;

// ===== Session meta (persisted as session.json in the staging dir) =====

#[derive(Serialize, Deserialize, Clone, PartialEq)]
struct SessionFile {
    name: String,
    size: u64,
    sha256: Option<String>,
    is_lma: bool,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
enum SessionState {
    Uploading,
    Completing,
    /// Terminal state, persisted just before the staging dir is removed
    /// after a successful complete — a failed removal must not leave the
    /// session wedged in `Completing` (every further PUT/complete would
    /// 409 until the reaper sweeps the dir).
    Completed,
}

#[derive(Serialize, Deserialize, Clone)]
struct SessionMeta {
    model: String,
    version: String,
    chunk_size: u64,
    files: Vec<SessionFile>,
    state: SessionState,
}

#[derive(Deserialize)]
pub struct InitFile {
    name: String,
    size: u64,
    sha256: Option<String>,
}

#[derive(Deserialize)]
pub struct InitRequest {
    files: Vec<InitFile>,
}

// ===== Path / meta helpers =====

fn staging_dir(repo: &std::path::Path, sid: &str) -> Result<std::path::PathBuf, AppError> {
    // The sid becomes a directory name — only accept real uuids.
    let _ = uuid::Uuid::parse_str(sid)
        .map_err(|_| AppError::Validation("invalid session id".to_string()))?;
    Ok(repo.join(format!(".tmp-upload-{}", sid)))
}

fn chunks_dir(staging: &std::path::Path, file_index: usize) -> std::path::PathBuf {
    staging.join(".chunks").join(file_index.to_string())
}

fn meta_path(staging: &std::path::Path) -> std::path::PathBuf {
    staging.join("session.json")
}

async fn read_meta(staging: &std::path::Path) -> Result<SessionMeta, AppError> {
    let raw = tokio::fs::read_to_string(meta_path(staging))
        .await
        .map_err(|_| AppError::ModelNotFound("upload session not found".to_string()))?;
    serde_json::from_str(&raw)
        .map_err(|_| AppError::Internal("corrupt upload session meta".to_string()))
}

async fn write_meta(staging: &std::path::Path, meta: &SessionMeta) -> Result<(), AppError> {
    let raw = serde_json::to_string(meta).map_err(AppError::Serialization)?;
    let tmp = staging.join("session.json.tmp");
    tokio::fs::write(&tmp, raw).await.map_err(AppError::Io)?;
    tokio::fs::rename(&tmp, meta_path(staging))
        .await
        .map_err(AppError::Io)
}

/// Keep the staging dir "alive" for startup tmp cleanup: the sweep judges
/// staleness by mtime, and writing into `.chunks/` subdirs does not refresh
/// the top-level dir, so every chunk PUT touches session.json instead.
async fn touch_meta(staging: &std::path::Path) {
    // std File::set_modified (tokio's File lacks it on this version); the
    // syscall is trivially fast, no spawn_blocking needed.
    if let Ok(file) = std::fs::File::open(meta_path(staging)) {
        let _ = file.set_modified(std::time::SystemTime::now());
    }
}

/// Expected chunk count for a declared file size.
fn expected_chunks(size: u64, chunk_size: u64) -> u64 {
    size.div_ceil(chunk_size)
}

/// The received chunk set of one file, rebuilt from disk (restart-safe).
async fn scan_received(staging: &std::path::Path, file_index: usize) -> Vec<u64> {
    let mut received = Vec::new();
    let dir = chunks_dir(staging, file_index);
    if let Ok(mut entries) = tokio::fs::read_dir(&dir).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            // Only final names count — a leftover `.part` is a crashed write.
            if let Ok(index) = name.parse::<u64>() {
                received.push(index);
            }
        }
    }
    received.sort_unstable();
    received
}

/// Multipart-parity filename rule: strip any path components, reject
/// empty and dot-prefixed names.
fn sanitize_upload_name(name: &str) -> Result<String, AppError> {
    let safe = std::path::Path::new(name)
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_string();
    if safe.is_empty() || safe.starts_with('.') {
        Err(AppError::Validation(format!(
            "invalid upload file name: {}",
            name
        )))?;
    }
    Ok(safe)
}

/// Load + cross-check a session against the URL's model/version.
async fn load_session(
    state: &AppState,
    model: &str,
    version: &str,
    sid: &str,
) -> Result<(std::path::PathBuf, SessionMeta), AppError> {
    let staging = staging_dir(&state.repo_path, sid)?;
    let meta = read_meta(&staging).await?;
    if meta.model != model || meta.version != version {
        Err(AppError::ModelNotFound(
            "upload session not found".to_string(),
        ))?;
    }
    Ok((staging, meta))
}

/// Per-staging-dir mutex serializing `complete` calls for one session
/// (the loser sees state != uploading → 409), and the delete handler
/// against an in-flight complete. Values are `Weak`, so sessions that reached
/// a terminal state do not pin their mutex; released entries are swept once
/// the map crosses `COMPLETE_LOCK_PRUNE_THRESHOLD`.
type CompleteLocks = dashmap::DashMap<std::path::PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>;

fn complete_locks() -> &'static CompleteLocks {
    static LOCKS: std::sync::OnceLock<CompleteLocks> = std::sync::OnceLock::new();
    LOCKS.get_or_init(dashmap::DashMap::new)
}

/// Acquire (creating on first use) the per-session mutex. Upgrade and
/// install both happen under the entry's shard lock, so a newcomer can never
/// get a fresh `Arc` while another request still holds the old one — which is
/// why no explicit removal is needed on completion. `staging` must name the
/// same session path for the lifetime of both critical sections.
fn complete_lock(staging: &std::path::Path) -> Arc<tokio::sync::Mutex<()>> {
    let locks = complete_locks();
    if locks.len() >= COMPLETE_LOCK_PRUNE_THRESHOLD {
        locks.retain(|_, weak| weak.strong_count() > 0);
    }
    let mut slot = locks.entry(staging.to_path_buf()).or_default();
    if let Some(lock) = slot.upgrade() {
        return lock;
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    *slot = Arc::downgrade(&lock);
    lock
}

// ===== Handlers =====

/// POST .../upload-sessions — declare the file set, get a session id.
///
/// # Errors
/// Returns `AppError::Validation` for an invalid model name/version, an
/// empty or oversized file list, or an invalid file name;
/// `AppError::InvalidRequestBody` when more than one `.lma` is declared;
/// `AppError::PayloadTooLarge` when the declared total exceeds the upload
/// cap; `AppError::Conflict` when too many active sessions exist for the
/// version; or `AppError::Io` on staging failures.
pub async fn create_upload_session(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    ApiJson(body): ApiJson<InitRequest>,
) -> Result<(axum::http::StatusCode, Json<Value>), ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;

    if body.files.is_empty() || body.files.len() > MAX_SESSION_FILES {
        Err(AppError::Validation(format!(
            "a session declares 1..={} files",
            MAX_SESSION_FILES
        )))?;
    }

    let mut files = Vec::with_capacity(body.files.len());
    let mut total: u64 = 0;
    for f in &body.files {
        let safe = sanitize_upload_name(&f.name)?;
        let is_lma = safe.ends_with(".lma");
        // Multipart parity: a version upload accepts a single .lma artifact.
        if is_lma && files.iter().any(|e: &SessionFile| e.is_lma) {
            Err(AppError::InvalidRequestBody(
                "a version upload accepts a single .lma artifact".to_string(),
            ))?;
        }
        total = total.saturating_add(f.size);
        files.push(SessionFile {
            name: safe,
            size: f.size,
            sha256: f.sha256.clone(),
            is_lma,
        });
    }
    // Reject at declaration time — the cap gates compressed upload bytes —
    // not after the bytes already landed.
    if let Some(max) = state.config.server.max_upload_bytes {
        if total > max {
            Err(AppError::PayloadTooLarge {
                max_size: max as usize,
                actual_size: Some(total),
            })?;
        }
    }

    // Bound concurrent sessions per model/version: leftovers are resumable
    // state, not garbage, so a client starting fresh must DELETE first.
    let mut active = 0usize;
    if let Ok(mut entries) = tokio::fs::read_dir(&state.repo_path).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            if !name.starts_with(".tmp-upload-") {
                continue;
            }
            if let Ok(meta) = read_meta(&entry.path()).await {
                if meta.model == model_name && meta.version == version {
                    active += 1;
                }
            }
        }
    }
    if active >= MAX_ACTIVE_SESSIONS {
        Err(AppError::Conflict(format!(
            "too many active upload sessions for {}/{} (max {}); resume or delete one first",
            model_name, version, MAX_ACTIVE_SESSIONS
        )))?;
    }

    let sid = uuid::Uuid::new_v4().to_string();
    let staging = staging_dir(&state.repo_path, &sid)?;
    tokio::fs::create_dir_all(&staging)
        .await
        .map_err(AppError::Io)?;
    let meta = SessionMeta {
        model: model_name.clone(),
        version: version.clone(),
        chunk_size: default_chunk_size(),
        files,
        state: SessionState::Uploading,
    };
    write_meta(&staging, &meta).await?;

    Ok((
        axum::http::StatusCode::CREATED,
        Json(json!({
            "session_id": sid,
            "chunk_size": default_chunk_size(),
        })),
    ))
}

/// GET .../upload-sessions/{sid} — received bitmap for client resume.
///
/// # Errors
/// Returns `AppError::Validation` for an invalid model name/version, or
/// `AppError::ModelNotFound` when the session id is unknown or belongs to a
/// different model/version.
pub async fn get_upload_session(
    State(state): State<Arc<AppState>>,
    Path((model_name, version, sid)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    let (staging, meta) = load_session(&state, &model_name, &version, &sid).await?;

    let mut files = Vec::new();
    for (i, f) in meta.files.iter().enumerate() {
        let received = scan_received(&staging, i).await;
        let expected = expected_chunks(f.size, meta.chunk_size);
        files.push(json!({
            "name": f.name,
            "size": f.size,
            "received_chunks": received,
            "complete": received.len() as u64 == expected,
        }));
    }
    Ok(Json(json!({
        "session_id": sid,
        "chunk_size": meta.chunk_size,
        "state": match meta.state {
            SessionState::Uploading => "uploading",
            SessionState::Completing => "completing",
            SessionState::Completed => "completed",
        },
        "files": files,
    })))
}

/// PUT .../upload-sessions/{sid}/files/{fi}/chunks/{ci} — one chunk, raw
/// body. Idempotent: re-PUTting a chunk index overwrites it (client retry
/// after an ambiguous failure is always safe).
///
/// The body streams to a unique `{ci}.{uuid}.part` OUTSIDE the per-session
/// lock, so concurrent chunk PUTs (different chunks of the same session, the
/// feature's raison d'être) proceed in parallel and a stalled client cannot
/// block `complete`/`delete`. The lock is taken only for the final
/// rename: it keeps `complete` from assembling a chunk mid-rename and makes
/// same-index retries last-writer-wins (each retry renames its own complete
/// temp over the previous final name), instead of two writers interleaving
/// bytes in one inode.
///
/// # Errors
/// Returns `AppError::Validation` for an invalid model name/version or an
/// out-of-range file/chunk index, `AppError::ModelNotFound` for an unknown
/// session, `AppError::InvalidRequestBody` when the chunk length does not
/// match the declared size, `AppError::PayloadTooLarge` when the body
/// exceeds the chunk size, or `AppError::Io` on filesystem failures.
pub async fn put_session_chunk(
    State(state): State<Arc<AppState>>,
    Path((model_name, version, sid, file_index, chunk_index)): Path<(
        String,
        String,
        String,
        usize,
        u64,
    )>,
    body: Body,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    let (staging, meta) = load_session(&state, &model_name, &version, &sid).await?;

    // Fast validation from the pre-lock meta: bounds are immutable for the
    // session's lifetime, so rejecting before consuming the body is safe.
    let file = meta
        .files
        .get(file_index)
        .ok_or_else(|| AppError::Validation(format!("file index {} out of range", file_index)))?;
    let expected = expected_chunks(file.size, meta.chunk_size);
    if chunk_index >= expected {
        Err(AppError::Validation(format!(
            "chunk index {} out of range (file {} expects {} chunks)",
            chunk_index, file_index, expected
        )))?;
    }
    // Strict per-chunk length: non-final chunks are exactly chunk_size, the
    // final one the remainder. `complete` re-verifies these lengths from
    // disk (a bitmap entry only proves a chunk-shaped NAME exists) and, when
    // the client declared one, the whole-file hash.
    let want = if chunk_index + 1 == expected {
        file.size - chunk_index * meta.chunk_size
    } else {
        meta.chunk_size
    };

    let dir = chunks_dir(&staging, file_index);
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(AppError::Io)?;
    let part = dir.join(format!("{}.{}.part", chunk_index, uuid::Uuid::new_v4()));
    let final_path = dir.join(chunk_index.to_string());

    let mut file_out = tokio::fs::File::create(&part).await.map_err(AppError::Io)?;
    let mut written: u64 = 0;
    let mut stream = body.into_data_stream();
    let write_result: Result<(), AppError> = async {
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|e| AppError::Transport(format!("read chunk body: {}", e)))?;
            written += chunk.len() as u64;
            if written > want {
                return Err(if written > meta.chunk_size {
                    AppError::PayloadTooLarge {
                        max_size: meta.chunk_size as usize,
                        actual_size: Some(written),
                    }
                } else {
                    AppError::InvalidRequestBody(format!(
                        "chunk {} expects exactly {} bytes",
                        chunk_index, want
                    ))
                });
            }
            tokio::io::AsyncWriteExt::write_all(&mut file_out, &chunk)
                .await
                .map_err(AppError::Io)?;
        }
        tokio::io::AsyncWriteExt::flush(&mut file_out)
            .await
            .map_err(AppError::Io)?;
        file_out.sync_all().await.map_err(AppError::Io)?;
        if written != want {
            Err(AppError::InvalidRequestBody(format!(
                "chunk {} expects exactly {} bytes (got {})",
                chunk_index, want, written
            )))?;
        }
        Ok(())
    }
    .await;
    drop(file_out);
    if let Err(e) = write_result {
        let _ = tokio::fs::remove_file(&part).await;
        Err(e)?;
    }

    // Critical section: meta state check + the atomic rename. The body is
    // already on disk in our private temp, so a stalled/slow peer cannot
    // hold this lock.
    let lock = complete_lock(&staging);
    let _guard = lock.lock().await;

    // Re-read under the lock: the pre-lock state check was a TOCTOU against
    // a complete that assembles from these very chunk files (and against a
    // delete that removes the staging dir).
    let meta = match read_meta(&staging).await {
        Ok(meta) => meta,
        Err(e) => {
            // A delete that won the race removed the staging dir after our
            // pre-lock create_dir_all/part-file setup, so the re-created
            // chunk tree (with our temp part) would linger as an orphan
            // without session.json. Sweep it before returning the 404.
            let _ = tokio::fs::remove_file(&part).await;
            if !meta_path(&staging).is_file() {
                let _ = tokio::fs::remove_dir_all(&staging).await;
            }
            return Err(e.into());
        }
    };
    if meta.state != SessionState::Uploading {
        let _ = tokio::fs::remove_file(&part).await;
        Err(AppError::Conflict(
            "session is completing; no further chunks accepted".to_string(),
        ))?;
    }
    tokio::fs::rename(&part, &final_path)
        .await
        .map_err(AppError::Io)?;
    // A session delete racing this PUT may have removed the staging dir
    // after load_session — without this re-check the recreated chunk tree
    // would linger as an orphan without session.json.
    if !meta_path(&staging).is_file() {
        let _ = tokio::fs::remove_dir_all(&staging).await;
        Err(AppError::ModelNotFound(
            "upload session not found".to_string(),
        ))?;
    }
    touch_meta(&staging).await;

    Ok(Json(json!({ "received": chunk_index })))
}

/// POST .../upload-sessions/{sid}/complete — concatenate, verify, finalize.
/// Idempotent outcome: a retried complete re-runs the whole tail; chunk
/// files are only removed after a successful commit.
///
/// # Errors
/// Returns `AppError::Validation` for an invalid model name/version,
/// `AppError::ModelNotFound` for an unknown session,
/// `AppError::Conflict` when the session is already completing or chunks are
/// missing, `AppError::InvalidRequestBody` on a chunk-length or sha256
/// mismatch, or the finalize error from the shared upload tail.
pub async fn complete_upload_session(
    State(state): State<Arc<AppState>>,
    Path((model_name, version, sid)): Path<(String, String, String)>,
    ApiQuery(query): ApiQuery<UploadQuery>,
    cx: HttpContext,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    // Existence + model/version binding check (meta itself is re-read under
    // the lock below — a concurrent complete may have advanced it).
    let (staging, _meta) = load_session(&state, &model_name, &version, &sid).await?;

    let lock = complete_lock(&staging);
    let _guard = lock.lock().await;

    // Re-read under the lock: a concurrent complete may have advanced state.
    let meta = read_meta(&staging).await?;
    if meta.state != SessionState::Uploading {
        Err(AppError::Conflict(
            "session is already completing".to_string(),
        ))?;
    }

    // Every declared chunk must be on disk, WITH its strict length. The
    // bitmap reports names only, and the whole-file check in `assemble_file`
    // compares a total: two torn chunks whose lengths happen to add up to
    // the declared size would be assembled and committed as a silent
    // corruption.
    for (i, f) in meta.files.iter().enumerate() {
        let expected = expected_chunks(f.size, meta.chunk_size);
        let received = scan_received(&staging, i).await;
        if received.len() as u64 != expected {
            Err(AppError::Conflict(format!(
                "file '{}' is missing {} chunks",
                f.name,
                expected - received.len() as u64
            )))?;
        }
        verify_chunk_lengths(&staging, i, f, meta.chunk_size).await?;
    }

    let mut completing = meta.clone();
    completing.state = SessionState::Completing;
    write_meta(&staging, &completing).await?;

    let result = assemble_and_finalize(&state, &model_name, &staging, &meta, &query).await;
    match result {
        Ok(response) => {
            // Persist a terminal state BEFORE removing the staging dir: a
            // removal failure with a stale "completing" meta would wedge
            // the session (every further PUT/complete 409s). A leftover
            // "completed" dir is swept by the staging reaper once it ages
            // out.
            let mut done = completing;
            done.state = SessionState::Completed;
            let _ = write_meta(&staging, &done).await;
            // No lock-entry removal here: the map holds a Weak, so the entry
            // becomes dead once this guard and any waiter's clone drop, and
            // is swept on a later insertion. Removing it while a waiter still
            // held the old Arc would let a newcomer create a second Arc for
            // the same session and enter alongside that waiter.
            // The commit already moved the version dir out of staging;
            // chunks and the assembled artifacts are session residue.
            if let Err(e) = remove_completed_staging(&staging).await {
                warn!(
                    error = %e,
                    staging = %staging.display(),
                    "completed upload session staging removal failed; the staging reaper will sweep it"
                );
            }
            info!(model = %model_name, version = %response.1, "Chunked upload completed");
            crate::audit::control_plane(
                Some(&cx),
                &state.access_control,
                crate::callback::Protocol::Http,
                "upload",
                &model_name,
                Some(&response.1),
                "chunked",
            );
            Ok(response.0)
        }
        Err(e) => {
            // Roll back to uploading so the client can fix (re-PUT the bad
            // chunks after a hash mismatch) and retry complete. The
            // assembled output (up to the full model size) is session
            // residue — remove it, keeping .chunks/ for the retry.
            let _ = tokio::fs::remove_dir_all(staging.join(".assembled")).await;
            let mut revert = completing;
            revert.state = SessionState::Uploading;
            let _ = write_meta(&staging, &revert).await;
            Err(e.into())
        }
    }
}

/// Remove a completed session's staging dir, chunk trees first and the
/// rest (session.json) last: the meta records the terminal Completed
/// state and must survive a partial removal failure — a failed chunk
/// removal leaves fully-described residue for the staging reaper, never a
/// session wedged in Completing.
async fn remove_completed_staging(staging: &std::path::Path) -> std::io::Result<()> {
    if let Err(e) = tokio::fs::remove_dir_all(staging.join(".chunks")).await {
        if e.kind() != std::io::ErrorKind::NotFound {
            Err(e)?;
        }
    }
    tokio::fs::remove_dir_all(staging).await
}

struct FinalizedResponse(Json<Value>, String);

/// Concatenate chunks into the standard staged layout and run the shared
/// upload tail. Returns the success JSON and the effective version.
///
/// Files are assembled into a `.assembled/` subdir and THAT is handed to
/// finalize_upload: commit_staging moves every entry of the dir it is
/// given, so finalizing the session staging root would commit `.chunks/`
/// and `session.json` into the model directory.
async fn assemble_and_finalize(
    state: &AppState,
    model_name: &str,
    staging: &std::path::Path,
    meta: &SessionMeta,
    query: &UploadQuery,
) -> Result<FinalizedResponse, AppError> {
    let asm = staging.join(".assembled");
    tokio::fs::create_dir_all(&asm)
        .await
        .map_err(AppError::Io)?;
    let mut staged: Vec<StagedUploadFile> = Vec::new();
    for (i, f) in meta.files.iter().enumerate() {
        let dest = if f.is_lma {
            asm.join(&f.name)
        } else {
            let version_dir = asm.join(&meta.version);
            tokio::fs::create_dir_all(&version_dir)
                .await
                .map_err(AppError::Io)?;
            version_dir.join(&f.name)
        };
        let assembled = assemble_file(staging, i, f, meta.chunk_size, &dest).await;
        if let Err(e) = assembled {
            let _ = tokio::fs::remove_file(&dest).await;
            Err(e)?;
        }
        staged.push(StagedUploadFile {
            name: f.name.clone(),
            path: dest,
            is_lma: f.is_lma,
        });
    }

    let auto_load = query.load.unwrap_or(true);
    let outcome = crate::application::admin::finalize_upload(
        &state.admin(),
        model_name,
        &asm,
        &staged,
        Some(&meta.version),
        auto_load,
        query.force.unwrap_or(false),
    )
    .await?;

    let mut response = json!({
        "success": true,
        "model": model_name,
        "version": outcome.version,
        "files": outcome.files,
        "loaded": auto_load && outcome.load_error.is_none(),
    });
    if let Some(error) = outcome.load_error {
        response["load_error"] = json!(error);
    }
    Ok(FinalizedResponse(Json(response), outcome.version))
}

/// The strict length every chunk of `file` must have on disk: exactly
/// `chunk_size` per chunk, the final one carrying the remainder.
async fn verify_chunk_lengths(
    staging: &std::path::Path,
    file_index: usize,
    file: &SessionFile,
    chunk_size: u64,
) -> Result<(), AppError> {
    let expected = expected_chunks(file.size, chunk_size);
    let dir = chunks_dir(staging, file_index);
    for ci in 0..expected {
        let want = if ci + 1 == expected {
            file.size - ci * chunk_size
        } else {
            chunk_size
        };
        let got = tokio::fs::metadata(dir.join(ci.to_string()))
            .await
            .map_err(AppError::Io)?
            .len();
        if got != want {
            Err(AppError::InvalidRequestBody(format!(
                "chunk {} of '{}' holds {} bytes, expected {} — re-upload it",
                ci, file.name, got, want
            )))?;
        }
    }
    Ok(())
}

/// Stream-concatenate one file's chunks in order into `dest`, verifying the
/// declared size and (when given) sha256. RAM stays O(chunk).
async fn assemble_file(
    staging: &std::path::Path,
    file_index: usize,
    file: &SessionFile,
    chunk_size: u64,
    dest: &std::path::Path,
) -> Result<(), AppError> {
    let expected = expected_chunks(file.size, chunk_size);
    let mut out = tokio::fs::File::create(dest).await.map_err(AppError::Io)?;
    let mut hasher = file.sha256.as_ref().map(|_| sha2::Sha256::new());
    let mut total: u64 = 0;
    for ci in 0..expected {
        let chunk_path = chunks_dir(staging, file_index).join(ci.to_string());
        let data = tokio::fs::read(&chunk_path).await.map_err(AppError::Io)?;
        total += data.len() as u64;
        if let Some(h) = hasher.as_mut() {
            h.update(&data);
        }
        tokio::io::AsyncWriteExt::write_all(&mut out, &data)
            .await
            .map_err(AppError::Io)?;
    }
    tokio::io::AsyncWriteExt::flush(&mut out)
        .await
        .map_err(AppError::Io)?;
    out.sync_all().await.map_err(AppError::Io)?;

    if total != file.size {
        Err(AppError::InvalidRequestBody(format!(
            "assembled size mismatch for '{}': declared {} bytes, got {}",
            file.name, file.size, total
        )))?;
    }
    if let (Some(h), Some(declared)) = (hasher, file.sha256.as_ref()) {
        let actual = format!("{:x}", h.finalize());
        if &actual != declared {
            Err(AppError::InvalidRequestBody(format!(
                "sha256 mismatch for '{}': declared {}, assembled {}",
                file.name, declared, actual
            )))?;
        }
    }
    Ok(())
}

/// DELETE .../upload-sessions/{sid} — abort and clean the staging dir.
///
/// # Errors
/// Returns `AppError::Validation` for an invalid model name/version,
/// `AppError::ModelNotFound` for an unknown session, or `AppError::Io` when
/// the staging dir cannot be removed (an already-removed session is a
/// successful delete, not an error).
pub async fn delete_upload_session(
    State(state): State<Arc<AppState>>,
    Path((model_name, version, sid)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    let (staging, _meta) = load_session(&state, &model_name, &version, &sid).await?;
    // Serialize against an in-flight complete: it holds this per-session
    // lock across assemble + finalize, so the delete must wait for it
    // rather than yanking the staging dir mid-commit. The Weak entry is
    // swept later along with other released sessions; no explicit removal
    // is needed (and removing while a waiter holds the old Arc would let a
    // newcomer enter on a fresh one).
    let lock = complete_lock(&staging);
    let _guard = lock.lock().await;
    // A complete that won the race already committed and removed the
    // staging dir — that is a successful delete outcome. A chunk PUT
    // racing the removal can recreate entries mid-sweep
    // (DirectoryNotEmpty); the PUT's own orphan re-check removes what it
    // recreated, so a bounded retry converges.
    let mut retries = 0;
    loop {
        match tokio::fs::remove_dir_all(&staging).await {
            Ok(()) => return Ok(Json(json!({ "success": true }))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Json(json!({ "success": true })));
            }
            Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty && retries < 3 => {
                retries += 1;
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Err(e) => return Err(AppError::Io(e).into()),
        }
    }
}

#[cfg(test)]
mod tests;
