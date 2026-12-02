use super::{ApiError, ApiQuery, AppError, AppState};
pub(crate) use crate::application::admin::StagedUploadFile;
#[cfg(test)]
pub(crate) use crate::application::admin::{
    acquire_file_op_permit, declared_unpacked_bytes, enforce_unpacked_size_cap, model_op_lock,
    retain_artifact, run_pack, run_unpack, version_op_lock,
};
use crate::application::admin::{DownloadCleanup, StagingGuard};

use crate::http::context::HttpContext;
use crate::request_context::RequestContext;
use axum::{
    extract::{Multipart, Path, State},
    http::header::{CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE},
    response::{Json, Response},
};
use serde::Deserialize;
use serde_json::{json, Value};
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tracing::info;

// ===== Upload Model =====

#[derive(Deserialize)]
pub struct UploadQuery {
    pub load: Option<bool>,
    /// Overwrite guard: committing onto an existing version directory is
    /// refused with 409 unless force is set (see finalize_upload).
    pub force: Option<bool>,
}

pub async fn upload_model_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    ApiQuery(query): ApiQuery<UploadQuery>,
    mut multipart: Multipart,
) -> Result<Json<Value>, ApiError> {
    crate::validation::validate_identifier(&model_name)?;
    crate::validation::validate_version(&version)?;

    // H3: everything lands in a staging dir first and is moved into place
    // atomically after the whole request succeeds. Failures and timeouts
    // leave no partial files and no empty version dirs: the guard removes
    // staging, and the target is only created by the final rename.
    let staging = state
        .repo_path
        .join(format!(".tmp-upload-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&staging)
        .await
        .map_err(AppError::Io)?;
    let _staging_guard = StagingGuard(staging.clone());

    // Ingest-only loop: stream every field into the staging dir
    // (F11a, RAM bounded by chunk size). Unpacking/validation/commit run
    // in the shared tail (finalize_upload) — same for the gRPC
    // UploadModel RPC.
    let mut staged: Vec<StagedUploadFile> = Vec::new();
    let mut total_bytes: u64 = 0;
    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::Validation(format!("multipart error: {}", e)))?
    {
        // A form field without a filename is not a file — reject it
        // instead of writing a literal "unnamed" file into the version dir.
        let filename = field
            .file_name()
            .ok_or_else(|| {
                AppError::Validation(
                    "multipart field without a filename — uploads carry files only".to_string(),
                )
            })?
            .to_string();

        if filename.ends_with(".lma") {
            // One .lma per version upload (gRPC UploadModel parity) — two
            // packages merged into one staging dir have no defined
            // placement/retention semantics.
            if staged.iter().any(|f| f.is_lma) {
                Err(AppError::InvalidRequestBody(
                    "a version upload accepts a single .lma artifact".to_string(),
                ))?;
            }
            // B1: strip any path components (same rule as the raw branch)
            // — multer returns the filename unsanitized, so a `../` or
            // absolute filename would otherwise escape the staging dir.
            let safe_name = std::path::Path::new(&filename)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string();
            if safe_name.is_empty() || safe_name.starts_with('.') || !safe_name.ends_with(".lma") {
                return Err(
                    AppError::Validation(format!("invalid .lma file name: {}", filename)).into(),
                );
            }
            let tmp_file = staging.join(&safe_name);
            total_bytes = stream_field_to_file(
                &mut field,
                &tmp_file,
                total_bytes,
                state.config.server.max_upload_bytes,
            )
            .await?;
            staged.push(StagedUploadFile {
                name: safe_name,
                path: tmp_file,
                is_lma: true,
            });
        } else {
            // Raw file: stage into the version directory. Sanitize
            // filename: strip any path components.
            let safe_name = std::path::Path::new(&filename)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string();
            if safe_name.is_empty() || safe_name.starts_with('.') {
                continue;
            }
            let version_dir = staging.join(&version);
            tokio::fs::create_dir_all(&version_dir)
                .await
                .map_err(AppError::Io)?;
            let file_path = version_dir.join(&safe_name);
            total_bytes = stream_field_to_file(
                &mut field,
                &file_path,
                total_bytes,
                state.config.server.max_upload_bytes,
            )
            .await?;
            staged.push(StagedUploadFile {
                name: safe_name,
                path: file_path,
                is_lma: false,
            });
        }
    }

    if staged.is_empty() {
        Err(AppError::Validation("no files uploaded".to_string()))?;
    }

    // Optionally auto-load after upload; `loaded` reports the real outcome
    // instead of echoing the ?load= query param.
    let auto_load = query.load.unwrap_or(true);
    let outcome = state
        .admin()
        .finalize_upload(
            &model_name,
            &staging,
            &staged,
            Some(&version),
            auto_load,
            query.force.unwrap_or(false),
        )
        .await?;

    info!(
        model = %model_name,
        version = %outcome.version,
        files = ?outcome.files,
        bytes = total_bytes,
        "Model uploaded"
    );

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

    Ok(Json(response))
}

// ===== Shared upload tail (HTTP handlers + gRPC UploadModel RPC) =====

/// F8: model-level upload — accepts exactly one `.lma` artifact; the
/// version comes from the package manifest (the URL carries no version).
/// Reuses the staging/swap/auto-load pipeline of the versioned endpoint.
pub async fn upload_model_package_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
    ApiQuery(query): ApiQuery<UploadQuery>,
    cx: HttpContext,
    mut multipart: Multipart,
) -> Result<Json<Value>, ApiError> {
    crate::validation::validate_identifier(&model_name)?;

    let staging = state
        .repo_path
        .join(format!(".tmp-upload-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&staging)
        .await
        .map_err(AppError::Io)?;
    let _staging_guard = StagingGuard(staging.clone());

    // Ingest-only loop (shared tail = finalize_upload). Model-level shape
    // is enforced here for the HTTP surface; finalize_upload enforces it
    // again for the gRPC UploadModel RPC.
    let mut staged: Vec<StagedUploadFile> = Vec::new();
    let mut total_bytes: u64 = 0;
    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::Validation(format!("multipart error: {}", e)))?
    {
        let filename = field
            .file_name()
            .ok_or_else(|| {
                AppError::Validation(
                    "multipart field without a filename — uploads carry files only".to_string(),
                )
            })?
            .to_string();

        if !filename.ends_with(".lma") {
            Err(AppError::InvalidRequestBody(format!(
                "model-level upload accepts a single .lma artifact (got '{}'); \
                 raw files need the versioned endpoint \
                 /v2/repository/models/{}/versions/{{v}}/upload",
                filename, model_name
            )))?;
        }
        if !staged.is_empty() {
            Err(AppError::InvalidRequestBody(
                "model-level upload accepts a single .lma artifact".to_string(),
            ))?;
        }

        // B1: strip any path components (same rule as the raw branch of
        // the versioned endpoint) — multer returns the filename
        // unsanitized, so a `../` or absolute filename would otherwise
        // escape the staging dir.
        let safe_name = std::path::Path::new(&filename)
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        if safe_name.is_empty() || safe_name.starts_with('.') || !safe_name.ends_with(".lma") {
            return Err(
                AppError::Validation(format!("invalid .lma file name: {}", filename)).into(),
            );
        }
        let tmp_file = staging.join(&safe_name);
        total_bytes = stream_field_to_file(
            &mut field,
            &tmp_file,
            total_bytes,
            state.config.server.max_upload_bytes,
        )
        .await?;
        staged.push(StagedUploadFile {
            name: safe_name,
            path: tmp_file,
            is_lma: true,
        });
    }

    if staged.is_empty() {
        Err(AppError::Validation("no files uploaded".to_string()))?;
    }

    let auto_load = query.load.unwrap_or(true);
    let outcome = state
        .admin()
        .finalize_upload(
            &model_name,
            &staging,
            &staged,
            None,
            auto_load,
            query.force.unwrap_or(false),
        )
        .await?;

    info!(
        model = %model_name,
        version = %outcome.version,
        files = ?outcome.files,
        bytes = total_bytes,
        "Model package uploaded (model-level)"
    );

    crate::audit::control_plane(
        Some(&cx),
        &state.access_control,
        crate::callback::Protocol::Http,
        "upload",
        &model_name,
        Some(&outcome.version),
        "model-level",
    );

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

    Ok(Json(response))
}

/// Stream a multipart field to `dest`, returning the bytes written
/// (F11a: RAM bounded by chunk size instead of buffering the whole field).
/// F11a: stream a multipart field to disk (RAM bounded by chunk size).
/// F11b/R6: the cumulative upload cap is enforced BEFORE writing each
/// chunk — the cap must bound disk usage during ingestion, not merely
/// reject after an oversize field already landed (parity with the gRPC
/// UploadModel per-message check). `prior_total` is the running total
/// across earlier fields; returns the new cumulative total.
async fn stream_field_to_file(
    field: &mut axum::extract::multipart::Field<'_>,
    dest: &std::path::Path,
    prior_total: u64,
    max_total: Option<u64>,
) -> Result<u64, AppError> {
    let mut file = tokio::fs::File::create(dest).await.map_err(AppError::Io)?;
    let mut total = prior_total;
    while let Some(chunk) = field
        .chunk()
        .await
        .map_err(|e| AppError::Transport(format!("read upload field: {}", e)))?
    {
        let new_total = total + chunk.len() as u64;
        if let Some(max) = max_total {
            if new_total > max {
                Err(AppError::PayloadTooLarge {
                    max_size: max as usize,
                    actual_size: Some(new_total),
                })?;
            }
        }
        tokio::io::AsyncWriteExt::write_all(&mut file, &chunk)
            .await
            .map_err(AppError::Io)?;
        total = new_total;
    }
    tokio::io::AsyncWriteExt::flush(&mut file)
        .await
        .map_err(AppError::Io)?;
    Ok(total)
}

// ===== Download Model =====

#[derive(Deserialize)]
pub struct DownloadQuery {
    pub file: Option<String>,
}

/// F1: streams the packed .lma file as the response body (memory O(chunk)
/// instead of O(file)) and removes its temp dir when the stream is done.
/// Generic over the reader so range downloads can pass a seek+take'd file.
#[pin_project::pin_project]
struct LmaDownloadBody<R: tokio::io::AsyncRead> {
    #[pin]
    inner: tokio_util::io::ReaderStream<R>,
    _cleanup: DownloadCleanup,
}

impl<R: tokio::io::AsyncRead> futures::Stream for LmaDownloadBody<R> {
    type Item = std::io::Result<bytes::Bytes>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}

pub async fn download_model_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    ApiQuery(query): ApiQuery<DownloadQuery>,
    cx: HttpContext,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    crate::validation::validate_identifier(&model_name)?;
    crate::validation::validate_version(&version)?;
    download_version_impl(
        &state,
        &cx,
        &model_name,
        &version,
        query.file.as_deref(),
        &headers,
    )
    .await
    .map_err(ApiError::from)
}

/// Shared download core (versioned endpoint + F9's model-level endpoint).
/// Resumable: advertises Accept-Ranges/ETag on every response, serves a
/// single byte range as 206, and falls back to the full 200 body when
/// If-Range names a stale representation (the client restarts from zero).
async fn download_version_impl(
    state: &AppState,
    cx: &RequestContext,
    model_name: &str,
    version: &str,
    file: Option<&str>,
    headers: &axum::http::HeaderMap,
) -> Result<Response, AppError> {
    use crate::http::range::{self, ByteRange};

    let src = state
        .admin()
        .resolve_download_source(model_name, version, file)
        .await?;

    let range_header = headers
        .get(axum::http::header::RANGE)
        .and_then(|v| v.to_str().ok());
    let if_range = headers
        .get(axum::http::header::IF_RANGE)
        .and_then(|v| v.to_str().ok());
    // A source without a validator is not resumable: no range is honoured
    // (so nothing can be spliced), and the response advertises neither ETag
    // nor Accept-Ranges.
    let etag = src.etag.as_deref().map(range::make_etag);
    let byte_range = match etag.as_deref() {
        Some(tag) if range::if_range_allows(if_range, tag) => {
            range::parse_range(range_header, src.size)
        }
        _ => ByteRange::Full,
    };

    let (status, start, len, audit_suffix) = match byte_range {
        ByteRange::Full => (axum::http::StatusCode::OK, 0u64, src.size, String::new()),
        ByteRange::Single { start, end } => (
            axum::http::StatusCode::PARTIAL_CONTENT,
            start,
            end - start + 1,
            format!(" range={}-{}", start, end),
        ),
        ByteRange::Unsatisfiable => {
            return Err(AppError::RangeNotSatisfiable { size: src.size })?;
        }
    };

    crate::audit::control_plane(
        Some(cx),
        &state.access_control,
        crate::callback::Protocol::Http,
        "download",
        model_name,
        Some(version),
        &format!("{}{}", src.audit_detail, audit_suffix),
    );

    // F1: stream the file instead of buffering it whole; Content-Length
    // lets the client see progress/size up front. The pack temp dir (when
    // any) is cleaned when the body stream is dropped.
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut file = tokio::fs::File::open(&src.path)
        .await
        .map_err(AppError::Io)?;
    if start > 0 {
        file.seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(AppError::Io)?;
    }
    let reader = file.take(len);
    let body = match src.cleanup {
        Some(cleanup) => axum::body::Body::from_stream(LmaDownloadBody {
            inner: tokio_util::io::ReaderStream::new(reader),
            _cleanup: cleanup,
        }),
        None => axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(reader)),
    };

    let mut builder = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, src.content_type)
        .header(CONTENT_LENGTH, len.to_string())
        .header(
            CONTENT_DISPOSITION,
            format!("attachment; filename=\"{}\"", src.file_name),
        );
    if let Some(tag) = &etag {
        builder = builder
            .header(axum::http::header::ACCEPT_RANGES, "bytes")
            .header(axum::http::header::ETAG, tag);
    }
    if let ByteRange::Single { start, end } = byte_range {
        builder = builder.header(
            axum::http::header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, src.size),
        );
    }
    builder
        .body(body)
        .map_err(|e| AppError::Internal(format!("build response: {}", e)))
}

/// F9: model-level download — bare targets the active version (§4.4),
/// `?version=` overrides; no active version and no explicit version is a
/// 404 (same semantics as bare ready).
#[derive(Deserialize)]
pub struct ModelDownloadQuery {
    pub file: Option<String>,
    pub version: Option<String>,
}

pub async fn download_model_package_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
    ApiQuery(query): ApiQuery<ModelDownloadQuery>,
    cx: HttpContext,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    crate::validation::validate_identifier(&model_name)?;
    let version = match query.version {
        Some(v) => {
            crate::validation::validate_version(&v)?;
            v
        }
        None => state.admin().active_version(&model_name).ok_or_else(|| {
            AppError::ModelNotFound(format!(
                "{} has no active version; pass ?version= explicitly",
                model_name
            ))
        })?,
    };
    download_version_impl(
        &state,
        &cx,
        &model_name,
        &version,
        query.file.as_deref(),
        &headers,
    )
    .await
    .map_err(ApiError::from)
}

// ===== List Files =====

pub async fn list_files_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let files = state.admin().list_files(&model_name, &version).await?;
    Ok(Json(json!({
        "model": model_name,
        "version": version,
        "files": files
            .iter()
            .map(|f| json!({
                "name": f.name,
                "size": f.size,
                "modified": f.modified,
                "is_dir": f.is_dir,
            }))
            .collect::<Vec<Value>>(),
    })))
}

#[cfg(test)]
mod upload_download_tests {
    include!("files_extra_tests.rs");
    use super::*;
    use crate::config::Config;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::Router;
    use tower::ServiceExt;

    fn test_app_state(repo_path: std::path::PathBuf) -> Arc<AppState> {
        test_app_state_with_registry(repo_path).0
    }

    /// State plus an owned registry handle for the tests that seed versions
    /// directly (register/mark_ready/activate) — handlers reach the registry
    /// only through the use case, so tests hold their own reference instead
    /// of reaching through the composition state.
    fn test_app_state_with_registry(
        repo_path: std::path::PathBuf,
    ) -> (Arc<AppState>, Arc<ModelRegistry>) {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo_path.clone(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        let state = Arc::new(AppState::new(
            registry.clone(),
            worker_manager,
            inference_queue,
            Config::default(),
            repo_path,
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        (state, registry)
    }

    fn test_router(state: Arc<AppState>) -> Router {
        Router::new()
            .route(
                "/v2/repository/models/:model_name/versions/:version/upload",
                axum::routing::post(upload_model_handler),
            )
            .route(
                "/v2/repository/models/:model_name/upload",
                axum::routing::post(upload_model_package_handler),
            )
            .route(
                "/v2/repository/models/:model_name/versions/:version/download",
                axum::routing::get(download_model_handler),
            )
            .route(
                "/v2/repository/models/:model_name/versions/:version/files",
                axum::routing::get(list_files_handler),
            )
            // Delete-version endpoint, for delete↔upload serialization tests.
            .route(
                "/v2/models/:model_name/versions/:version",
                axum::routing::delete(crate::http::handlers::admin::delete_version_handler),
            )
            .with_state(state)
    }

    // ===== List Files Tests =====

    #[tokio::test]
    async fn test_list_files_returns_404_for_missing_model() {
        let tmp = std::env::temp_dir().join(format!("lite-server-list-404-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/nonexistent/versions/1/files")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== Download Single File Tests =====

    #[tokio::test]
    async fn test_download_single_file() {
        let tmp = std::env::temp_dir().join(format!("lite-server-dl-test-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "def predict(x): return x")
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=model.py")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let disposition = response
            .headers()
            .get(CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(disposition.contains("model.py"));

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"def predict(x): return x");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_download_rejects_path_traversal() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-dl-traversal-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "test")
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=../../../etc/passwd")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== Download Range (resumable) Tests =====

    /// Seed a version dir with one known-content file and return the app.
    async fn range_test_app(tmp: &std::path::Path) -> Router {
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("weights.bin"), b"0123456789abcdef")
            .await
            .unwrap();
        test_router(test_app_state(tmp.to_path_buf()))
    }

    fn download_req(uri: &str) -> Request<Body> {
        Request::builder().uri(uri).body(Body::empty()).unwrap()
    }

    #[tokio::test]
    async fn test_download_full_response_carries_etag_and_accept_ranges() {
        let tmp = std::env::temp_dir().join(format!("lite-server-rg-hdr-{}", std::process::id()));
        let app = range_test_app(&tmp).await;

        let response = app
            .oneshot(download_req(
                "/v2/repository/models/mymodel/versions/1/download?file=weights.bin",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("accept-ranges")
                .and_then(|v| v.to_str().ok()),
            Some("bytes"),
            "all download responses must advertise range support"
        );
        let etag = response.headers().get("etag").and_then(|v| v.to_str().ok());
        assert!(
            etag.is_some(),
            "ETag required for If-Range resume validation"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_download_range_returns_206_with_exact_bytes() {
        let tmp = std::env::temp_dir().join(format!("lite-server-rg-206-{}", std::process::id()));
        let app = range_test_app(&tmp).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=4-9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok()),
            Some("bytes 4-9/16")
        );
        assert_eq!(
            response
                .headers()
                .get("content-length")
                .and_then(|v| v.to_str().ok()),
            Some("6")
        );
        assert_eq!(
            response
                .headers()
                .get("accept-ranges")
                .and_then(|v| v.to_str().ok()),
            Some("bytes")
        );
        assert!(response.headers().get("etag").is_some());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"456789");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_download_open_and_suffix_ranges() {
        let tmp = std::env::temp_dir().join(format!("lite-server-rg-open-{}", std::process::id()));
        let app = range_test_app(&tmp).await;

        // Open-ended: bytes=8-
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=8-")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok()),
            Some("bytes 8-15/16")
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"89abcdef");

        // Suffix: bytes=-4
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=-4")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok()),
            Some("bytes 12-15/16")
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"cdef");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_download_unsatisfiable_range_is_416_with_complete_length() {
        let tmp = std::env::temp_dir().join(format!("lite-server-rg-416-{}", std::process::id()));
        let app = range_test_app(&tmp).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=16-")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            response
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok()),
            Some("bytes */16"),
            "416 must carry the complete length so clients can resume correctly"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_download_if_range_matching_etag_resumes_mismatching_restarts() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-rg-ifrange-{}", std::process::id()));
        let app = range_test_app(&tmp).await;

        // Discover the ETag from a full response.
        let response = app
            .clone()
            .oneshot(download_req(
                "/v2/repository/models/mymodel/versions/1/download?file=weights.bin",
            ))
            .await
            .unwrap();
        let etag = response
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        // Matching If-Range → 206.
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=8-")
                    .header("if-range", &etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);

        // Stale If-Range → 200 full body (the client restarts from zero).
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=8-")
                    .header("if-range", "\"stale-tag\"")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "a changed representation must restart the download from byte 0"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"0123456789abcdef");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Two DIFFERENT representations of equal byte length, written in the
    /// same second, must not share a validator: the old size+mtime tag made
    /// them identical, so a resuming client spliced version A's prefix onto
    /// version B's tail under an `If-Range` that "matched".
    #[tokio::test]
    async fn test_download_etag_distinguishes_two_representations_of_equal_size() {
        let tmp = std::env::temp_dir().join(format!("lite-server-rg-tag-{}", std::process::id()));
        let app = range_test_app(&tmp).await;

        // Pin the mtime: with whole-second size+mtime tags these two files
        // would be indistinguishable even without the same-second luck.
        let mtime =
            std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let weights = tmp.join("mymodel").join("1").join("weights.bin");
        std::fs::File::open(&weights)
            .unwrap()
            .set_modified(mtime)
            .unwrap();

        let etag_a = download_etag(&app).await;
        assert!(!etag_a.is_empty(), "a stable representation must be tagged");

        // Same length, different bytes, same mtime.
        tokio::fs::write(&weights, b"fedcba9876543210")
            .await
            .unwrap();
        std::fs::File::open(&weights)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        let etag_b = download_etag(&app).await;

        assert_ne!(
            etag_a, etag_b,
            "different content of equal size must not share a validator"
        );

        // The stale tag must restart the transfer, never resume into a splice.
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=weights.bin")
                    .header("range", "bytes=8-")
                    .header("if-range", &etag_a)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "If-Range naming the OLD representation must not serve a range"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            body.as_ref(),
            b"fedcba9876543210",
            "the restart must deliver the CURRENT representation"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// The repacked temp .lma is not a stable representation (the packer
    /// stamps `created_at` into the bytes), so it must advertise no
    /// validator and serve no range — otherwise a client could resume across
    /// two different packings of the same content.
    #[tokio::test]
    async fn test_repacked_lma_download_advertises_no_validator() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-rg-repack-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "def predict(x): return x\n")
            .await
            .unwrap();

        let app = test_router(test_app_state(tmp.clone()));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download")
                    .header("range", "bytes=0-3")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "an untaggable representation must not answer 206"
        );
        assert!(
            response.headers().get("etag").is_none(),
            "no ETag may be advertised for a representation whose bytes change per request"
        );
        assert!(
            response.headers().get("accept-ranges").is_none(),
            "no Accept-Ranges may be advertised for a representation that cannot be resumed"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// GET the single-file download and return its ETag header.
    async fn download_etag(app: &Router) -> String {
        let response = app
            .clone()
            .oneshot(download_req(
                "/v2/repository/models/mymodel/versions/1/download?file=weights.bin",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string()
    }

    // ===== Upload Tests =====

    #[tokio::test]
    async fn test_upload_raw_file() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-upload-test-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        // Build multipart body manually
        let boundary = "----testboundary123";
        let body = format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"model.py\"\r\n\
             Content-Type: text/x-python\r\n\r\n\
             def predict(x): return x\r\n\
             --{boundary}--\r\n"
        );

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["success"], true);
        assert_eq!(json["model"], "mymodel");
        assert_eq!(json["version"], "1");
        let files = json["files"].as_array().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0], "model.py");

        // Verify file was written
        let content = tokio::fs::read_to_string(tmp.join("mymodel").join("1").join("model.py"))
            .await
            .unwrap();
        assert_eq!(content, "def predict(x): return x");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// D1 (audit): the inference request-body cap (DefaultBodyLimit on the
    /// whole router, http/mod.rs) must NOT reject artifact uploads — F11b's
    /// ruling is `max_upload_bytes` (default None = unlimited) as the ONLY
    /// gate. axum 0.7.9's Multipart DOES consume DefaultBodyLimit, so the
    /// upload routes carry their own `DefaultBodyLimit::disable()`. Mirror
    /// the production layering: global 1 KiB cap, upload a larger file.
    #[tokio::test]
    async fn test_upload_route_not_bound_by_request_body_limit() {
        let tmp = std::env::temp_dir().join(format!(
            "lite-server-upload-bodylimit-{}",
            std::process::id()
        ));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        // Production layering (http/mod.rs): the whole router gets the
        // inference body cap; upload routes opt out.
        let app = crate::http::routes::create_routes(state)
            .layer(axum::extract::DefaultBodyLimit::max(1024));

        let boundary = "----testboundaryd1";
        let big = "x".repeat(4096);
        let body = format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"weights.bin\"\r\n\
             Content-Type: application/octet-stream\r\n\r\n\
             {big}\r\n\
             --{boundary}--\r\n"
        );

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "uploads are gated by max_upload_bytes (default None), not the \
             inference body cap — the upload routes disable DefaultBodyLimit"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_upload_rejects_invalid_model_name() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-upload-invalid-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let boundary = "----testboundary123";
        let body = format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"model.py\"\r\n\r\n\
             test\r\n\
             --{boundary}--\r\n"
        );

        // Use a model name with invalid characters (space) that still matches the route
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/bad%20name/versions/1/upload")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== .lma Upload Tests =====

    /// Pack a minimal model fixture into a `.lma` artifact via the Python CLI.
    /// Model files live under `<tmp>/src/{name}/{version}/`; the artifact is
    /// written to `<tmp>/pkgs/{name}_v{version}.lma`.
    async fn pack_fixture_lma(
        tmp: &std::path::Path,
        name: &str,
        version: &str,
    ) -> std::path::PathBuf {
        let version_dir = tmp.join("src").join(name).join(version);
        tokio::fs::create_dir_all(&version_dir).await.unwrap();
        tokio::fs::write(version_dir.join("model.py"), "def predict(x): return x\n")
            .await
            .unwrap();
        tokio::fs::write(version_dir.join("config.yaml"), "max_batch_size: 1\n")
            .await
            .unwrap();

        let pkgs_dir = tmp.join("pkgs");
        tokio::fs::create_dir_all(&pkgs_dir).await.unwrap();

        let output = tokio::process::Command::new(crate::python::resolve_python_interpreter())
            .args([
                "-m",
                "lite_server.cli",
                "pack",
                tmp.join("src").join(name).to_str().unwrap(),
                "--version",
                version,
                "--output",
                pkgs_dir.to_str().unwrap(),
            ])
            .output()
            .await
            .expect("failed to run lite-server pack");
        assert!(
            output.status.success(),
            "pack failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        pkgs_dir.join(format!("{}_v{}.lma", name, version))
    }

    /// Pack a model version directory holding NO files (the artifact's
    /// manifest therefore lists an empty file set).
    async fn pack_empty_fixture_lma(
        tmp: &std::path::Path,
        name: &str,
        version: &str,
    ) -> std::path::PathBuf {
        let version_dir = tmp.join("src").join(name).join(version);
        tokio::fs::create_dir_all(&version_dir).await.unwrap();

        let pkgs_dir = tmp.join("pkgs");
        tokio::fs::create_dir_all(&pkgs_dir).await.unwrap();

        let output = tokio::process::Command::new(crate::python::resolve_python_interpreter())
            .args([
                "-m",
                "lite_server.cli",
                "pack",
                tmp.join("src").join(name).to_str().unwrap(),
                "--version",
                version,
                "--output",
                pkgs_dir.to_str().unwrap(),
            ])
            .output()
            .await
            .expect("failed to run lite-server pack");
        assert!(
            output.status.success(),
            "pack failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        pkgs_dir.join(format!("{}_v{}.lma", name, version))
    }

    /// Build a minimal multipart body carrying one binary file field.
    fn multipart_body(boundary: &str, filename: &str, data: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n\
                 Content-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(data);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        body
    }

    #[tokio::test]
    async fn test_upload_lma_places_files_without_nesting() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-lma-upload-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let boundary = "----lmatestboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &data);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["loaded"], false, "load=false must report loaded=false");

        // Version files must land directly under {name}/{v} — the artifact's
        // internal version prefix must not nest a duplicate directory.
        let model_py = tmp.join("mymodel").join("1").join("model.py");
        assert!(
            model_py.exists(),
            "model.py must land at {{name}}/{{v}}/model.py"
        );
        assert!(
            !tmp.join("mymodel").join("1").join("1").exists(),
            "unpack must not nest a duplicate version directory"
        );
        // Canonical layout: manifest lands at the model root, matching the
        // repository-root auto-unpack path in the scanner.
        assert!(tmp.join("mymodel").join("manifest.json").exists());
        // The staged upload artifact itself is not model content — it is
        // retained in .artifacts/, never copied into the model root.
        assert!(
            !tmp.join("mymodel").join("mymodel_v1.lma").exists(),
            "the staged .lma must not be committed into the model directory"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_upload_lma_rejects_manifest_version_mismatch() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-lma-mismatch-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let boundary = "----lmatestboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &data);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/2/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        // The check must fail before extraction: neither the packaged
        // version nor the requested one may appear on disk.
        assert!(
            !tmp.join("mymodel").join("1").exists(),
            "packaged version must not be extracted on mismatch"
        );
        assert!(
            !tmp.join("mymodel").join("2").join("model.py").exists(),
            "requested version must not contain files on mismatch"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== Staging / Atomic Placement Tests (plan H3/H4, F10a) =====

    #[tokio::test]
    async fn test_upload_corrupted_lma_leaves_no_residue() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-lma-corrupt-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let boundary = "----lmatestboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", b"this is not a zip");

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        // H3: a failed upload must leave nothing behind — no empty version
        // directory, no staging residue, no retained artifact. The staging
        // guard's removal is spawned, so wait briefly for it.
        assert!(
            !tmp.join("mymodel").exists(),
            "failed upload must not leave a model directory"
        );
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        loop {
            let mut residue = false;
            let mut entries = tokio::fs::read_dir(&tmp).await.unwrap();
            while let Ok(Some(entry)) = entries.next_entry().await {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with(".tmp-upload") {
                    residue = true;
                }
            }
            if !residue {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "staging residue after failed upload"
            );
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }
        assert!(
            !tmp.join(".artifacts").exists(),
            "failed upload must not retain an artifact"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_upload_replaces_version_dir_swap_semantics() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-upload-swap-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);
        let boundary = "----swaptestboundary";

        // First upload: two files.
        let body = multipart_body(boundary, "model.py", b"def predict(x): return 'A'\n");
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        // Add a second file directly to the version dir (simulating an
        // earlier upload of a larger file set).
        tokio::fs::write(tmp.join("mymodel").join("1").join("old.txt"), "stale")
            .await
            .unwrap();

        // Second upload: only model.py. Swap semantics must replace the
        // whole version directory, so old.txt must disappear. Requires
        // explicit force — without it the upload would 409.
        let body = multipart_body(boundary, "model.py", b"def predict(x): return 'B'\n");
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false&force=true")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let content = tokio::fs::read_to_string(tmp.join("mymodel").join("1").join("model.py"))
            .await
            .unwrap();
        assert_eq!(content, "def predict(x): return 'B'\n");
        assert!(
            !tmp.join("mymodel").join("1").join("old.txt").exists(),
            "re-upload must replace the version directory wholesale"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_upload_existing_version_without_force_is_409() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-upload-409-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let app = test_router(test_app_state(tmp.clone()));
        let boundary = "----ovr409boundary";
        let upload = |data: &'static [u8], force: bool| {
            let app = app.clone();
            async move {
                app.oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!(
                            "/v2/repository/models/mymodel/versions/1/upload?load=false&force={}",
                            force
                        ))
                        .header(
                            "content-type",
                            format!("multipart/form-data; boundary={}", boundary),
                        )
                        .body(Body::from(multipart_body(boundary, "model.py", data)))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let response = upload(b"def predict(x): return 'A'\n", false).await;
        assert_eq!(response.status(), StatusCode::OK);

        // Existing version + no force → 409, and the committed bytes stay.
        let response = upload(b"def predict(x): return 'B'\n", false).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let content = tokio::fs::read_to_string(tmp.join("mymodel").join("1").join("model.py"))
            .await
            .unwrap();
        assert_eq!(content, "def predict(x): return 'A'\n");

        // Explicit force → swap.
        let response = upload(b"def predict(x): return 'B'\n", true).await;
        assert_eq!(response.status(), StatusCode::OK);
        let content = tokio::fs::read_to_string(tmp.join("mymodel").join("1").join("model.py"))
            .await
            .unwrap();
        assert_eq!(content, "def predict(x): return 'B'\n");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_model_package_existing_version_without_force_is_409() {
        let tmp = std::env::temp_dir().join(format!("lite-server-pkg-409-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let app = test_router(test_app_state(tmp.clone()));
        let boundary = "----pkg409boundary";
        let upload = |force: bool| {
            let app = app.clone();
            let data = data.clone();
            async move {
                app.oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!(
                            "/v2/repository/models/mymodel/upload?load=false&force={}",
                            force
                        ))
                        .header(
                            "content-type",
                            format!("multipart/form-data; boundary={}", boundary),
                        )
                        .body(Body::from(multipart_body(
                            boundary,
                            "mymodel_v1.lma",
                            &data,
                        )))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let response = upload(false).await;
        assert_eq!(response.status(), StatusCode::OK);

        // The manifest version (1) is already on disk: model-level upload
        // follows the same overwrite guard as the versioned endpoint.
        let response = upload(false).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);

        let response = upload(true).await;
        assert_eq!(response.status(), StatusCode::OK);

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_delete_and_multipart_upload_serialize_to_a_defined_outcome() {
        let tmp = std::env::temp_dir().join(format!("lite-server-delrace-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let app = test_router(test_app_state(tmp.clone()));
        let boundary = "----delraceboundary";
        let upload = |data: &'static [u8], force: bool| {
            let app = app.clone();
            async move {
                app.oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!(
                            "/v2/repository/models/mymodel/versions/1/upload?load=false&force={}",
                            force
                        ))
                        .header(
                            "content-type",
                            format!("multipart/form-data; boundary={}", boundary),
                        )
                        .body(Body::from(multipart_body(boundary, "model.py", data)))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let response = upload(b"def predict(x): return 'A'\n", false).await;
        assert_eq!(response.status(), StatusCode::OK);

        // Race the delete against a re-upload (force: the version may still
        // exist when the upload wins the lock).
        let app2 = app.clone();
        let delete = async move {
            app2.oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/v2/models/mymodel/versions/1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
        };
        let (rd, ru) = tokio::join!(delete, upload(b"def predict(x): return 'B'\n", true));
        assert_eq!(
            rd.status(),
            StatusCode::OK,
            "delete must not error under the lock"
        );
        assert_eq!(
            ru.status(),
            StatusCode::OK,
            "upload must not error under the lock"
        );

        // Two defined outcomes: delete won (dir gone) or upload won (dir
        // holds exactly the new content). Anything else is a mixed state.
        let dir = tmp.join("mymodel").join("1");
        if dir.exists() {
            let content = tokio::fs::read_to_string(dir.join("model.py"))
                .await
                .unwrap();
            assert_eq!(
                content, "def predict(x): return 'B'\n",
                "upload won: exact new content"
            );
        }

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_upload_lma_retains_artifact_in_artifacts_dir() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-lma-retain-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let boundary = "----lmatestboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &data);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        // F10a: the original .lma must be retained byte-identically in
        // <repo>/.artifacts/{name}_v{version}.lma (downloads can then
        // serve it back without repacking and keep the author signature).
        let retained = tmp.join(".artifacts").join("mymodel_v1.lma");
        assert!(retained.exists(), "original artifact must be retained");
        let retained_bytes = tokio::fs::read(&retained).await.unwrap();
        assert_eq!(
            retained_bytes, data,
            "retained artifact must be byte-identical"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== H1: unpack subprocess timeout =====

    /// A hung unpack must be killed after the timeout (H1) instead of
    /// holding the upload forever. Uses a fake interpreter so the test
    /// does not touch the process-global python resolution env vars.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_run_unpack_times_out_hung_process() {
        use std::os::unix::fs::PermissionsExt;

        let tmp =
            std::env::temp_dir().join(format!("lite-server-unpack-timeout-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        // A "python" that never returns.
        let fake_py = tmp.join("fake-python");
        tokio::fs::write(&fake_py, "#!/bin/sh\nsleep 60\n")
            .await
            .unwrap();
        tokio::fs::set_permissions(&fake_py, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let lma = tmp.join("fake.lma");
        tokio::fs::write(&lma, "not a zip").await.unwrap();
        let dest = tmp.join("out");

        let result = run_unpack(
            fake_py.to_str().unwrap(),
            &lma,
            &dest,
            Some("1"),
            std::time::Duration::from_millis(500),
        )
        .await;

        let err = result.expect_err("unpack must fail on timeout");
        match err {
            AppError::Internal(msg) => {
                assert!(msg.contains("timed out"), "unexpected message: {}", msg);
            }
            _ => panic!("expected Internal timeout error"),
        }

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== Batch 2: F1/F2/F4/F6/F11b =====

    fn test_app_state_with_config(repo_path: std::path::PathBuf, config: Config) -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo_path.clone(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            worker_manager,
            inference_queue,
            config,
            repo_path,
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    /// F1: single-file downloads must carry a Content-Length header equal
    /// to the file size (streaming enables it; whole-buffer responses
    /// don't need it and don't set it).
    #[tokio::test]
    async fn test_download_single_file_has_content_length() {
        let tmp = std::env::temp_dir().join(format!("lite-server-dl-cl-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        let content = b"def predict(x): return x\n".to_vec();
        tokio::fs::write(model_dir.join("model.py"), &content)
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=model.py")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let content_length = response
            .headers()
            .get("content-length")
            .expect("F1: Content-Length header required")
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert_eq!(content_length, content.len() as u64);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), content.as_slice(), "body bytes must match");

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// F1: whole-directory .lma downloads must also carry Content-Length.
    /// serial(download_tmp): this test creates a `lite-server-download-*`
    /// dir in the SHARED system temp; the semaphore-leak test scans that
    /// prefix — they must not interleave.
    #[tokio::test]
    #[serial_test::serial(download_tmp)]
    async fn test_download_lma_has_content_length() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-dl-lma-cl-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "def predict(x): return x\n")
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let content_length = response
            .headers()
            .get("content-length")
            .expect("F1: Content-Length header required for .lma downloads")
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            content_length,
            body.len() as u64,
            "Content-Length must match the .lma byte size"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// F6: `?file=` pointing at a directory must be a 400, not an Io 500.
    #[tokio::test]
    async fn test_download_file_targeting_directory_is_400() {
        let tmp = std::env::temp_dir().join(format!("lite-server-dl-dir-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(model_dir.join("subdir"))
            .await
            .unwrap();
        tokio::fs::write(model_dir.join("model.py"), "x = 1")
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=subdir")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "directory download must be 400, got {:?}",
            response.status()
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// F6: `?file=` that does not exist must be a 404, not an Io 500.
    #[tokio::test]
    async fn test_download_nonexistent_file_is_404() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-dl-missing-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "x = 1")
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download?file=missing.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::NOT_FOUND,
            "missing file download must be 404, got {:?}",
            response.status()
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// F2: the pack temp dir must be removed once the response body stream
    /// is consumed (the .lma file lives inside it, so cleanup is bound to
    /// the stream's end via the guard). Unit-level so the assertion polls
    /// only this test's own dir — an HTTP-level test would race the temp
    /// dirs of parallel download tests.
    #[tokio::test]
    async fn test_lma_download_body_cleans_tmp_on_completion() {
        use futures::StreamExt;

        let tmp = std::env::temp_dir().join(format!("lite-server-dl-body-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();
        let file_path = tmp.join("mymodel_v1.lma");
        tokio::fs::write(&file_path, b"artifact-bytes")
            .await
            .unwrap();
        let file = tokio::fs::File::open(&file_path).await.unwrap();

        {
            let mut body = LmaDownloadBody {
                inner: tokio_util::io::ReaderStream::new(file),
                _cleanup: DownloadCleanup(tmp.clone()),
            };
            while body.next().await.is_some() {}
            // Dropped here — the guard schedules the dir removal.
        }

        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
        while tmp.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "F2: download temp dir must be cleaned after the stream ends"
            );
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }
    }

    /// F11b: uploads exceeding `server.max_upload_bytes` must be 413.
    #[tokio::test]
    async fn test_upload_exceeding_max_upload_bytes_is_413() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-max-upload-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let mut config = Config::default();
        config.server.max_upload_bytes = Some(64);
        let state = test_app_state_with_config(tmp.clone(), config);
        let app = test_router(state);

        let boundary = "----maxuploadboundary";
        let body = multipart_body(boundary, "model.py", &[b'x'; 1024]);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "oversized upload must be 413, got {:?}",
            response.status()
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// F11b: the declared unpacked total must be USABLE, not merely parsed.
    #[test]
    fn declared_unpacked_bytes_requires_a_usable_size() {
        let manifest: Value = serde_json::from_str(
            r#"{"files":{"1/a":{"size":10,"sha256":"x"},"1/b":{"size":5,"sha256":"y"}}}"#,
        )
        .unwrap();
        assert_eq!(declared_unpacked_bytes(&manifest), Some(15));

        // No `files` object, an empty one, or entries declaring no bytes: the
        // unpacked total is unknown — not zero.
        assert_eq!(declared_unpacked_bytes(&json!({})), None);
        assert_eq!(declared_unpacked_bytes(&json!({"files": {}})), None);
        assert_eq!(
            declared_unpacked_bytes(&json!({"files": {"1/a": {"sha256": "x"}}})),
            None
        );
        assert_eq!(
            declared_unpacked_bytes(&json!({"files": {"1/a": {"size": 0, "sha256": ""}}})),
            None
        );
    }

    /// F11b: cap enforcement — a declaration over the cap is 413, an
    /// unmeasurable one is a hard failure (never a pass).
    #[tokio::test]
    async fn unpacked_size_cap_rejects_over_cap_and_unmeasurable_manifests() {
        let tmp = std::env::temp_dir().join(format!("lite-server-size-cap-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();
        let manifest_path = tmp.join("manifest.json");

        tokio::fs::write(
            &manifest_path,
            r#"{"files":{"1/a":{"size":5000,"sha256":"x"}}}"#,
        )
        .await
        .unwrap();
        assert!(matches!(
            enforce_unpacked_size_cap(&manifest_path, 1000).await,
            Err(AppError::PayloadTooLarge {
                actual_size: Some(5000),
                ..
            })
        ));

        tokio::fs::write(
            &manifest_path,
            r#"{"files":{"1/a":{"size":10,"sha256":"x"}}}"#,
        )
        .await
        .unwrap();
        assert!(enforce_unpacked_size_cap(&manifest_path, 1000)
            .await
            .is_ok());

        // No usable declaration → fail closed, naming the cap.
        tokio::fs::write(&manifest_path, r#"{"files":{}}"#)
            .await
            .unwrap();
        match enforce_unpacked_size_cap(&manifest_path, 1000).await {
            Err(AppError::Validation(msg)) => {
                assert!(msg.contains("max_upload_bytes"), "{msg}")
            }
            other => panic!("expected a validation error, got {other:?}"),
        }
        tokio::fs::write(&manifest_path, "not json").await.unwrap();
        assert!(enforce_unpacked_size_cap(&manifest_path, 1000)
            .await
            .is_err());
        tokio::fs::remove_file(&manifest_path).await.unwrap();
        assert!(enforce_unpacked_size_cap(&manifest_path, 1000)
            .await
            .is_err());

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// F11b end-to-end: an artifact whose manifest declares no files at all
    /// must fail the upload when the cap is configured — it used to read as
    /// "declared 0 ≤ cap" and commit.
    #[tokio::test]
    async fn upload_with_unmeasurable_manifest_is_rejected_when_capped() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-size-nofiles-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_empty_fixture_lma(&tmp, "mymodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let mut config = Config::default();
        config.server.max_upload_bytes = Some(1024);
        let state = test_app_state_with_config(tmp.clone(), config);
        let app = test_router(state);

        let boundary = "----sizelessboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &data);
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "an unmeasurable declaration must not read as 'under the cap'"
        );
        let _body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(
            !tmp.join("mymodel").join("1").exists(),
            "a rejected upload must leave no committed version"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== F8: model-level upload =====

    #[tokio::test]
    async fn test_model_level_upload_lma_places_files_and_reports_real_load() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-upload-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "2").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = Router::new()
            .route(
                "/v2/repository/models/:model_name/upload",
                axum::routing::post(upload_model_package_handler),
            )
            .with_state(state);

        let boundary = "----mluploadboundary";
        let body = multipart_body(boundary, "mymodel_v2.lma", &data);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let resp_body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&resp_body).unwrap();
        // Version comes from the manifest, not the URL.
        assert_eq!(json["version"], "2", "{json}");

        // Files land at {name}/{v}/model.py — no nesting.
        assert!(tmp.join("mymodel").join("2").join("model.py").exists());
        assert!(!tmp.join("mymodel").join("2").join("2").exists());
        // F10a applies to the model-level path too.
        assert!(tmp.join(".artifacts").join("mymodel_v2.lma").exists());

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_model_level_upload_rejects_name_mismatch() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-upload-nm-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "othermodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = Router::new()
            .route(
                "/v2/repository/models/:model_name/upload",
                axum::routing::post(upload_model_package_handler),
            )
            .with_state(state);

        let boundary = "----mluploadnmboundary";
        let body = multipart_body(boundary, "othermodel_v1.lma", &data);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/upload")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "manifest.name mismatch must be 400"
        );
        // Nothing landed.
        assert!(
            !tmp.join("mymodel").exists(),
            "no model dir on name mismatch"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_model_level_upload_rejects_raw_files() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-upload-raw-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = Router::new()
            .route(
                "/v2/repository/models/:model_name/upload",
                axum::routing::post(upload_model_package_handler),
            )
            .with_state(state);

        let boundary = "----mluploadrawboundary";
        let body = multipart_body(boundary, "model.py", b"def predict(x): return x");

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/upload")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "raw files must be rejected"
        );
        let resp_body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&resp_body).to_string();
        assert!(
            text.contains("versions/"),
            "error must point at the versioned endpoint: {text}"
        );
        assert!(!tmp.join("mymodel").exists());

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== F9: model-level download =====

    async fn model_dl_state(tmp: &std::path::Path) -> Arc<AppState> {
        let (state, registry) = test_app_state_with_registry(tmp.to_path_buf());
        for v in ["1", "2"] {
            let dir = tmp.join("mymodel").join(v);
            tokio::fs::create_dir_all(&dir).await.unwrap();
            tokio::fs::write(dir.join("model.py"), format!("VERSION {v} CONTENT\n"))
                .await
                .unwrap();
            registry
                .register(
                    "mymodel",
                    v,
                    crate::config::ModelConfig::default(),
                    crate::registry::types::ModelType::LitAPI,
                    dir,
                )
                .unwrap();
            registry.mark_ready("mymodel", v).unwrap();
        }
        registry.activate_version("mymodel", "2").unwrap();
        state
    }

    async fn model_dl_body(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8_lossy(&bytes).to_string()
    }

    #[tokio::test]
    async fn test_model_level_download_bare_targets_active_version() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-dl-bare-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();
        let state = model_dl_state(&tmp).await;

        let response = download_model_package_handler(
            State(state),
            Path("mymodel".to_string()),
            ApiQuery(ModelDownloadQuery {
                file: Some("model.py".to_string()),
                version: None,
            }),
            crate::http::handlers::admin::audit_tests::test_cx(),
            axum::http::HeaderMap::new(),
        )
        .await
        .expect("model-level download must succeed");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = model_dl_body(response).await;
        assert!(
            body.contains("VERSION 2"),
            "bare download must target the active version, got {body}"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_model_level_download_explicit_version_overrides_active() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-dl-ver-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();
        let state = model_dl_state(&tmp).await;

        let response = download_model_package_handler(
            State(state),
            Path("mymodel".to_string()),
            ApiQuery(ModelDownloadQuery {
                file: Some("model.py".to_string()),
                version: Some("1".to_string()),
            }),
            crate::http::handlers::admin::audit_tests::test_cx(),
            axum::http::HeaderMap::new(),
        )
        .await
        .expect("model-level download must succeed");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = model_dl_body(response).await;
        assert!(
            body.contains("VERSION 1"),
            "explicit ?version= must override the active version, got {body}"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_model_level_download_without_active_or_version_is_404() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-dl-404-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();
        let state = test_app_state(tmp.clone());

        let err = download_model_package_handler(
            State(state),
            Path("mymodel".to_string()),
            ApiQuery(ModelDownloadQuery {
                file: None,
                version: None,
            }),
            crate::http::handlers::admin::audit_tests::test_cx(),
            axum::http::HeaderMap::new(),
        )
        .await
        .expect_err("no active version and no ?version= must 404");
        assert_eq!(
            err.http_status(),
            axum::http::StatusCode::NOT_FOUND,
            "{err:?}"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== F10b: original-artifact passthrough + drift patch =====

    #[tokio::test]
    async fn test_download_serves_retained_artifact_byte_identical() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-f10b-artifacts-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        // Upload an .lma (F10a retains it in .artifacts/).
        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let original = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);
        let boundary = "----f10buploadboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &original);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // Download must serve the ORIGINAL bytes (no repack — signature
        // and zip structure preserved).
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let downloaded = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            downloaded.as_ref(),
            original.as_slice(),
            "download must serve the retained artifact byte-identical"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_download_serves_root_placed_artifact() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-f10b-root-{}", std::process::id()));
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "x = 1")
            .await
            .unwrap();

        // An ops-placed artifact at the repo root (scanner auto-unpack
        // layout) — download must serve it as-is.
        let placed = b"PLACED-ORIGINAL-BYTES".to_vec();
        tokio::fs::write(tmp.join("mymodel_v1.lma"), &placed)
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let downloaded = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(downloaded.as_ref(), placed.as_slice());

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    #[tokio::test]
    async fn test_raw_upload_drops_stale_artifact() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-f10b-drift-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        // Upload an .lma first (creates .artifacts/ + root-copy scenario).
        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let original = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state.clone());
        let boundary = "----f10bdriftboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &original);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(tmp.join(".artifacts").join("mymodel_v1.lma").exists());

        // A raw upload replaces the version content — the stale original
        // artifact must go (drift patch), so downloads repack from disk.
        // Explicit force: the .lma upload above already committed version 1.
        let boundary2 = "----f10bdriftrawboundary";
        let body2 = multipart_body(boundary2, "model.py", b"def predict(x): return 'NEW'\n");
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false&force=true")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary2),
                    )
                    .body(Body::from(body2))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !tmp.join(".artifacts").join("mymodel_v1.lma").exists(),
            "raw upload must drop the stale retained artifact"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== H1/H2: download subprocess timeout + shared semaphore =====

    /// H1: a hung pack subprocess must be killed (bounded wait), not held
    /// open forever.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_run_pack_times_out_hung_process() {
        use std::os::unix::fs::PermissionsExt;

        let tmp =
            std::env::temp_dir().join(format!("lite-server-pack-timeout-{}", std::process::id()));
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        // A "python" that never returns.
        let fake_py = tmp.join("fake-python");
        tokio::fs::write(&fake_py, "#!/bin/sh\nsleep 60\n")
            .await
            .unwrap();
        tokio::fs::set_permissions(&fake_py, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "x = 1")
            .await
            .unwrap();
        let out = tmp.join("out");

        let result = run_pack(
            fake_py.to_str().unwrap(),
            &model_dir,
            "1",
            &out,
            std::time::Duration::from_millis(500),
        )
        .await;

        let err = result.expect_err("pack must fail on timeout");
        match err {
            AppError::Internal(msg) => {
                assert!(msg.contains("timed out"), "unexpected message: {}", msg);
            }
            _ => panic!("expected Internal timeout error"),
        }

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// H2/C7: the shared file-op semaphore permits exactly 4 concurrent
    /// subprocesses — the 5th acquire with a short timeout must fail
    /// (starvation protection). The hold window is tiny so parallel tests
    /// queue briefly rather than failing.
    #[tokio::test]
    // serial(download_tmp): exhausts the GLOBAL file-op semaphore — must
    // not interleave with the other permit-holding / tmp-scanning tests.
    #[serial_test::serial(download_tmp)]
    async fn test_file_op_semaphore_bounds_concurrency() {
        let timeout = std::time::Duration::from_secs(120);
        let permits = [
            acquire_file_op_permit(timeout).await.expect("permit 1"),
            acquire_file_op_permit(timeout).await.expect("permit 2"),
            acquire_file_op_permit(timeout).await.expect("permit 3"),
            acquire_file_op_permit(timeout).await.expect("permit 4"),
        ];
        let fifth = acquire_file_op_permit(std::time::Duration::from_millis(50)).await;
        assert!(
            fifth.is_err(),
            "the 5th concurrent file-op must be refused after the acquire timeout"
        );
        drop(permits);
        // Capacity is restored after release.
        let _ = acquire_file_op_permit(timeout)
            .await
            .expect("permit must be available again after release");
    }

    /// F4: downloads must emit a `control_plane` audit record with
    /// action=download and the model/version fields.
    #[test]
    fn download_emits_structured_audit() {
        use crate::http::handlers::admin::audit_tests;

        let fields = audit_tests::run_captured(|| async {
            let tmp =
                std::env::temp_dir().join(format!("lite-server-dl-audit-{}", std::process::id()));
            let model_dir = tmp.join("mymodel").join("1");
            tokio::fs::create_dir_all(&model_dir).await.unwrap();
            tokio::fs::write(model_dir.join("model.py"), "x = 1")
                .await
                .unwrap();

            let state = test_app_state(tmp.clone());
            let _resp = download_model_handler(
                State(state),
                Path(("mymodel".to_string(), "1".to_string())),
                ApiQuery(DownloadQuery {
                    file: Some("model.py".to_string()),
                }),
                crate::http::context::HttpContext::from(crate::request_context::RequestContext {
                    request_id: "audit-rid".to_string(),
                    client_ip: "127.0.0.1".to_string(),
                    trace_cx: opentelemetry::Context::new(),
                    protocol: crate::callback::Protocol::Http,
                    principal: None,
                }),
                axum::http::HeaderMap::new(),
            )
            .await
            .expect("download must succeed");

            let _ = tokio::fs::remove_dir_all(&tmp).await;
        });
        assert_eq!(
            fields
                .iter()
                .find(|(n, _)| n == "action")
                .map(|(_, v)| v.as_str()),
            Some("download"),
            "{fields:?}"
        );
        assert_eq!(
            fields
                .iter()
                .find(|(n, _)| n == "model")
                .map(|(_, v)| v.as_str()),
            Some("mymodel"),
            "{fields:?}"
        );
    }

    // ===== Audit 2026-08-14: defect reproductions (batches 0-2) =====

    /// Build a multipart body carrying multiple file fields.
    fn multipart_body_multi(boundary: &str, parts: &[(&str, &[u8])]) -> Vec<u8> {
        let mut body = Vec::new();
        for (filename, data) in parts {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\n\
                     Content-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n\
                     Content-Type: application/octet-stream\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(data);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        body
    }

    /// Audit B1 (scope assumption): the .lma branch builds the staging path
    /// from the RAW multipart filename (`staging.join(&filename)`) — multer
    /// does not sanitize it, so a `../` filename escapes the staging dir and
    /// writes attacker bytes outside it (the raw-file branch sanitizes via
    /// `Path::file_name`; the .lma branch must apply the same rule). Here the
    /// escape lands in the repo root, where the scanner would later treat a
    /// valid .lma as an auto-unpack candidate.
    #[tokio::test]
    async fn test_upload_lma_filename_traversal_cannot_escape_staging() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-lma-traversal-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = test_router(state);

        let boundary = "----traversalboundary";
        let body = multipart_body(boundary, "../escaped_upload.lma", b"not a zip");

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        // The garbage payload fails unpack either way; the security
        // invariant is that nothing was written outside the staging dir.
        assert_ne!(response.status(), StatusCode::OK);
        assert!(
            !tmp.join("escaped_upload.lma").exists(),
            "filename traversal wrote a file outside the staging area"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Audit B1 (model-level variant): upload_model_package_handler has its
    /// own `staging.join(&filename)` site with the same missing sanitize.
    #[tokio::test]
    async fn test_model_level_upload_lma_filename_traversal_cannot_escape_staging() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-traversal-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = Router::new()
            .route(
                "/v2/repository/models/:model_name/upload",
                axum::routing::post(upload_model_package_handler),
            )
            .with_state(state);

        let boundary = "----mltraversalboundary";
        let body = multipart_body(boundary, "../escaped_ml_upload.lma", b"not a zip");

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/upload")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_ne!(response.status(), StatusCode::OK);
        assert!(
            !tmp.join("escaped_ml_upload.lma").exists(),
            "filename traversal wrote a file outside the staging area"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Audit B2 (ordering assumption): the F10a artifact retention runs
    /// BEFORE the size cap is enforced — a .lma that exceeds
    /// max_upload_bytes is rejected with 413, yet its artifact has already
    /// been copied into .artifacts/. A rejected upload must retain nothing:
    /// the orphan would be served back by F10b as the version's truth even
    /// though the upload never committed.
    #[tokio::test]
    async fn test_upload_oversize_lma_does_not_retain_artifact() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-lma-oversize-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "1").await;
        let data = tokio::fs::read(&lma).await.unwrap();
        assert!(data.len() as u64 > 64, "fixture must exceed the test cap");

        let mut config = Config::default();
        config.server.max_upload_bytes = Some(64);
        let state = test_app_state_with_config(tmp.clone(), config);
        let app = test_router(state);

        let boundary = "----oversizeboundary";
        let body = multipart_body(boundary, "mymodel_v1.lma", &data);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/versions/1/upload?load=false")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert!(
            !tmp.join(".artifacts").join("mymodel_v1.lma").exists(),
            "a rejected (413) upload must not retain an artifact"
        );
        assert!(
            !tmp.join("mymodel").exists(),
            "a rejected (413) upload must not place model files"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Audit B2 (model-level variant): a valid .lma first field is unpacked
    /// and retained in .artifacts/; when a LATER field is rejected (raw
    /// files are not accepted model-level), the request fails but the
    /// artifact copy survives — an orphan the commit never produced.
    #[tokio::test]
    async fn test_model_level_upload_failure_after_unpack_leaves_no_artifact() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-ml-orphan-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        let lma = pack_fixture_lma(&tmp, "mymodel", "2").await;
        let data = tokio::fs::read(&lma).await.unwrap();

        let state = test_app_state(tmp.clone());
        let app = Router::new()
            .route(
                "/v2/repository/models/:model_name/upload",
                axum::routing::post(upload_model_package_handler),
            )
            .with_state(state);

        let boundary = "----mlorphanboundary";
        let body = multipart_body_multi(
            boundary,
            &[
                ("mymodel_v2.lma", data.as_slice()),
                ("model.py", b"def predict(x): return x\n"),
            ],
        );

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v2/repository/models/mymodel/upload")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "raw files are rejected model-level"
        );
        assert!(
            !tmp.join(".artifacts").join("mymodel_v2.lma").exists(),
            "a failed upload must not retain an artifact"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Audit B4 (resource assumption): the download handler creates its
    /// pack temp dir BEFORE acquiring the file-op semaphore, and the
    /// acquire's `?` early-return has no cleanup — a semaphore-timeout
    /// rejection leaks a `lite-server-download-*` dir (F2 mandated cleanup
    /// on every early-return). Exhaust the permits, then a download with a
    /// tiny acquire timeout is refused; no new temp dir may remain.
    #[tokio::test]
    #[serial_test::serial(download_tmp)]
    async fn test_download_semaphore_timeout_leaves_no_tmp_residue() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-dl-semleak-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        let model_dir = tmp.join("mymodel").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "def predict(x): return x\n")
            .await
            .unwrap();

        let mut config = Config::default();
        config.tunables.unpack_timeout_secs = 0.05;
        let state = test_app_state_with_config(tmp.clone(), config);
        let app = test_router(state);

        let temp = std::env::temp_dir();
        let before: std::collections::BTreeSet<String> = std::fs::read_dir(&temp)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.starts_with("lite-server-download-"))
            .collect();

        // Hold all four permits so the handler's acquire times out.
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

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/repository/models/mymodel/versions/1/download")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        drop(permits);

        assert_eq!(
            response.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "acquire timeout must reject the download"
        );

        // The cleanup guard's removal is spawned from Drop, so poll briefly.
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        loop {
            let after: std::collections::BTreeSet<String> = std::fs::read_dir(&temp)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|n| n.starts_with("lite-server-download-"))
                .collect();
            let leaked: Vec<String> = after.difference(&before).cloned().collect();
            if leaked.is_empty() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "semaphore-timeout rejection leaked temp dirs: {leaked:?}"
            );
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Audit R2 (pipe-drain ordering, H1 helper): `wait_child_bounded`
    /// waits for child exit BEFORE draining the piped stdout/stderr. A
    /// child that writes more than the OS pipe buffer (~64KB) blocks on
    /// write and never exits, so the bounded wait always escalates to the
    /// timeout kill — a healthy but chatty pack/unpack subprocess is
    /// reported as "timed out" and killed. wait_with_output-style draining
    /// (concurrent reads) is the correct shape; the timeout must bound the
    /// whole wait+drain, not just wait().
    ///
    /// Budget rationale: the guarded regression DEADLOCKS forever (child
    /// blocked on a full pipe), so any finite timeout still catches it; the
    /// healthy path's runtime scales with machine load, hence a generous
    /// 30s budget (a fixed 5s flaked under full-suite load) and only 256
    /// KiB of output (still far beyond the pipe buffer).
    #[cfg(unix)]
    #[tokio::test]
    async fn test_run_unpack_completes_for_chatty_child() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = std::env::temp_dir().join(format!(
            "lite-server-unpack-chatty-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = tokio::fs::remove_dir_all(&tmp).await;
        tokio::fs::create_dir_all(&tmp).await.unwrap();

        // A "python" that writes 256 KiB to stderr (far beyond the pipe
        // buffer) and then exits 0 — a healthy but verbose child.
        let fake_py = tmp.join("fake-python");
        tokio::fs::write(
            &fake_py,
            "#!/bin/sh\nhead -c 262144 /dev/zero >&2\nexit 0\n",
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake_py, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let lma = tmp.join("fake.lma");
        tokio::fs::write(&lma, "not a zip").await.unwrap();
        let dest = tmp.join("out");

        let result = run_unpack(
            fake_py.to_str().unwrap(),
            &lma,
            &dest,
            Some("1"),
            std::time::Duration::from_secs(30),
        )
        .await;

        assert!(
            result.is_ok(),
            "a child that exits 0 after writing >pipe-buffer output must \
             complete, not be killed as 'timed out': {result:?}"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    // ===== F1: whole-model delete serializes against in-flight uploads =====

    /// delete_model_core holds the model WRITE guard; finalize_upload holds
    /// a READ guard across commit + auto-load. A delete must wait for the
    /// in-flight upload instead of interleaving with it.
    #[tokio::test]
    async fn test_delete_model_waits_for_inflight_upload_read_guard() {
        let tmp = std::env::temp_dir().join(format!("lite-server-f1wait-{}", std::process::id()));
        let model_dir = tmp.join("f1model").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();
        tokio::fs::write(model_dir.join("model.py"), "x = 1")
            .await
            .unwrap();

        let state = test_app_state(tmp.clone());
        // Simulate an in-flight finalize_upload: the model READ guard is
        // held across commit + auto-load.
        let model_lock = model_op_lock("f1model");
        let read_guard = model_lock.read().await;

        let state2 = state.clone();
        let delete = tokio::spawn(async move {
            crate::http::handlers::admin::delete_model_core(
                &state2,
                &state2.access_control,
                None,
                crate::callback::Protocol::Http,
                "f1model",
                false,
            )
            .await
        });

        // The delete must block on the WRITE guard while the read guard is
        // held — it must not slip past the in-flight upload.
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !delete.is_finished(),
            "delete_model_core must wait for the in-flight upload's read guard"
        );
        assert!(tmp.join("f1model").exists());

        drop(read_guard);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), delete)
            .await
            .expect("delete must proceed once the read guard is dropped")
            .unwrap();
        assert!(result.is_ok(), "delete failed: {:?}", result.err());
        assert!(!tmp.join("f1model").exists());

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }

    /// Lock-order smoke test: model lock first, then the version mutex —
    /// never the reverse.
    #[tokio::test]
    async fn test_model_then_version_lock_order_smoke() {
        let model_lock = model_op_lock("lockordersmoke");
        let model_guard = model_lock.read().await;
        let version_lock = version_op_lock("lockordersmoke", "1").await;
        let version_guard = version_lock.lock().await;
        drop(version_guard);
        drop(model_guard);
        // A writer must then get in (write-preferring, no deadlock).
        let _write = tokio::time::timeout(std::time::Duration::from_secs(5), model_lock.write())
            .await
            .expect("write guard must be acquirable after readers release");
    }

    // ===== F2: atomic artifact retention =====

    /// A failed retention copy (missing source) must leave nothing at the
    /// served artifact name and no temp residue — a partial copy would
    /// otherwise be served forever by resolve_download_source.
    #[tokio::test]
    async fn test_retain_artifact_failed_copy_leaves_no_residue() {
        let tmp = std::env::temp_dir().join(format!("lite-server-f2retain-{}", std::process::id()));
        let artifacts = tmp.join(".artifacts");
        tokio::fs::create_dir_all(&artifacts).await.unwrap();

        let missing = tmp.join("missing.lma");
        let result = retain_artifact(&missing, &artifacts, "mymodel_v1.lma").await;
        assert!(result.is_err(), "copy from a missing source must fail");
        assert!(
            !artifacts.join("mymodel_v1.lma").exists(),
            "a failed copy must never appear at the served artifact name"
        );
        let mut entries = tokio::fs::read_dir(&artifacts).await.unwrap();
        assert!(
            entries.next_entry().await.unwrap().is_none(),
            "no tmp residue may remain in .artifacts"
        );

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }
}
