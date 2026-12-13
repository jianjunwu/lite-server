use crate::config::ReadinessPolicy;
use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::state::AppState;
use crate::metrics::prometheus;
use crate::registry::types::WorkerStatus;
use ::prometheus::Encoder as _;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderName, StatusCode},
    response::{IntoResponse, Json, Response},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

// ===== Health =====

/// Liveness: the process is up — deliberately checks nothing else (no
/// models/ZMQ/DB) so a model failure never cascades into a pod restart. Once
/// draining, it returns 503 so a liveness-based LB stops sending traffic
/// during the drain window (the process is still alive, just retiring).
pub async fn livez_handler(State(state): State<Arc<AppState>>) -> Response {
    if state.draining.load(std::sync::atomic::Ordering::Relaxed) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "draining"})),
        )
            .into_response();
    }
    Json(json!({"status": "alive"})).into_response()
}

/// Readiness: follows `health.readiness_policy`.
///
/// - `any` (default): 200 while at least one version can serve (Ready or
///   Impaired); a single failed model never takes readiness down.
/// - `all`: 200 only when every loaded version can serve. Pending/Loading/
///   WarmingUp/Failed/Degraded versions make it not-ready and are listed in
///   `not_serving`.
///
/// It also returns 503 once draining — readiness is the primary signal the LB
/// uses to stop routing to this instance.
pub async fn readyz_handler(State(state): State<Arc<AppState>>) -> Response {
    if state.draining.load(std::sync::atomic::Ordering::Relaxed) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "draining", "reason": "graceful shutdown in progress"})),
        )
            .into_response();
    }
    let policy = state.config.health.readiness_policy;
    let status = state.registry.server_status();
    let serving = match policy {
        // An empty registry has nothing to serve, so `all` must not be
        // vacuously ready.
        ReadinessPolicy::Any => status.has_serving(),
        ReadinessPolicy::All => {
            !status.entries.is_empty() && status.entries.iter().all(|e| e.status.is_serving())
        }
    };
    if serving {
        return (
            StatusCode::OK,
            Json(json!({"status": "ready", "models": status.serving_model_names()})),
        )
            .into_response();
    }
    match policy {
        ReadinessPolicy::Any => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "not_ready", "reason": "no models available"})),
        )
            .into_response(),
        ReadinessPolicy::All => {
            let not_serving: Vec<String> = status
                .entries
                .iter()
                .filter(|e| !e.status.is_serving())
                .map(|e| format!("{}/{}", e.name, e.version))
                .collect();
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "status": "not_ready",
                    "reason": "not all models serving",
                    "not_serving": not_serving,
                })),
            )
                .into_response()
        }
    }
}

/// Startup: 503 while any version is Pending/Loading/WarmingUp so slow model
/// loads don't trip liveness (pair with K8s startupProbe.failureThreshold).
///
/// A version that terminated in `Failed` is no longer initializing, but it
/// also never serves. If the failed load left nothing serving, report 503
/// `failed` so a startup probe does not declare success while no traffic can
/// be handled. When another version still serves, stay 200 `started` (with
/// the failed versions listed) — a single failed sibling must not restart-loop
/// a partially serving server.
pub async fn startupz_handler(State(state): State<Arc<AppState>>) -> Response {
    let admin = state.admin();
    let pending = admin.startup_pending();
    if !pending.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "initializing", "pending": pending})),
        )
            .into_response();
    }
    let failed = admin.startup_failed();
    if failed.is_empty() {
        return (StatusCode::OK, Json(json!({"status": "started"}))).into_response();
    }
    if admin.readiness().serving {
        (
            StatusCode::OK,
            Json(json!({"status": "started", "failed": failed})),
        )
            .into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "failed", "failed": failed})),
        )
            .into_response()
    }
}

/// Combined summary: always 200 (informational), per-version status and
/// loaded_at. `status` mirrors the readyz predicate.
pub async fn health_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let summary = state.admin().health_summary();
    // Per-version entries grouped under their model, carrying the
    // active_version pointer; the use case owns the grouping.
    let models: Vec<Value> = summary
        .models
        .iter()
        .map(|m| {
            let versions: Vec<Value> = m
                .versions
                .iter()
                .map(|v| {
                    let worker_slots: Vec<Value> = v
                        .worker_slots
                        .iter()
                        .map(|slot| {
                            json!({
                                "worker_id": slot.worker_id,
                                // Lowercase to match the version `status`
                                // vocabulary; the worker enum's serde form is
                                // PascalCase and is not the HTTP contract.
                                "status": match &slot.status {
                                    WorkerStatus::Starting => "starting",
                                    WorkerStatus::Ready => "ready",
                                    WorkerStatus::Busy => "busy",
                                    WorkerStatus::Stopped => "stopped",
                                    _ => "unknown",
                                },
                                "pid": slot.pid,
                                "dead": slot.dead,
                                "ejected": slot.ejected,
                            })
                        })
                        .collect();
                    json!({
                        "version": v.version,
                        "status": v.status,
                        "workers": v.workers,
                        "worker_slots": worker_slots,
                        "loaded_at": v.loaded_at,
                        // KServe ModelStatus: failure reason when status == failed.
                        "last_failure": v.last_failure,
                    })
                })
                .collect();
            json!({
                "name": m.name,
                "active_version": m.active_version,
                "versions": versions,
            })
        })
        .collect();
    Json(json!({
        "status": if summary.serving { "ready" } else { "not_ready" },
        "models": models,
    }))
}

// ===== Info =====

pub async fn info_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let loaded: Vec<String> = state
        .admin()
        .loaded_model_versions()
        .iter()
        .map(|(n, v)| format!("{}/{}", n, v))
        .collect();
    // Uptime derives from the gauge `gather_metrics`/startup seed; 0 until the
    // process-start value is written (a very early scrape).
    let start = prometheus::PROCESS_START_TIME_SECONDS.get();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let uptime_seconds = if start > 0.0 && now >= start {
        (now - start) as u64
    } else {
        0
    };
    Json(json!({
        "server": "lite-server",
        "version": env!("CARGO_PKG_VERSION"),
        "build": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": uptime_seconds,
        "loaded_models": loaded,
    }))
}

// ===== Metrics =====

/// Encoded `/metrics` payload plus the headers its negotiation chose.
pub struct MetricsOutput {
    pub body: Vec<u8>,
    pub content_type: &'static str,
    /// `Some("gzip")` when the client accepted gzip.
    pub content_encoding: Option<&'static str>,
}

/// Encode the Prometheus registry for `GET /metrics`.
///
/// Negotiation is intentionally simple: any `application/openmetrics-text`
/// media range selects the OpenMetrics text format, and a non-zero gzip entry
/// in `Accept-Encoding` (or a wildcard) compresses the encoded bytes. The
/// default stays the Prometheus text format the server has always served.
///
/// # Errors
/// Returns a human-readable string when the encoder or the gzip writer fails.
pub fn encode_metrics(
    accept: Option<&str>,
    accept_encoding: Option<&str>,
) -> Result<MetricsOutput, String> {
    // Keep the scrape-time process-metric refresh that gather_metrics does.
    prometheus::refresh_process_metrics();
    let families = prometheus::REGISTRY.gather();
    let openmetrics =
        accept.is_some_and(|value| media_range_matches(value, "application/openmetrics-text"));
    let mut body = Vec::new();
    ::prometheus::TextEncoder::new()
        .encode(&families, &mut body)
        .map_err(|e| e.to_string())?;
    if openmetrics {
        // The pinned prometheus crate has no OpenMetrics encoder. Its classic
        // text exposition is a valid OpenMetrics payload apart from the
        // mandatory terminator, so terminate it explicitly rather than pulling
        // in a second metrics stack.
        if !body.ends_with(b"\n") {
            body.push(b'\n');
        }
        body.extend_from_slice(b"# EOF\n");
    }
    let content_type = if openmetrics {
        "application/openmetrics-text; version=1.0.0; charset=utf-8"
    } else {
        "text/plain; charset=utf-8"
    };
    let content_encoding = accepts_gzip(accept_encoding).then_some("gzip");
    if content_encoding.is_some() {
        body = gzip_encode(&body)?;
    }
    Ok(MetricsOutput {
        body,
        content_type,
        content_encoding,
    })
}

/// True when `header` lists `target` as a media range (parameters ignored).
fn media_range_matches(header: &str, target: &str) -> bool {
    header.split(',').any(|part| {
        part.split(';')
            .next()
            .map(str::trim)
            .is_some_and(|name| name.eq_ignore_ascii_case(target))
    })
}

/// True when the client accepts gzip. `gzip;q=0` is an explicit refusal;
/// `*` accepts any encoding, so it counts.
fn accepts_gzip(header: Option<&str>) -> bool {
    let Some(header) = header else {
        return false;
    };
    header.split(',').any(|part| {
        let mut pieces = part.split(';');
        let name = pieces.next().unwrap_or("").trim();
        let matches = name.eq_ignore_ascii_case("gzip") || name == "*";
        if !matches {
            return false;
        }
        !pieces.any(|param| {
            param
                .trim()
                .strip_prefix("q=")
                .and_then(|value| value.parse::<f32>().ok())
                .is_some_and(|q| q <= 0.0)
        })
    })
}

fn gzip_encode(input: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(input).map_err(|e| e.to_string())?;
    encoder.finish().map_err(|e| e.to_string())
}

pub async fn metrics_handler(headers: HeaderMap) -> Response {
    let accept = headers.get("accept").and_then(|v| v.to_str().ok());
    let accept_encoding = headers.get("accept-encoding").and_then(|v| v.to_str().ok());
    let Ok(encoded) = encode_metrics(accept, accept_encoding) else {
        let mut response = Response::new(axum::body::Body::empty());
        *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        return response;
    };
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", encoded.content_type);
    if let Some(encoding) = encoded.content_encoding {
        builder = builder
            .header("content-encoding", encoding)
            .header("vary", "accept-encoding");
    }
    // The headers above are static and valid, so this cannot fail in
    // practice; degrade to an empty 500 instead of panicking.
    builder
        .body(axum::body::Body::from(encoded.body))
        .unwrap_or_else(|_| {
            let mut response = Response::new(axum::body::Body::empty());
            *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            response
        })
}

// ===== Timeline =====

#[derive(Debug, Deserialize)]
pub struct TimelineQuery {
    /// Server-side downsampling — keep every Nth point (anchored at the
    /// latest). Absent/1 = full resolution.
    step: Option<usize>,
}

fn parse_step(query: &TimelineQuery) -> Result<usize, AppError> {
    match query.step {
        None => Ok(1),
        Some(0) => Err(AppError::InvalidQueryParam(
            "step must be a positive integer".to_string(),
        )),
        Some(n) => Ok(n),
    }
}

/// Retention-window headers — X-Timeline-Coverage (max_points x
/// interval, seconds) lets clients clamp selectable time ranges honestly;
/// X-Timeline-Interval is the point spacing needed to pick a step.
fn timeline_headers() -> [(HeaderName, String); 2] {
    let timeline = &crate::metrics::aggregator::TIMELINE;
    [
        (
            HeaderName::from_static("x-timeline-coverage"),
            timeline.coverage_secs().to_string(),
        ),
        (
            HeaderName::from_static("x-timeline-interval"),
            timeline.sample_interval_secs().to_string(),
        ),
    ]
}

/// # Errors
/// Returns `AppError::InvalidQueryParam` when `step` is zero.
pub async fn timeline_handler(
    Query(query): Query<TimelineQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let step = parse_step(&query)?;
    let snapshots: Vec<_> = crate::metrics::aggregator::TIMELINE
        .all_snapshots()
        .await
        .into_iter()
        .map(|mut snap| {
            snap.entries = crate::metrics::aggregator::downsample_entries(snap.entries, step);
            snap
        })
        .collect();
    Ok((timeline_headers(), Json(json!({ "snapshots": snapshots }))))
}

async fn timeline_json(model_name: &str, version: &str, step: usize) -> impl IntoResponse {
    let entries = crate::metrics::aggregator::TIMELINE
        .get_timeline(model_name, version)
        .await;
    let entries = crate::metrics::aggregator::downsample_entries(entries, step);
    (
        timeline_headers(),
        Json(json!({
            "model": model_name,
            "version": version,
            "entries": entries,
        })),
    )
}

/// Bare timeline = the active version (the old default was the literal
/// string "1" regardless of what is actually active).
///
/// # Errors
/// Returns `AppError::Validation` when the model name is invalid,
/// `AppError::InvalidQueryParam` when `step` is zero, or
/// `AppError::ModelNotFound` when the model has no active version.
pub async fn timeline_model_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
    Query(query): Query<TimelineQuery>,
) -> Result<impl IntoResponse, ApiError> {
    crate::validation::model_id(&model_name)?;
    let step = parse_step(&query)?;
    let version = state
        .admin()
        .active_version(&model_name)
        .ok_or_else(|| AppError::ModelNotFound(format!("{} has no active version", model_name)))?;
    Ok(timeline_json(&model_name, &version, step).await)
}

/// Versioned timeline = the explicit version.
///
/// # Errors
/// Returns `AppError::Validation` when the model name or version is invalid,
/// or `AppError::InvalidQueryParam` when `step` is zero.
pub async fn timeline_model_version_handler(
    Path((model_name, version)): Path<(String, String)>,
    Query(query): Query<TimelineQuery>,
) -> Result<impl IntoResponse, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    let step = parse_step(&query)?;
    Ok(timeline_json(&model_name, &version, step).await)
}

// ===== Alerts =====

pub async fn alerts_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let alerts = state
        .alert_engine
        .evaluate(&crate::metrics::aggregator::TIMELINE)
        .await;
    Json(json!({ "alerts": alerts }))
}

// ===== Accelerator =====

/// Latest worker-reported accelerator reading per (device, accel). Read-only
/// and model-agnostic (device-scoped data carries no model label); empty
/// array until a model reports via the Metrics piggyback channel.
pub async fn accelerator_handler() -> impl IntoResponse {
    Json(json!(crate::metrics::accelerator::latest()))
}

// ===== Version Compare =====

/// # Errors
/// Returns `AppError::Validation` when the model name is invalid, or
/// `AppError::ModelNotFound` when the model has no timeline data.
pub async fn compare_versions_handler(
    Path(model_name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    match crate::metrics::aggregator::VersionComparator::compare(
        &crate::metrics::aggregator::TIMELINE,
        &model_name,
    )
    .await
    {
        Some(comp) => Ok(Json(json!(comp))),
        None => Err(
            AppError::ModelNotFound(format!("No timeline data for model {}", model_name)).into(),
        ),
    }
}

#[cfg(test)]
mod startupz_tests {
    use super::*;
    use crate::config::{Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::sync::atomic::AtomicBool;

    fn test_state() -> Arc<AppState> {
        test_state_with_policy(ReadinessPolicy::Any)
    }

    fn test_state_with_policy(policy: ReadinessPolicy) -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        let mut config = Config::default();
        config.health.readiness_policy = policy;
        Arc::new(AppState::new(
            registry,
            worker_manager,
            queue,
            config,
            std::path::PathBuf::new(),
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    fn register(state: &AppState, model: &str, version: &str) {
        state
            .registry
            .register(
                model,
                version,
                ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
    }

    async fn call(state: &Arc<AppState>) -> (StatusCode, Value) {
        let resp = startupz_handler(State(state.clone())).await;
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 8192).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    /// Pending versions keep the probe 503 `initializing` regardless of any
    /// failed sibling.
    #[tokio::test]
    async fn startupz_pending_is_initializing_503() {
        let state = test_state();
        register(&state, "slow", "1"); // stays Pending
        register(&state, "bad", "1");
        state.registry.mark_failed("bad", "1", "boom").unwrap();

        let (status, body) = call(&state).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "initializing");
        assert_eq!(body["pending"], json!(["slow/1"]));
    }

    /// A failed load with nothing serving must not report startup success.
    #[tokio::test]
    async fn startupz_failed_with_nothing_serving_is_503() {
        let state = test_state();
        register(&state, "bad", "1");
        state.registry.mark_failed("bad", "1", "boom").unwrap();

        let (status, body) = call(&state).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "failed");
        assert_eq!(body["failed"], json!(["bad/1"]));
        assert!(body.get("pending").is_none());
    }

    /// A failed version next to a serving one keeps the probe green (no
    /// restart loop), but reports the failure.
    #[tokio::test]
    async fn startupz_failed_with_serving_version_is_200() {
        let state = test_state();
        register(&state, "ok", "1");
        state.registry.mark_ready("ok", "1").unwrap();
        register(&state, "bad", "1");
        state.registry.mark_failed("bad", "1", "boom").unwrap();

        let (status, body) = call(&state).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "started");
        assert_eq!(body["failed"], json!(["bad/1"]));
    }

    /// No pending and no failed versions keeps the historical response shape.
    #[tokio::test]
    async fn startupz_nothing_pending_or_failed_is_200_started() {
        let state = test_state();
        register(&state, "ok", "1");
        state.registry.mark_ready("ok", "1").unwrap();

        let (status, body) = call(&state).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "started");
        assert!(body.get("failed").is_none());
        assert!(body.get("pending").is_none());
    }

    // ===== /readyz readiness policy =====

    async fn call_readyz(state: &Arc<AppState>) -> (StatusCode, Value) {
        let resp = readyz_handler(State(state.clone())).await;
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 8192).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    fn ready_and_failed(policy: ReadinessPolicy) -> Arc<AppState> {
        let state = test_state_with_policy(policy);
        register(&state, "ok", "1");
        state.registry.mark_ready("ok", "1").unwrap();
        register(&state, "bad", "1");
        state.registry.mark_failed("bad", "1", "boom").unwrap();
        state
    }

    /// `any` (default): one serving version is enough, as before.
    #[tokio::test]
    async fn readyz_any_policy_is_ready_with_one_serving_version() {
        let state = ready_and_failed(ReadinessPolicy::Any);
        let (status, body) = call_readyz(&state).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ready");
        assert_eq!(body["models"], json!(["ok"]));
    }

    /// `all`: the failed sibling takes readiness down and is reported.
    #[tokio::test]
    async fn readyz_all_policy_is_not_ready_with_a_failed_version() {
        let state = ready_and_failed(ReadinessPolicy::All);
        let (status, body) = call_readyz(&state).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "not_ready");
        assert_eq!(body["reason"], "not all models serving");
        assert_eq!(body["not_serving"], json!(["bad/1"]));
    }

    /// `all`: Impaired still serves, so a partially-impaired version keeps
    /// readiness green.
    #[tokio::test]
    async fn readyz_all_policy_accepts_impaired_versions() {
        let state = test_state_with_policy(ReadinessPolicy::All);
        register(&state, "ok", "1");
        state
            .registry
            .set_status("ok", "1", crate::registry::types::VersionStatus::Impaired)
            .unwrap();
        let (status, body) = call_readyz(&state).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ready");
    }

    /// `all`: a version still loading is listed as not serving.
    #[tokio::test]
    async fn readyz_all_policy_lists_loading_versions() {
        let state = test_state_with_policy(ReadinessPolicy::All);
        register(&state, "ok", "1");
        state.registry.mark_ready("ok", "1").unwrap();
        register(&state, "slow", "1"); // stays Pending
        let (status, body) = call_readyz(&state).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["not_serving"], json!(["slow/1"]));
    }

    /// `all` on an empty registry is not vacuously ready.
    #[tokio::test]
    async fn readyz_all_policy_empty_registry_is_not_ready() {
        let state = test_state_with_policy(ReadinessPolicy::All);
        let (status, body) = call_readyz(&state).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["reason"], "not all models serving");
        assert_eq!(body["not_serving"], json!([]));
    }

    /// Draining wins over both policies.
    #[tokio::test]
    async fn readyz_draining_is_503_under_any_policy() {
        for policy in [ReadinessPolicy::Any, ReadinessPolicy::All] {
            let state = test_state_with_policy(policy);
            register(&state, "ok", "1");
            state.registry.mark_ready("ok", "1").unwrap();
            state
                .draining
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let (status, body) = call_readyz(&state).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body["status"], "draining");
        }
    }

    // ===== /info =====

    #[tokio::test]
    async fn info_reports_build_and_uptime() {
        let state = test_state();
        register(&state, "ok", "1");
        state.registry.mark_ready("ok", "1").unwrap();
        let resp = info_handler(State(state.clone())).await.into_response();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 8192).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["server"], "lite-server");
        assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(body["build"], env!("CARGO_PKG_VERSION"));
        assert!(
            body["uptime_seconds"].as_u64().is_some(),
            "uptime_seconds must be a non-negative integer, got {}",
            body["uptime_seconds"]
        );
        assert_eq!(body["loaded_models"], json!(["ok/1"]));
    }
}

// ===== /metrics encoding =====

#[cfg(test)]
mod metrics_encoding_tests {
    use super::*;

    fn register_once() {
        let _ = prometheus::register_metrics();
    }

    fn gunzip(bytes: &[u8]) -> Vec<u8> {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(bytes);
        let mut out = Vec::new();
        decoder.read_to_end(&mut out).expect("valid gzip stream");
        out
    }

    #[test]
    fn default_is_prometheus_text() {
        register_once();
        let out = encode_metrics(None, None).expect("encode");
        assert_eq!(out.content_type, "text/plain; charset=utf-8");
        assert!(out.content_encoding.is_none());
        let text = std::str::from_utf8(&out.body).expect("utf-8");
        assert!(text.contains("liteserver_info"), "registry body expected");
    }

    #[test]
    fn openmetrics_is_negotiated() {
        register_once();
        let out = encode_metrics(Some("application/openmetrics-text; version=1.0.0"), None)
            .expect("encode");
        assert!(out.content_type.starts_with("application/openmetrics-text"));
        let text = std::str::from_utf8(&out.body).expect("utf-8");
        assert!(
            text.trim_end().ends_with("# EOF"),
            "OpenMetrics output must end with # EOF"
        );
    }

    #[test]
    fn gzip_is_applied_and_round_trips() {
        register_once();
        let plain = encode_metrics(None, None).expect("plain");
        let gz = encode_metrics(None, Some("gzip, deflate")).expect("gzip");
        assert_eq!(gz.content_encoding, Some("gzip"));
        assert_ne!(gz.body, plain.body, "body must be compressed");
        // Process metrics (CPU seconds and the like) can advance between the
        // two encodes, so compare the decoded contents for validity rather
        // than byte equality with the plain body.
        let decoded = gunzip(&gz.body);
        let text = std::str::from_utf8(&decoded).expect("utf-8");
        assert!(text.contains("liteserver_info"), "gzip must round-trip");
    }

    #[test]
    fn gzip_q_zero_is_refused_and_wildcard_is_accepted() {
        register_once();
        let refused = encode_metrics(None, Some("gzip;q=0")).expect("encode");
        assert!(refused.content_encoding.is_none());
        let wildcard = encode_metrics(None, Some("*")).expect("encode");
        assert_eq!(wildcard.content_encoding, Some("gzip"));
    }
}
