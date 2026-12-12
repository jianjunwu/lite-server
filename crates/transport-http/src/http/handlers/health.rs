use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::state::AppState;
use crate::metrics::prometheus;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderName, StatusCode},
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

/// Readiness: 200 while at least one version can serve (Ready or Impaired);
/// 503 otherwise. A single failed model never takes readiness down. It also
/// returns 503 once draining — readiness is the primary signal the LB uses to
/// stop routing to this instance.
pub async fn readyz_handler(State(state): State<Arc<AppState>>) -> Response {
    if state.draining.load(std::sync::atomic::Ordering::Relaxed) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "draining", "reason": "graceful shutdown in progress"})),
        )
            .into_response();
    }
    let readiness = state.admin().readiness();
    if readiness.serving {
        (
            StatusCode::OK,
            Json(json!({"status": "ready", "models": readiness.serving_models})),
        )
            .into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "not_ready", "reason": "no models available"})),
        )
            .into_response()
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
                    json!({
                        "version": v.version,
                        "status": v.status,
                        "workers": v.workers,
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
    Json(json!({
        "server": "lite-server",
        "version": env!("CARGO_PKG_VERSION"),
        "loaded_models": loaded,
    }))
}

// ===== Metrics =====

pub async fn metrics_handler() -> impl IntoResponse {
    let body = prometheus::gather_metrics();
    // A valid static header and body cannot make the builder fail; fall back
    // to an empty 500 rather than panic on a theoretically infallible path.
    Response::builder()
        .header("content-type", "text/plain; charset=utf-8")
        .body(body)
        .unwrap_or_else(|_| {
            let mut response = Response::new(String::new());
            *response.status_mut() = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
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
        Arc::new(AppState::new(
            registry,
            worker_manager,
            queue,
            Config::default(),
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
}
