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

/// Startup: 503 while any version is Pending/Loading so slow model loads
/// don't trip liveness (pair with K8s startupProbe.failureThreshold).
pub async fn startupz_handler(State(state): State<Arc<AppState>>) -> Response {
    let pending = state.admin().startup_pending();
    if pending.is_empty() {
        (StatusCode::OK, Json(json!({"status": "started"}))).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "initializing", "pending": pending})),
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
