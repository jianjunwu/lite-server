//! Bounded worker stderr log view.
//!
//! The engine captures both Python and Rust-native worker stderr into a small
//! process-global ring per worker. This read-only admin endpoint exposes the
//! retained tail for one model version, optionally filtered to one worker.

use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::handlers::ApiQuery;
use crate::http::state::AppState;
use crate::worker::log_buffer;
use axum::{
    extract::{Path, State},
    response::Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

/// Query parameters for the logs endpoint.
#[derive(Debug, Deserialize)]
pub struct LogsQuery {
    /// Restrict the response to one worker slot.
    pub worker_id: Option<u32>,
    /// Maximum lines to return; clamped to [`log_buffer::MAX_LIMIT`].
    pub limit: Option<usize>,
}

/// Latest captured worker log lines for one model version.
///
/// Unknown worker ids are not an error: the ring is simply absent, so the
/// response is an empty `lines` array. An unknown model version is a 404,
/// matching the other model-scoped admin leaves.
///
/// # Errors
/// Returns `AppError::Validation` for a malformed model name or version,
/// `AppError::ModelNotFound` when the version is not registered, or
/// `AppError::InvalidQueryParam` when `worker_id`/`limit` is not an integer.
pub async fn model_version_logs_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    ApiQuery(query): ApiQuery<LogsQuery>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    if state.registry.get(&model_name, Some(&version)).is_none() {
        return Err(AppError::ModelNotFound(format!("{model_name} version {version}")).into());
    }

    let limit = query.limit.unwrap_or(200).min(log_buffer::MAX_LIMIT);
    let lines: Vec<Value> = match query.worker_id {
        Some(worker_id) => {
            log_buffer::recent(&model_name, &version, Some(worker_id as usize), limit)
                .into_iter()
                .map(|record| {
                    json!({
                        "seq": record.seq,
                        "level": record.level,
                        "text": record.text,
                    })
                })
                .collect()
        }
        None => log_buffer::recent_tagged(&model_name, &version, limit)
            .into_iter()
            .map(|(worker_id, record)| {
                json!({
                    "worker_id": worker_id,
                    "seq": record.seq,
                    "level": record.level,
                    "text": record.text,
                })
            })
            .collect(),
    };

    Ok(Json(json!({
        "model": model_name,
        "version": version,
        "worker_id": query.worker_id,
        "lines": lines,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::http::state::AppState;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::get;
    use axum::Router;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    fn unique_name(prefix: &str) -> String {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        format!(
            "{prefix}-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn test_state() -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            worker_manager,
            inference_queue,
            Config::default(),
            std::path::PathBuf::new(),
            callback_runner,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    fn register(state: &AppState, model: &str, version: &str) {
        state
            .registry
            .register(
                model,
                version,
                Default::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        state.registry.mark_ready(model, version).unwrap();
    }

    async fn call(
        state: Arc<AppState>,
        model: &str,
        version: &str,
        worker_id: Option<u32>,
        limit: Option<usize>,
    ) -> Result<Json<Value>, ApiError> {
        model_version_logs_handler(
            State(state),
            Path((model.to_string(), version.to_string())),
            ApiQuery(LogsQuery { worker_id, limit }),
        )
        .await
    }

    #[tokio::test]
    async fn returns_lines_for_the_requested_worker() {
        let state = test_state();
        let model = unique_name("logs-happy");
        register(&state, &model, "1");
        log_buffer::push(&model, "1", 0, "INFO", "worker zero");
        log_buffer::push(&model, "1", 1, "ERROR", "worker one");

        let Json(body) = call(state, &model, "1", Some(1), None).await.unwrap();
        assert_eq!(body["model"], model);
        assert_eq!(body["version"], "1");
        assert_eq!(body["worker_id"], 1);
        let lines = body["lines"].as_array().unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["level"], "ERROR");
        assert_eq!(lines[0]["text"], "worker one");
        assert!(lines[0].get("worker_id").is_none());

        log_buffer::clear(&model, "1");
    }

    #[tokio::test]
    async fn without_a_worker_id_each_line_carries_its_worker() {
        let state = test_state();
        let model = unique_name("logs-all");
        register(&state, &model, "1");
        log_buffer::push(&model, "1", 4, "INFO", "four");
        log_buffer::push(&model, "1", 9, "WARN", "nine");

        let Json(body) = call(state, &model, "1", None, None).await.unwrap();
        assert!(body["worker_id"].is_null());
        let lines = body["lines"].as_array().unwrap();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["worker_id"], 4);
        assert_eq!(lines[1]["worker_id"], 9);

        log_buffer::clear(&model, "1");
    }

    #[tokio::test]
    async fn unknown_worker_returns_an_empty_buffer_not_an_error() {
        let state = test_state();
        let model = unique_name("logs-empty");
        register(&state, &model, "1");

        let Json(body) = call(state, &model, "1", Some(42), None).await.unwrap();
        assert_eq!(body["lines"].as_array().unwrap().len(), 0);

        log_buffer::clear(&model, "1");
    }

    #[tokio::test]
    async fn unknown_version_is_not_found() {
        let state = test_state();
        let model = unique_name("logs-missing");
        register(&state, &model, "1");

        let error = call(state, &model, "2", None, None).await.unwrap_err();
        assert!(matches!(error.0, AppError::ModelNotFound(_)));
    }

    #[tokio::test]
    async fn oversized_limit_is_clamped_instead_of_erroring() {
        let state = test_state();
        let model = unique_name("logs-limit");
        register(&state, &model, "1");
        log_buffer::push(&model, "1", 0, "INFO", "one");
        log_buffer::push(&model, "1", 0, "INFO", "two");

        let Json(body) = call(state, &model, "1", None, Some(usize::MAX))
            .await
            .unwrap();
        assert_eq!(body["lines"].as_array().unwrap().len(), 2);

        log_buffer::clear(&model, "1");
    }

    #[tokio::test]
    async fn non_numeric_limit_is_a_bad_request() {
        let app = Router::new()
            .route(
                "/v2/models/{model_name}/versions/{version}/logs",
                get(model_version_logs_handler),
            )
            .with_state(test_state());

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v2/models/m/versions/1/logs?limit=not-a-number")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
