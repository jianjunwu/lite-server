//! Triton model statistics endpoints (HTTP rendering of the engine's
//! transport-neutral stats facts).
//!
//! Mounted only at `GET /v2/models/:model_name/stats` (every loaded version)
//! and `GET /v2/models/:model_name/versions/:version/stats` (one version) —
//! Triton and tritonclient use `/stats` exclusively, so there is no
//! `/statistics` alias. Every number comes from
//! `AdminUseCase::model_stats`, the same facts the gRPC `GetModelStats` RPC
//! consumes; this module only shapes them into the Triton JSON envelope.
//!
//! Fields lite-server does not observe (`compute_input`, `compute_output`,
//! `cache_hit`, `cache_miss`, `response_stats`, `batch_stats`,
//! `memory_usage`) are rendered as zero values / empty containers — "not
//! observed", not measured zeros (docs/protocol.md states this explicitly).

use crate::application::admin::{OutcomeFacts, VersionStatsFacts};
use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::state::AppState;
use axum::{
    extract::{Path, State},
    response::Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// One stats block (`{"count": N, "ns": M}`) from the measured facts.
fn outcome_json(facts: &OutcomeFacts) -> Value {
    json!({"count": facts.count, "ns": facts.total_ns})
}

/// A block for a stage lite-server never measures: the zero shape keeps the
/// Triton envelope complete without fabricating a measurement.
fn unobserved_json() -> Value {
    json!({"count": 0, "ns": 0})
}

fn version_stats_json(model_name: &str, facts: &VersionStatsFacts) -> Value {
    json!({
        "name": model_name,
        "version": facts.version,
        // Epoch milliseconds of the most recent request end; Triton renders
        // "never inferred" as 0.
        "last_inference": facts.last_inference_ms.unwrap_or(0),
        "inference_count": facts.inference_count,
        "execution_count": facts.execution_count,
        "inference_stats": {
            "success": outcome_json(&facts.success),
            "fail": outcome_json(&facts.fail),
            "queue": outcome_json(&facts.queue),
            "compute_input": unobserved_json(),
            // Per worker attempt: a retried request contributes one sample
            // per attempt, so this is not per-request latency.
            "compute_infer": outcome_json(&facts.compute_infer),
            "compute_output": unobserved_json(),
            "cache_hit": unobserved_json(),
            "cache_miss": unobserved_json(),
        },
        "response_stats": {},
        "batch_stats": [],
        "memory_usage": [],
    })
}

/// All loaded versions of the model. The facts layer answers an unknown
/// model with an empty list (gRPC renders zero rows); HTTP must not present
/// that as success, so the empty list maps to the standard 404.
///
/// # Errors
/// Returns `AppError::Validation` when the model name is invalid, or
/// `AppError::ModelNotFound` when the model has no loaded version.
pub async fn model_stats_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    let facts = state.admin().model_stats(&model_name, None)?;
    if facts.is_empty() {
        return Err(AppError::ModelNotFound(model_name).into());
    }
    let rows: Vec<Value> = facts
        .iter()
        .map(|f| version_stats_json(&model_name, f))
        .collect();
    Ok(Json(json!({"model_stats": rows})))
}

/// One explicitly requested version.
///
/// # Errors
/// Returns `AppError::Validation` when the model name or version is invalid,
/// or `AppError::VersionNotFound` when the version is not loaded.
pub async fn model_stats_version_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    let facts = state.admin().model_stats(&model_name, Some(&version))?;
    let rows: Vec<Value> = facts
        .iter()
        .map(|f| version_stats_json(&model_name, f))
        .collect();
    Ok(Json(json!({"model_stats": rows})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    /// Zero-traffic shape: every measured block is a real zero, the
    /// unobserved blocks are zero/empty, and `last_inference` renders 0.
    #[tokio::test]
    async fn stats_handler_renders_the_triton_envelope_with_zero_traffic() {
        let _ = crate::metrics::prometheus::register_metrics();
        let state = super::super::admin::audit_tests::test_state("stats_shape_m");
        let Json(body) = model_stats_handler(State(state), Path("stats_shape_m".to_string()))
            .await
            .unwrap();
        let rows = body["model_stats"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "both loaded versions must appear");
        for row in rows {
            assert_eq!(row["name"], "stats_shape_m");
            assert!(row["version"] == "1" || row["version"] == "2");
            assert_eq!(row["last_inference"], 0);
            assert_eq!(row["inference_count"], 0);
            assert_eq!(row["execution_count"], 0);
            let stats = &row["inference_stats"];
            for block in [
                "success",
                "fail",
                "queue",
                "compute_input",
                "compute_infer",
                "compute_output",
                "cache_hit",
                "cache_miss",
            ] {
                assert_eq!(
                    stats[block],
                    json!({"count": 0, "ns": 0}),
                    "block {block} must be the zero shape"
                );
            }
            assert_eq!(row["response_stats"], json!({}));
            assert_eq!(row["batch_stats"], json!([]));
            assert_eq!(row["memory_usage"], json!([]));
        }
    }

    /// Recorded traffic shows up in the rendered numbers.
    #[tokio::test]
    async fn stats_handler_renders_recorded_outcomes() {
        let _ = crate::metrics::prometheus::register_metrics();
        let model = "stats_recorded_m";
        let state = super::super::admin::audit_tests::test_state(model);
        crate::metrics::prometheus::record_request_end(model, "1", "2xx", 0.100);
        crate::metrics::prometheus::record_request_end(model, "1", "4xx", 0.050);
        let Json(body) =
            model_stats_version_handler(State(state), Path((model.to_string(), "1".to_string())))
                .await
                .unwrap();
        let rows = body["model_stats"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "the versioned path returns exactly one row");
        let row = &rows[0];
        assert_eq!(row["version"], "1");
        assert_eq!(row["inference_count"], 2);
        assert_eq!(row["inference_stats"]["success"]["count"], 1);
        assert_eq!(row["inference_stats"]["success"]["ns"], 100_000_000u64);
        assert_eq!(row["inference_stats"]["fail"]["count"], 1);
        assert_eq!(row["inference_stats"]["fail"]["ns"], 50_000_000u64);
        assert!(
            row["last_inference"].as_u64().unwrap() > 0,
            "last_inference must be stamped after a request end"
        );
    }

    /// The facts layer answers an unknown model with an empty list; the HTTP
    /// surface must map that to 404, not to a successful empty envelope.
    #[tokio::test]
    async fn stats_handler_unknown_model_is_404_not_empty_success() {
        let state = super::super::admin::audit_tests::test_state("stats_known_m");
        let err = model_stats_handler(State(state), Path("stats_ghost_m".to_string()))
            .await
            .expect_err("unknown model must not return an empty 200");
        let response = err.into_response();
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn stats_version_handler_unknown_version_is_404() {
        let state = super::super::admin::audit_tests::test_state("stats_ver_m");
        let err = model_stats_version_handler(
            State(state),
            Path(("stats_ver_m".to_string(), "9".to_string())),
        )
        .await
        .expect_err("unknown version must 404");
        assert_eq!(
            err.into_response().status(),
            axum::http::StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn stats_handlers_reject_invalid_identifiers() {
        let state = super::super::admin::audit_tests::test_state("stats_id_m");
        let err = model_stats_handler(State(state.clone()), Path("bad name".to_string()))
            .await
            .expect_err("invalid model name");
        assert_eq!(
            err.into_response().status(),
            axum::http::StatusCode::BAD_REQUEST
        );
        let err = model_stats_version_handler(
            State(state),
            Path(("stats_id_m".to_string(), "v..1".to_string())),
        )
        .await
        .expect_err("invalid version");
        assert_eq!(
            err.into_response().status(),
            axum::http::StatusCode::BAD_REQUEST
        );
    }
}
