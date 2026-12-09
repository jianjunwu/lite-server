//! Repository index: `POST /v2/repository/index`.
//!
//! Lives in its own module because `admin.rs` sits on the file-size
//! baseline. The response keeps the historical `{"models":[...]}` wrapper
//! and every pre-existing field; the readiness join adds `state` and
//! `reason` per row. The optional request body is Triton's
//! `{"ready": bool}` filter, parsed strictly: anything that is not an
//! empty/whitespace body or a JSON object with an optional boolean `ready`
//! is a 400.

use crate::application::admin::{RepositoryIndexEntry, RepositoryIndexState};
use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::state::AppState;
use axum::{body::Bytes, extract::State, response::Json};
use serde_json::{json, Value};
use std::sync::Arc;

/// Request body for `POST /v2/repository/index`. `ready` defaults to
/// false (no filter); unknown fields are rejected so a typo like
/// `"readiness"` cannot silently return the unfiltered index.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepositoryIndexRequest {
    #[serde(default)]
    pub ready: bool,
}

/// Empty and whitespace-only bodies keep the historical no-filter
/// behavior — every existing caller POSTs with no body. Anything else must
/// be a strict JSON object; `null`, a bare string/number, wrong-typed
/// `ready`, unknown fields, and malformed JSON are all 400.
fn parse_index_request(body: &[u8]) -> Result<RepositoryIndexRequest, AppError> {
    let trimmed = body
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .map(|start| &body[start..])
        .unwrap_or(&[]);
    if trimmed.is_empty() {
        return Ok(RepositoryIndexRequest::default());
    }
    // serde would happily read a JSON array as a positional struct; the
    // contract is an object, so gate on the first byte before parsing.
    if trimmed[0] != b'{' {
        return Err(AppError::InvalidRequestBody(
            "repository index body must be a JSON object".into(),
        ));
    }
    serde_json::from_slice(trimmed)
        .map_err(|e| AppError::InvalidRequestBody(format!("invalid repository index body: {e}")))
}

fn index_row_json(entry: &RepositoryIndexEntry) -> Value {
    let mut row = json!({
        "name": entry.name,
        "version": entry.version,
        "path": entry.path,
        "has_config": entry.has_config,
        "type": entry.kind.as_str(),
        "state": entry.state.as_str(),
        "reason": entry.reason,
    });
    if let Some(source) = &entry.artifact_source {
        row["artifact_source"] = json!(source);
    }
    row
}

/// # Errors
/// Returns `AppError::InvalidRequestBody` when the body is neither empty
/// nor a strict `{"ready": bool}` object.
pub async fn repository_index_handler(
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let request = parse_index_request(&body)?;
    let mut entries = state.admin().repository_index().await;
    // The ready filter lives here, at the transport edge: the engine always
    // reports the full joined index, and `ready=false`/absent means "no
    // filter" — Triton's filter semantics inside the wrapped shape.
    if request.ready {
        entries.retain(|e| e.state == RepositoryIndexState::Ready);
    }
    let models: Vec<Value> = entries.iter().map(index_row_json).collect();
    Ok(Json(json!({"models": models})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::sync::atomic::AtomicBool;

    fn state_with_repo(repo: &std::path::Path) -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo.to_path_buf(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            worker_manager,
            inference_queue,
            Config::default(),
            repo.to_path_buf(),
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    fn unique_repo(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "lite-server-index-handler-{}-{}-{}",
            tag,
            std::process::id(),
            uuid::Uuid::new_v4()
        ))
    }

    /// Repository with one READY version (registered + marked ready), one
    /// disk-only version, and a same-named `.lma` artifact.
    async fn seeded_state(tag: &str) -> (Arc<AppState>, std::path::PathBuf) {
        let repo = unique_repo(tag);
        for version in ["1", "2"] {
            let dir = repo.join("mymodel").join(version);
            tokio::fs::create_dir_all(&dir).await.unwrap();
            tokio::fs::write(dir.join("model.py"), "x = 1")
                .await
                .unwrap();
        }
        tokio::fs::write(repo.join("mymodel.lma"), b"fake")
            .await
            .unwrap();
        let state = state_with_repo(&repo);
        state
            .registry
            .register(
                "mymodel",
                "1",
                ModelConfig::default(),
                ModelType::LitAPI,
                repo.join("mymodel").join("1"),
            )
            .unwrap();
        state.registry.mark_ready("mymodel", "1").unwrap();
        state.registry.force_pin_active_version("mymodel", "1");
        (state, repo)
    }

    async fn index(state: Arc<AppState>, body: &[u8]) -> Result<Value, ApiError> {
        let Json(value) =
            repository_index_handler(State(state), Bytes::copy_from_slice(body)).await?;
        Ok(value)
    }

    #[test]
    fn parse_accepts_empty_and_whitespace_bodies_as_no_filter() {
        for body in [&b""[..], b"   ", b"\n\t \r\n"] {
            let request = parse_index_request(body).expect("empty body must parse");
            assert!(!request.ready, "empty body must not filter");
        }
    }

    #[test]
    fn parse_accepts_only_a_strict_ready_object() {
        assert!(!parse_index_request(b"{}").unwrap().ready);
        assert!(parse_index_request(b"{\"ready\": true}").unwrap().ready);
        assert!(!parse_index_request(b"{\"ready\": false}").unwrap().ready);
        assert!(
            !parse_index_request(b" { \"ready\": false } ")
                .unwrap()
                .ready
        );
    }

    #[test]
    fn parse_rejects_every_non_object_or_non_bool_shape() {
        for body in [
            &b"null"[..],
            b"\"text\"",
            b"123",
            b"[true]",
            b"{\"ready\": null}",
            b"{\"ready\": \"true\"}",
            b"{\"ready\": 1}",
            b"{\"unknown\": true}",
            b"{\"ready\": true, \"extra\": 1}",
            b"{\"ready\":",
            b"not json",
        ] {
            let err =
                parse_index_request(body).expect_err(&format!("body {body:?} must be rejected"));
            assert!(
                matches!(err, AppError::InvalidRequestBody(_)),
                "body {body:?} must map to InvalidRequestBody, got {err:?}"
            );
        }
    }

    /// The empty-body response preserves the wrapper and every
    /// pre-existing field while adding state/reason.
    #[tokio::test]
    async fn empty_body_preserves_wrapper_and_legacy_fields() {
        let (state, repo) = seeded_state("legacy").await;
        let value = index(state, b"").await.unwrap();

        let models = value["models"].as_array().expect("wrapped models array");
        assert_eq!(models.len(), 3, "{value}");
        let ready_row = models
            .iter()
            .find(|m| m["name"] == "mymodel" && m["version"] == "1")
            .expect("registered version row");
        assert!(
            ready_row["path"].is_string(),
            "legacy path field: {ready_row}"
        );
        assert_eq!(ready_row["has_config"], false);
        assert_eq!(ready_row["type"], "litapi");
        assert_eq!(ready_row["state"], "READY");
        assert_eq!(ready_row["reason"], "");

        let disk_row = models
            .iter()
            .find(|m| m["name"] == "mymodel" && m["version"] == "2")
            .expect("disk-only version row");
        assert_eq!(disk_row["state"], "UNAVAILABLE");
        assert_eq!(disk_row["reason"], "not loaded");

        let artifact_row = models
            .iter()
            .find(|m| m["type"] == "artifact")
            .expect("artifact row");
        assert_eq!(artifact_row["name"], "mymodel");
        assert_eq!(artifact_row["version"], Value::Null);
        assert!(artifact_row["artifact_source"].is_string());
        assert_eq!(
            artifact_row["state"], "UNAVAILABLE",
            "the artifact must not inherit READY from the same-named active version"
        );
        assert_eq!(artifact_row["reason"], "not loaded");

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }

    #[tokio::test]
    async fn ready_filter_keeps_only_serving_rows() {
        let (state, repo) = seeded_state("filter").await;

        let filtered = index(state.clone(), b"{\"ready\": true}").await.unwrap();
        let models = filtered["models"].as_array().unwrap();
        assert_eq!(models.len(), 1, "only the READY row survives: {filtered}");
        assert_eq!(models[0]["version"], "1");
        assert_eq!(models[0]["state"], "READY");

        for body in [&b""[..], b"{}", b"{\"ready\": false}", b"  "] {
            let unfiltered = index(state.clone(), body).await.unwrap();
            assert_eq!(
                unfiltered["models"].as_array().unwrap().len(),
                3,
                "body {body:?} must return the full index"
            );
        }

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }

    #[tokio::test]
    async fn invalid_bodies_are_400() {
        let (state, repo) = seeded_state("badbody").await;
        for body in [
            &b"null"[..],
            b"\"text\"",
            b"42",
            b"{\"ready\": null}",
            b"{\"ready\": \"yes\"}",
            b"{\"nope\": 1}",
            b"{\"ready\": tru",
        ] {
            let err = index(state.clone(), body)
                .await
                .expect_err("invalid body must error");
            assert_eq!(
                err.http_status(),
                axum::http::StatusCode::BAD_REQUEST,
                "body {body:?}: {err:?}"
            );
        }
        let _ = tokio::fs::remove_dir_all(&repo).await;
    }
}
