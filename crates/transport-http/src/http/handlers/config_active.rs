//! Unversioned model config read endpoint.
//!
//! `GET /v2/models/:model_name/config` resolves the model's ACTIVE version
//! through `AdminUseCase::active_version` — the same pointer inference
//! routing uses — and renders it through the versioned config path, so the
//! response is byte-identical in shape to the versioned GET: the same
//! redacted config.yaml wrapper and the same etag discipline. Triton
//! resolves the unversioned form against the numerically highest version;
//! with canary or weighted routing that version may receive no traffic at
//! all, so lite-server deliberately reports the version actually in effect
//! (docs/protocol.md, deviation ④).
//!
//! There is deliberately no unversioned PATCH: a write whose target moves
//! with the active pointer invites mutating the wrong version, so writes
//! stay on the explicit versioned route.

use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::state::AppState;
use axum::extract::{Path, State};
use axum::response::Json;
use serde_json::Value;
use std::sync::Arc;

/// # Errors
/// Returns `AppError::Validation` when the model name is invalid,
/// `AppError::ModelNotFound` when the model has no active version, or the
/// same errors as the versioned GET when the active version's on-disk
/// config.yaml cannot be read or parsed.
pub async fn model_config_active_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    let version = state
        .admin()
        .active_version(&model_name)
        .ok_or_else(|| AppError::ModelNotFound(model_name.clone()))?;
    Ok(Json(
        state
            .admin()
            .model_version_config_json(&model_name, &version)
            .await?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use serde_json::json;
    use std::path::{Path as FsPath, PathBuf};
    use std::sync::atomic::AtomicBool;

    fn test_state(repo_path: PathBuf) -> (Arc<AppState>, Arc<ModelRegistry>) {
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

    fn temp_repo(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("lite-config-active-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_config(repo: &FsPath, model: &str, version: &str, content: &str) {
        let dir = repo.join(model).join(version);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("config.yaml"), content).unwrap();
    }

    fn register(registry: &ModelRegistry, repo: &FsPath, model: &str, version: &str) {
        registry
            .register(
                model,
                version,
                ModelConfig::default(),
                ModelType::LitAPI,
                repo.join(model).join(version),
            )
            .unwrap();
    }

    async fn get(state: &Arc<AppState>, model: &str) -> Result<Json<Value>, ApiError> {
        model_config_active_handler(State(state.clone()), Path(model.to_string())).await
    }

    /// The deliberate deviation from Triton: with versions 1 and 2 on disk
    /// and the active pointer pinned to 1, the unversioned route must report
    /// version 1's config — not the highest-numbered version's.
    #[tokio::test]
    async fn resolves_the_active_version_not_the_highest() {
        let repo = temp_repo("active-not-highest");
        write_config(&repo, "m", "1", "max_batch_size: 1\n");
        write_config(&repo, "m", "2", "max_batch_size: 2\n");
        let (state, registry) = test_state(repo.clone());
        register(&registry, &repo, "m", "1");
        register(&registry, &repo, "m", "2");
        // `activate_version` refuses a not-Ready target; the pin is what the
        // handler reads, so the unit test seeds it directly.
        registry.force_pin_active_version("m", "1");

        let Json(out) = get(&state, "m").await.unwrap();
        assert_eq!(out["version"], json!("1"));
        assert_eq!(out["config"]["max_batch_size"], json!(1));

        let _ = std::fs::remove_dir_all(&repo);
    }

    /// The response must be exactly what the versioned GET serves for the
    /// active version — same wrapper, same redaction, same etag.
    #[tokio::test]
    async fn body_and_etag_match_the_versioned_get() {
        let repo = temp_repo("parity");
        write_config(
            &repo,
            "m",
            "1",
            "max_batch_size: 8\npolicies:\n  auth:\n    keys: [alpha, beta]\n",
        );
        write_config(&repo, "m", "2", "max_batch_size: 16\n");
        let (state, registry) = test_state(repo.clone());
        register(&registry, &repo, "m", "1");
        register(&registry, &repo, "m", "2");
        registry.force_pin_active_version("m", "2");

        let Json(unversioned) = get(&state, "m").await.unwrap();
        let versioned = state
            .admin()
            .model_version_config_json("m", "2")
            .await
            .unwrap();
        assert_eq!(unversioned, versioned);
        assert_eq!(unversioned["etag"].as_str().unwrap().len(), 16);

        // Redaction is inherited from the shared path, not re-implemented.
        registry.force_pin_active_version("m", "1");
        let Json(redacted) = get(&state, "m").await.unwrap();
        assert_eq!(
            redacted["config"]["policies"]["auth"]["keys"],
            json!(["***", "***"])
        );
        assert!(redacted["redacted"]
            .as_array()
            .unwrap()
            .contains(&json!("policies.auth.keys")));

        let _ = std::fs::remove_dir_all(&repo);
    }

    /// A model whose versions exist on disk but none is active has no
    /// "config in effect" — the standard 404, matching the versioned route's
    /// behavior for a missing version.
    #[tokio::test]
    async fn no_active_version_is_not_found() {
        let repo = temp_repo("no-active");
        write_config(&repo, "m", "1", "max_batch_size: 1\n");
        let (state, _registry) = test_state(repo.clone());

        let err = get(&state, "m").await.unwrap_err();
        assert!(matches!(err.0, AppError::ModelNotFound(_)));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn invalid_model_name_is_a_validation_error() {
        let repo = temp_repo("bad-name");
        let (state, _registry) = test_state(repo.clone());

        let err = get(&state, "../escape").await.unwrap_err();
        assert!(matches!(err.0, AppError::Validation(_)));

        let _ = std::fs::remove_dir_all(&repo);
    }
}
