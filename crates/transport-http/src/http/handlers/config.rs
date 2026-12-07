//! Model version config read endpoint.
//!
//! Returns the version's config.yaml as a JSON tree of *file* values — keys
//! not written in the file do not appear (CLI/default overlays are a
//! load-time concern, not file content). Secret values are redacted, and an
//! etag over the file content supports optimistic concurrency for the PATCH.

pub use crate::application::admin::{ConfigPatchError, ConfigPatchMode, ConfigPatchRequest};
#[cfg(test)]
use crate::config::content_etag;
use crate::error::AppError;
use crate::http::api_error::ApiError;
use crate::http::state::AppState;
use axum::extract::{Path, State};
use axum::response::Json;
use serde_json::{json, Value};
use std::sync::Arc;

/// # Errors
/// Returns `AppError::Validation` when the model name or version is invalid,
/// `AppError::ModelNotFound` when the version is not registered, or
/// `AppError::Config` when the on-disk config.yaml cannot be parsed.
pub async fn model_version_config_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    Ok(Json(
        state
            .admin()
            .model_version_config_json(&model_name, &version)
            .await?,
    ))
}

// ===== Server (instance) config read =====

/// # Errors
/// Returns `AppError::Internal` when the effective server config cannot be
/// serialized to a JSON tree.
pub async fn server_config_handler(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(state.admin().server_config_json()?))
}

// ===== PATCH (write) =====

/// # Errors
/// Returns `AppError::Validation` when the model name or version is invalid,
/// or `AppError::ModelNotFound` when the version is not registered; etag
/// conflicts, invalid patches, and reload failures are rendered as 4xx
/// responses in the `Ok` arm, not as errors.
pub async fn model_version_config_patch_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    cx: crate::http::context::HttpContext,
    Json(req): Json<ConfigPatchRequest>,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse;
    crate::validation::model_id(&model_name)?;
    crate::validation::version_id(&version)?;
    match state
        .admin()
        .model_version_config_patch(&model_name, &version, &req)
        .await
    {
        Ok(out) => {
            crate::audit::control_plane(
                Some(&cx.inner),
                &state.access_control,
                crate::callback::Protocol::Http,
                "config_update",
                &model_name,
                Some(&version),
                &format!("mode={} reloaded={}", req.mode.as_str(), out["reloaded"]),
            );
            Ok(Json(out).into_response())
        }
        Err(ConfigPatchError::App(e)) => Err(e.into()),
        Err(ConfigPatchError::Conflict { current_etag }) => Ok((
            axum::http::StatusCode::CONFLICT,
            Json(json!({
                "error": {
                    "type": "conflict_error",
                    "message": "config.yaml changed since the provided etag; re-read and retry, or set force",
                    "code": "conflict",
                    "param": Value::Null,
                },
                "current_etag": current_etag,
            })),
        )
            .into_response()),
        Err(ConfigPatchError::Invalid { message, warnings }) => Ok((
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({
                "error": {
                    "type": "invalid_request_error",
                    "message": message,
                    "code": "invalid_parameter_value",
                    "param": Value::Null,
                },
                "warnings": warnings,
            })),
        )
            .into_response()),
        Err(ConfigPatchError::ReloadFailed { message, rolled_back, restored }) => Ok((
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({
                "error": {
                    "type": "invalid_request_error",
                    "message": if rolled_back {
                        format!("reload failed: {message}; config.yaml rolled back to the previous content")
                    } else {
                        format!("reload failed: {message}")
                    },
                    "code": "reload_failed",
                    "param": Value::Null,
                },
                "rolled_back": rolled_back,
                "restored": restored,
            })),
        )
            .into_response()),
        // ConfigPatchError is #[non_exhaustive]; a future variant fails
        // closed as a sanitized 500 until this mapping learns it.
        Err(e) => Err(AppError::Internal(e.to_string()).into()),
    }
}

/// The use-case implementation moved to `engine::application::admin`; keep
/// the crate-local names for the existing unit tests that drive it through a
/// composition `AppState`.
#[cfg(test)]
use crate::application::admin::{
    atomic_write, finish_apply_reload, merge_patch, redact_tree, write_prepared, PrepareOutcome,
    REDACTED, REDACTED_SUBTREES, SERVER_REDACTED_SUBTREES,
};

/// # Errors
/// Returns `AppError::ModelNotFound` when the version is not registered, or
/// `AppError::Config` when the on-disk config.yaml cannot be parsed.
pub async fn model_version_config_json(
    state: &AppState,
    model_name: &str,
    version: &str,
) -> Result<Value, AppError> {
    state
        .admin()
        .model_version_config_json(model_name, version)
        .await
}

/// # Errors
/// Returns `AppError::Internal` when the effective server config cannot be
/// serialized to a JSON tree.
pub fn server_config_json(state: &AppState) -> Result<Value, AppError> {
    state.admin().server_config_json()
}

/// # Errors
/// Returns [`ConfigPatchError::App`] (`ModelNotFound`/`Validation`/`Config`)
/// for identifier and lookup failures, [`ConfigPatchError::Conflict`] on a
/// stale `if_match` etag, [`ConfigPatchError::Invalid`] when the merged
/// config fails validation, and [`ConfigPatchError::ReloadFailed`] when the
/// apply_reload mode cannot bring the version back up.
pub async fn model_version_config_patch(
    state: &AppState,
    model_name: &str,
    version: &str,
    req: &ConfigPatchRequest,
) -> Result<Value, ConfigPatchError> {
    state
        .admin()
        .model_version_config_patch(model_name, version, req)
        .await
}

#[cfg(test)]
pub(crate) async fn prepare_config_patch(
    state: &AppState,
    model_name: &str,
    version: &str,
    req: &ConfigPatchRequest,
) -> Result<PrepareOutcome, ConfigPatchError> {
    state
        .admin()
        .prepare_config_patch(model_name, version, req)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::{Path as FsPath, PathBuf};
    use std::sync::atomic::AtomicBool;

    // ===== redaction unit tests =====

    #[test]
    fn redacts_auth_keys_subtree_preserving_count() {
        let mut v = json!({"policies": {"auth": {"keys": ["k1", "k2", "k3"]}}});
        let mut redacted = Vec::new();
        redact_tree("", &mut v, &mut redacted, REDACTED_SUBTREES);
        assert_eq!(v["policies"]["auth"]["keys"], json!(["***", "***", "***"]));
        assert_eq!(redacted, vec!["policies.auth.keys"]);
    }

    #[test]
    fn redacts_secret_leaf_keys_at_any_depth() {
        let mut v = json!({
            "api_key": "plain",
            "nested": {"client_secret": "s3cr3t", "API_KEY": "upper"},
            "list": [{"token_key": "in-array"}],
            "normal_key_like": {"key_size": 4}
        });
        let mut redacted = Vec::new();
        redact_tree("", &mut v, &mut redacted, REDACTED_SUBTREES);
        assert_eq!(v["api_key"], json!("***"));
        assert_eq!(v["nested"]["client_secret"], json!("***"));
        assert_eq!(v["nested"]["API_KEY"], json!("***"));
        assert_eq!(v["list"][0]["token_key"], json!("***"));
        // Non-secret leaf containing "key" but not matching the suffix rules.
        assert_eq!(v["normal_key_like"]["key_size"], json!(4));
        assert!(redacted.contains(&"api_key".to_string()));
        assert!(redacted.contains(&"nested.client_secret".to_string()));
        assert!(redacted.contains(&"list[0].token_key".to_string()));
    }

    #[test]
    fn empty_redacted_subtrees_are_left_visible() {
        // An unset/empty secret container must not collapse to "***" — that
        // would falsely imply a configured secret.
        let mut v = json!({
            "telemetry": {"otlp_headers": {}},
            "access_control": {"health": null},
            "policies": {"auth": {"keys": []}}
        });
        let mut redacted = Vec::new();
        redact_tree("", &mut v, &mut redacted, SERVER_REDACTED_SUBTREES);
        assert_eq!(v["telemetry"]["otlp_headers"], json!({}));
        assert_eq!(v["access_control"]["health"], Value::Null);
        assert!(redacted.is_empty());

        let mut redacted = Vec::new();
        redact_tree("", &mut v, &mut redacted, REDACTED_SUBTREES);
        assert_eq!(v["policies"]["auth"]["keys"], json!([]));
        assert!(redacted.is_empty());
    }

    #[test]
    fn leaves_normal_values_untouched() {
        let mut v = json!({"max_batch_size": 16, "accelerator": "cuda", "devices": [0, 1]});
        let original = v.clone();
        let mut redacted = Vec::new();
        redact_tree("", &mut v, &mut redacted, REDACTED_SUBTREES);
        assert_eq!(v, original);
        assert!(redacted.is_empty());
    }

    // ===== handler tests with a temp repository =====

    fn test_state(repo_path: PathBuf) -> Arc<AppState> {
        test_state_with_handles(repo_path).0
    }

    /// State plus owned handles for the tests that drive or inspect the
    /// worker manager / registry directly (synthetic reload outcomes, the
    /// watcher write ledger). Handlers reach these only through the use
    /// case; tests hold their own references instead of reaching through
    /// the composition state.
    fn test_state_with_handles(
        repo_path: PathBuf,
    ) -> (Arc<AppState>, Arc<WorkerManager>, Arc<ModelRegistry>) {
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
            worker_manager.clone(),
            inference_queue,
            Config::default(),
            repo_path,
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        (state, worker_manager, registry)
    }

    fn temp_repo(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("lite-m1-config-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_config(repo: &FsPath, model: &str, version: &str, content: &str) {
        let dir = repo.join(model).join(version);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("config.yaml"), content).unwrap();
    }

    #[tokio::test]
    async fn returns_file_tree_and_stable_etag() {
        let repo = temp_repo("tree");
        write_config(&repo, "m", "1", "max_batch_size: 16\naccelerator: cuda\n");
        let state = test_state(repo.clone());

        let first = model_version_config_json(&state, "m", "1").await.unwrap();
        assert_eq!(first["config"]["max_batch_size"], json!(16));
        assert_eq!(first["config"]["accelerator"], json!("cuda"));
        assert_eq!(first["has_file"], json!(true));
        let etag = first["etag"].as_str().unwrap().to_string();
        assert_eq!(etag.len(), 16);

        let second = model_version_config_json(&state, "m", "1").await.unwrap();
        assert_eq!(second["etag"], json!(etag));

        write_config(&repo, "m", "1", "max_batch_size: 32\n");
        let third = model_version_config_json(&state, "m", "1").await.unwrap();
        assert_ne!(third["etag"], json!(etag));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn missing_config_file_returns_empty_tree() {
        let repo = temp_repo("nofile");
        std::fs::create_dir_all(repo.join("m").join("1")).unwrap();
        let state = test_state(repo.clone());

        let out = model_version_config_json(&state, "m", "1").await.unwrap();
        assert_eq!(out["config"], json!({}));
        assert_eq!(out["has_file"], json!(false));
        assert_eq!(out["etag"], Value::Null);

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn unknown_version_is_not_found() {
        let repo = temp_repo("unknown");
        let state = test_state(repo.clone());
        let err = model_version_config_json(&state, "ghost", "9")
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::ModelNotFound(_)));
        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn secrets_are_redacted_end_to_end() {
        let repo = temp_repo("redact");
        write_config(
            &repo,
            "m",
            "1",
            "max_batch_size: 8\npolicies:\n  auth:\n    keys: [alpha, beta]\nwebhook_secret: top\n",
        );
        let state = test_state(repo.clone());

        let out = model_version_config_json(&state, "m", "1").await.unwrap();
        assert_eq!(
            out["config"]["policies"]["auth"]["keys"],
            json!(["***", "***"])
        );
        assert_eq!(out["config"]["webhook_secret"], json!("***"));
        assert_eq!(out["config"]["max_batch_size"], json!(8));
        let redacted = out["redacted"].as_array().unwrap();
        assert!(redacted.contains(&json!("policies.auth.keys")));
        assert!(redacted.contains(&json!("webhook_secret")));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn invalid_yaml_is_config_error() {
        let repo = temp_repo("bad-yaml");
        write_config(&repo, "m", "1", "a: [1, 2\n  b: {unclosed\n");
        let state = test_state(repo.clone());
        let err = model_version_config_json(&state, "m", "1")
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::Config(_)));
        let _ = std::fs::remove_dir_all(&repo);
    }

    // ===== merge-patch unit tests =====

    #[test]
    fn merge_patch_merges_nested_objects() {
        let mut target = json!({"a": {"b": 1, "c": 2}, "d": 3});
        merge_patch(&mut target, &json!({"a": {"b": 10}, "e": 4}));
        assert_eq!(target, json!({"a": {"b": 10, "c": 2}, "d": 3, "e": 4}));
    }

    #[test]
    fn merge_patch_null_deletes_keys() {
        let mut target = json!({"a": {"b": 1, "c": 2}, "d": 3});
        merge_patch(&mut target, &json!({"a": {"b": null}, "d": null}));
        assert_eq!(target, json!({"a": {"c": 2}}));
    }

    #[test]
    fn merge_patch_replaces_scalars_and_arrays_wholesale() {
        let mut target = json!({"devices": [0, 1], "n": 1});
        merge_patch(&mut target, &json!({"devices": [2], "n": {"nested": true}}));
        assert_eq!(target, json!({"devices": [2], "n": {"nested": true}}));
    }

    #[test]
    fn merge_patch_object_over_non_object_target() {
        // RFC 7386: a non-object target is treated as an empty object; null
        // members of the patch are dropped, not added.
        let mut target = json!(5);
        merge_patch(&mut target, &json!({"a": 1, "b": null}));
        assert_eq!(target, json!({"a": 1}));
    }

    // ===== PATCH core tests =====

    /// `GET /config` redacts the API keys to the placeholder `["***"]`
    /// (`REDACTED_SUBTREES`, `config.rs:23`). Nothing on the server refuses that
    /// placeholder on the way back in, so the documented GET → edit → PATCH
    /// round-trip installs the literal string `"***"` as the accepted API key.
    ///
    /// `"***"` is a public constant, and `enforce_auth`
    /// (`http/handlers/mod.rs:456`) accepts any member of `keys` — so the
    /// declared API-key gate then admits every caller who sends `***`, silently
    /// downgrading a secret from "something only the operator knows" to
    /// "something everyone knows".
    ///
    /// The Web UI papers over this client-side (`configDraft.ts:9` strips the
    /// sentinel), which is exactly why it reads as handled — but a client-side
    /// guard is not a server-side guarantee: curl, the Python SDK, and the gRPC
    /// `UpdateModelConfig` RPC all reach the same code without it.
    #[tokio::test]
    async fn patch_rejects_the_redaction_sentinel_as_an_api_key() {
        let repo = temp_repo("redaction-sentinel");
        write_config(
            &repo,
            "m",
            "1",
            "policies:\n  auth:\n    keys: [\"sk-real\"]\n",
        );
        let state = test_state(repo);
        let req = patch_req(
            json!({"policies": {"auth": {"keys": [REDACTED]}}}),
            ConfigPatchMode::WriteOnly,
        );

        let outcome = prepare_config_patch(&state, "m", "1", &req).await;
        assert!(
            outcome.is_err(),
            "a patch that installs the redaction placeholder `***` as an API key must be \
             rejected: it is a publicly known constant, so the gate would accept it from any caller"
        );
    }

    fn patch_req(patch: Value, mode: ConfigPatchMode) -> ConfigPatchRequest {
        ConfigPatchRequest {
            patch,
            if_match: None,
            force: false,
            mode,
        }
    }

    fn read_file(repo: &FsPath, model: &str, version: &str, name: &str) -> Option<String> {
        std::fs::read_to_string(repo.join(model).join(version).join(name)).ok()
    }

    #[tokio::test]
    async fn dry_run_validates_without_writing() {
        let repo = temp_repo("dry-ok");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::DryRun),
        )
        .await
        .unwrap();
        assert_eq!(out["valid"], json!(true));
        assert_eq!(out["written"], json!(false));
        assert_eq!(out["reloaded"], json!(false));
        // Nothing written: disk and etag are untouched.
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml").as_deref(),
            Some("max_batch_size: 16\n")
        );
        assert!(read_file(&repo, "m", "1", "config.yaml.bak").is_none());

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn dry_run_reports_invalid_merged_config() {
        let repo = temp_repo("dry-bad");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(
                json!({"max_batch_size": "not-a-number"}),
                ConfigPatchMode::DryRun,
            ),
        )
        .await
        .unwrap();
        assert_eq!(out["valid"], json!(false));
        assert!(!out["warnings"].as_array().unwrap().is_empty());
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml").as_deref(),
            Some("max_batch_size: 16\n")
        );

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn write_only_writes_atomically_with_backup() {
        let repo = temp_repo("write-only");
        write_config(&repo, "m", "1", "max_batch_size: 16\nbatch_timeout: 0.1\n");
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap();
        assert_eq!(out["written"], json!(true));
        assert_eq!(out["reloaded"], json!(false));
        let new_etag = out["etag"].as_str().unwrap().to_string();
        assert_eq!(new_etag.len(), 16);

        // The merged file carries the patch and preserves untouched keys.
        let merged = read_file(&repo, "m", "1", "config.yaml").unwrap();
        let merged_yaml: serde_yaml::Value = serde_yaml::from_str(&merged).unwrap();
        assert_eq!(merged_yaml["max_batch_size"], serde_yaml::Value::from(32));
        assert!(merged_yaml.get("batch_timeout").is_some());
        // The pre-write content is backed up.
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml.bak").as_deref(),
            Some("max_batch_size: 16\nbatch_timeout: 0.1\n")
        );
        // GET sees the new etag.
        let get = model_version_config_json(&state, "m", "1").await.unwrap();
        assert_eq!(get["etag"], json!(new_etag));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn write_only_creates_file_when_missing() {
        let repo = temp_repo("write-create");
        std::fs::create_dir_all(repo.join("m").join("1")).unwrap();
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 8}), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap();
        assert_eq!(out["written"], json!(true));
        let merged = read_file(&repo, "m", "1", "config.yaml").unwrap();
        let merged_yaml: serde_yaml::Value = serde_yaml::from_str(&merged).unwrap();
        assert_eq!(merged_yaml["max_batch_size"], serde_yaml::Value::from(8));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn write_only_rejects_invalid_merged_config_without_writing() {
        let repo = temp_repo("write-bad");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let err = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(
                json!({"max_batch_size": "nope"}),
                ConfigPatchMode::WriteOnly,
            ),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ConfigPatchError::Invalid { .. }));
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml").as_deref(),
            Some("max_batch_size: 16\n")
        );
        assert!(read_file(&repo, "m", "1", "config.yaml.bak").is_none());

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn merge_patch_null_removes_key_from_file() {
        let repo = temp_repo("null-delete");
        write_config(&repo, "m", "1", "max_batch_size: 16\nhot_reload: true\n");
        let state = test_state(repo.clone());

        model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"hot_reload": null}), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap();
        let merged = read_file(&repo, "m", "1", "config.yaml").unwrap();
        let merged_yaml: serde_yaml::Value = serde_yaml::from_str(&merged).unwrap();
        assert!(merged_yaml.get("hot_reload").is_none());
        assert_eq!(merged_yaml["max_batch_size"], serde_yaml::Value::from(16));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn unknown_keys_produce_warnings() {
        let repo = temp_repo("unknown-keys");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"totally_custom_key": 1}), ConfigPatchMode::DryRun),
        )
        .await
        .unwrap();
        assert_eq!(out["valid"], json!(true));
        let warnings = out["warnings"].as_array().unwrap();
        assert!(warnings
            .iter()
            .any(|w| w.as_str().unwrap().contains("totally_custom_key")));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn stale_etag_is_conflict_and_force_bypasses() {
        let repo = temp_repo("etag");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let req = ConfigPatchRequest {
            patch: json!({"max_batch_size": 32}),
            if_match: Some("0000000000000000".to_string()),
            force: false,
            mode: ConfigPatchMode::WriteOnly,
        };
        let err = model_version_config_patch(&state, "m", "1", &req)
            .await
            .unwrap_err();
        match err {
            ConfigPatchError::Conflict { current_etag } => {
                assert_eq!(current_etag.as_deref().map(str::len), Some(16));
            }
            other => panic!("expected conflict, got {other:?}"),
        }
        // Nothing written on conflict.
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml").as_deref(),
            Some("max_batch_size: 16\n")
        );

        let forced = ConfigPatchRequest { force: true, ..req };
        let out = model_version_config_patch(&state, "m", "1", &forced)
            .await
            .unwrap();
        assert_eq!(out["written"], json!(true));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn matching_etag_passes() {
        let repo = temp_repo("etag-ok");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());
        let etag = model_version_config_json(&state, "m", "1").await.unwrap()["etag"]
            .as_str()
            .unwrap()
            .to_string();

        let req = ConfigPatchRequest {
            patch: json!({"max_batch_size": 32}),
            if_match: Some(etag),
            force: false,
            mode: ConfigPatchMode::WriteOnly,
        };
        let out = model_version_config_patch(&state, "m", "1", &req)
            .await
            .unwrap();
        assert_eq!(out["written"], json!(true));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn apply_reload_on_unloaded_version_writes_without_reload() {
        // The registry is empty, so the lifecycle reload is a no-op
        // (Ok(false)) — the write still lands and the response says so.
        let repo = temp_repo("reload-unloaded");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::ApplyReload),
        )
        .await
        .unwrap();
        assert_eq!(out["written"], json!(true));
        assert_eq!(out["reloaded"], json!(false));
        assert!(out["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap().contains("not loaded")));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn reload_failure_rolls_file_back() {
        let repo = temp_repo("rollback");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let (state, worker_manager, _registry) = test_state_with_handles(repo.clone());

        // Drive the write through prepare+write, then feed finish_apply_reload
        // a synthetic reload failure (a real reload spawns Python workers —
        // too heavy for a unit test; lifecycle tests cover the chain itself).
        let prepared = match prepare_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::ApplyReload),
        )
        .await
        .unwrap()
        {
            PrepareOutcome::Ready(p) => p,
            PrepareOutcome::DryRun(_) => panic!("apply_reload never yields a dry-run report"),
        };
        write_prepared(&prepared).await.unwrap();
        let err = finish_apply_reload(
            &worker_manager,
            *prepared,
            Err(AppError::Config("worker refused".to_string())),
        )
        .await
        .unwrap_err();
        match err {
            ConfigPatchError::ReloadFailed { message, .. } => {
                assert!(message.contains("worker refused"));
            }
            other => panic!("expected reload failure, got {other:?}"),
        }
        // The file is back to the pre-write bytes.
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml").as_deref(),
            Some("max_batch_size: 16\n")
        );

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn reload_success_marks_reloaded() {
        let repo = temp_repo("reload-ok");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let (state, worker_manager, _registry) = test_state_with_handles(repo.clone());

        let prepared = match prepare_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::ApplyReload),
        )
        .await
        .unwrap()
        {
            PrepareOutcome::Ready(p) => p,
            PrepareOutcome::DryRun(_) => panic!("apply_reload never yields a dry-run report"),
        };
        write_prepared(&prepared).await.unwrap();
        let out = finish_apply_reload(&worker_manager, *prepared, Ok(true))
            .await
            .unwrap();
        assert_eq!(out["reloaded"], json!(true));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn rollback_removes_file_created_by_patch() {
        let repo = temp_repo("rollback-create");
        std::fs::create_dir_all(repo.join("m").join("1")).unwrap();
        let (state, worker_manager, _registry) = test_state_with_handles(repo.clone());

        let prepared = match prepare_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 8}), ConfigPatchMode::ApplyReload),
        )
        .await
        .unwrap()
        {
            PrepareOutcome::Ready(p) => p,
            PrepareOutcome::DryRun(_) => panic!("apply_reload never yields a dry-run report"),
        };
        write_prepared(&prepared).await.unwrap();
        assert!(read_file(&repo, "m", "1", "config.yaml").is_some());
        let _ = finish_apply_reload(
            &worker_manager,
            *prepared,
            Err(AppError::Internal("boom".to_string())),
        )
        .await;
        assert!(read_file(&repo, "m", "1", "config.yaml").is_none());

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn response_never_echoes_patched_secrets() {
        let repo = temp_repo("no-echo");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let out = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(
                json!({"policies": {"auth": {"keys": ["supersecretvalue"]}}}),
                ConfigPatchMode::WriteOnly,
            ),
        )
        .await
        .unwrap();
        assert!(!out.to_string().contains("supersecretvalue"));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn non_object_patch_is_rejected() {
        let repo = temp_repo("bad-patch");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());

        let err = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!([1, 2, 3]), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ConfigPatchError::Invalid { .. }));

        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn patch_unknown_version_is_not_found() {
        let repo = temp_repo("patch-404");
        let state = test_state(repo.clone());
        let err = model_version_config_patch(
            &state,
            "ghost",
            "9",
            &patch_req(json!({}), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            ConfigPatchError::App(AppError::ModelNotFound(_))
        ));
        let _ = std::fs::remove_dir_all(&repo);
    }

    // ===== server config read =====

    fn test_state_with(config: Config, cli: crate::config::CliOverrides) -> Arc<AppState> {
        // No disk access in the server-config read — a non-existent repo path is fine.
        let repo = PathBuf::from("/nonexistent-m5-repo");
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            repo.clone(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        let mut state = AppState::new(
            registry,
            worker_manager,
            inference_queue,
            config,
            repo,
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        );
        state.cli_overrides = cli;
        Arc::new(state)
    }

    #[test]
    fn server_config_marks_cli_file_and_default_sources() {
        let mut config = Config::default();
        // Differs from the built-in default with no CLI override → "file".
        config.metrics.timeline_max_points = 1440;
        let cli = crate::config::CliOverrides {
            // Equals the default value but forced via CLI → still "cli".
            port: Some(8000),
            no_grpc: true,
            ..Default::default()
        };
        let state = test_state_with(config, cli);

        let out = server_config_json(&state).unwrap();
        let sources = out["sources"].as_object().unwrap();
        let src = |p: &str| sources.get(p).and_then(|v| v.as_str());
        assert_eq!(src("server.http_port"), Some("cli"));
        assert_eq!(src("grpc.enabled"), Some("cli"));
        assert_eq!(src("metrics.timeline_max_points"), Some("file"));
        assert_eq!(src("server.host"), Some("default"));
        assert_eq!(src("logging.level"), Some("default"));
    }

    #[test]
    fn server_config_cli_beats_file_for_same_field() {
        // Both file and CLI set the port; the CLI value wins in the effective
        // config and the source must read "cli".
        let mut config = Config::default();
        config.server.http_port = 9000;
        let cli = crate::config::CliOverrides {
            port: Some(9000),
            ..Default::default()
        };
        let state = test_state_with(config, cli);
        let out = server_config_json(&state).unwrap();
        assert_eq!(out["config"]["server"]["http_port"], json!(9000));
        assert_eq!(out["sources"]["server.http_port"], json!("cli"));
    }

    #[test]
    fn server_config_redacts_access_control_and_otlp_secrets() {
        use crate::config::{EndpointControl, ProtocolControl};
        let mut config = Config::default();
        let key_cell = || EndpointControl::Key {
            key: "x-api-key".to_string(),
            value: Some("topsecret".to_string()),
            value_env: Some("ADMIN_KEY_ENV".to_string()),
            value_file: None,
        };
        config.access_control.admin = ProtocolControl {
            http: Some(key_cell()),
            grpc: None,
        };
        config.openai_compact.auth = Some(key_cell());
        config
            .telemetry
            .otlp_headers
            .insert("Authorization".to_string(), "Bearer tok".to_string());
        let state = test_state_with(config, crate::config::CliOverrides::default());

        let out = server_config_json(&state).unwrap();
        assert_eq!(
            out["config"]["access_control"]["admin"]["http"]["value"],
            json!("***")
        );
        assert_eq!(
            out["config"]["openai_compact"]["auth"]["value"],
            json!("***")
        );
        assert_eq!(out["config"]["telemetry"]["otlp_headers"], json!("***"));
        // Non-secret companions stay visible.
        assert_eq!(
            out["config"]["access_control"]["admin"]["http"]["value_env"],
            json!("ADMIN_KEY_ENV")
        );
        assert!(!out.to_string().contains("topsecret"));
        assert!(!out.to_string().contains("Bearer tok"));
        let redacted: Vec<&str> = out["redacted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(redacted.contains(&"access_control.admin.http.value"));
        assert!(redacted.contains(&"openai_compact.auth.value"));
        assert!(redacted.contains(&"telemetry.otlp_headers"));
        // Redacted rows still carry a source entry (attributed post-redaction).
        assert_eq!(
            out["sources"]["access_control.admin.http.value"],
            json!("file")
        );
    }

    #[test]
    fn server_config_serializes_full_tree_with_sources_for_every_leaf() {
        let state = test_state_with(Config::default(), crate::config::CliOverrides::default());
        let out = server_config_json(&state).unwrap();
        // Sanity: the effective tree carries the known top-level sections and
        // every leaf path has a source label.
        for section in [
            "server",
            "grpc",
            "metrics",
            "alerts",
            "access_control",
            "features",
        ] {
            assert!(
                out["config"].get(section).is_some(),
                "missing section {section}"
            );
        }
        let sources = out["sources"].as_object().unwrap();
        assert!(
            sources.len() > 50,
            "expected per-leaf sources, got {}",
            sources.len()
        );
        let non_default: Vec<_> = sources
            .iter()
            .filter(|(_, s)| s.as_str() != Some("default"))
            .collect();
        assert!(
            non_default.is_empty(),
            "non-default sources: {non_default:?}"
        );
        assert!(out["redacted"].as_array().unwrap().is_empty());
    }

    // ===== Defect reproductions =====

    /// A camelCase `ifMatch` (or any unknown field) must be
    /// rejected, not silently dropped — dropping it disables the etag
    /// precondition the client believes it holds.
    #[test]
    fn patch_request_rejects_unknown_fields() {
        let body = r#"{"patch": {"max_batch_size": 32}, "ifMatch": "abc123"}"#;
        let result = serde_json::from_str::<ConfigPatchRequest>(body);
        assert!(
            result.is_err(),
            "unknown request fields must be a 400, got {result:?}"
        );
    }

    /// Secrets at rest: PATCH must not widen the
    /// permissions of a config file that holds secrets, and the .bak backup
    /// (which preserves the PRE-rotation secrets) must be at least as
    /// strict as the original file.
    #[cfg(unix)]
    #[tokio::test]
    async fn write_preserves_existing_file_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let repo = temp_repo("perms");
        write_config(
            &repo,
            "m",
            "1",
            "max_batch_size: 16\npolicies:\n  auth:\n    keys: [secret]\n",
        );
        let path = repo.join("m").join("1").join("config.yaml");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let state = test_state(repo.clone());

        model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap();

        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "PATCH widened config.yaml permissions (secrets inside): {mode:o}"
        );
        let bak_mode = std::fs::metadata(path.with_file_name("config.yaml.bak"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            bak_mode, 0o600,
            "config.yaml.bak holds the pre-rotation secrets: {bak_mode:o}"
        );
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// The temp name is `.{file}.{pid}.tmp` — constant per
    /// process — so two concurrent writes to the same path share one inode.
    /// The interleaving (both create before either rename) makes the second
    /// rename fail with ENOENT, and overlapping writes can tear the content.
    #[tokio::test]
    async fn concurrent_atomic_writes_do_not_collide_on_temp_name() {
        let repo = temp_repo("atomic-race");
        let path = repo.join("m").join("1").join("config.yaml");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let payload_a = "a: 1\n".repeat(500).into_bytes();
        let payload_b = "bb: 2\n".repeat(300).into_bytes();
        for round in 0..20 {
            let (ra, rb) = tokio::join!(
                atomic_write(&path, &payload_a),
                atomic_write(&path, &payload_b),
            );
            assert!(
                ra.is_ok() && rb.is_ok(),
                "round {round}: both concurrent writes must succeed ({ra:?} / {rb:?})"
            );
            let content = std::fs::read(&path).unwrap();
            assert!(
                content == payload_a || content == payload_b,
                "round {round}: file must be one intact payload, not a torn mix"
            );
        }
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// Lost update: two requests both validated against
    /// the same etag E (the concurrent-PATCH window between check and
    /// write). Once the first lands, the second's precondition is stale and
    /// applying it must conflict — otherwise the first patch is silently
    /// lost. There is no per-path lock and no re-check at write time.
    #[tokio::test]
    async fn write_prepared_against_superseded_etag_is_rejected() {
        let repo = temp_repo("lost-update");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let state = test_state(repo.clone());
        let etag = model_version_config_json(&state, "m", "1").await.unwrap()["etag"]
            .as_str()
            .unwrap()
            .to_string();
        let req = |v: i64| ConfigPatchRequest {
            patch: json!({"max_batch_size": v}),
            if_match: Some(etag.clone()),
            force: false,
            mode: ConfigPatchMode::WriteOnly,
        };
        // Both prepare against etag E before either writes (the race window).
        let prepare = |r: ConfigPatchRequest| {
            let state = state.clone();
            async move {
                match prepare_config_patch(&state, "m", "1", &r).await.unwrap() {
                    PrepareOutcome::Ready(p) => p,
                    PrepareOutcome::DryRun(_) => panic!("write_only never yields a dry-run report"),
                }
            }
        };
        let a = prepare(req(32)).await;
        let b = prepare(req(64)).await;

        write_prepared(&a).await.unwrap();
        let result = write_prepared(&b).await;
        assert!(
            result.is_err(),
            "applying a patch whose etag was superseded must fail (lost update)"
        );
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// False reporting: when the rollback itself fails,
    /// the client must be told the file was left in the broken state rather
    /// than receiving a response that still claims "rolled back to the
    /// previous content".
    #[tokio::test]
    async fn rollback_failure_is_surfaced_in_the_error() {
        let repo = temp_repo("rollback-fail");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let (state, worker_manager, _registry) = test_state_with_handles(repo.clone());
        let prepared = match prepare_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::ApplyReload),
        )
        .await
        .unwrap()
        {
            PrepareOutcome::Ready(p) => p,
            PrepareOutcome::DryRun(_) => panic!("apply_reload never yields a dry-run report"),
        };
        write_prepared(&prepared).await.unwrap();
        // Make the rollback impossible: the version directory is gone.
        std::fs::remove_dir_all(repo.join("m").join("1")).unwrap();

        let err = finish_apply_reload(
            &worker_manager,
            *prepared,
            Err(AppError::Config("worker refused".to_string())),
        )
        .await
        .unwrap_err();
        match err {
            ConfigPatchError::ReloadFailed {
                message,
                rolled_back,
                ..
            } => {
                assert!(
                    !rolled_back,
                    "rolled_back must be false when the rollback itself failed"
                );
                assert!(
                    message.to_lowercase().contains("rollback"),
                    "the client must learn the rollback ALSO failed (file left broken), got: {message}"
                );
            }
            other => panic!("expected reload failure, got {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// Redaction gap: warmup sample headers are a designed
    /// secret carrier (e.g. `Authorization: Bearer …` sent on the warmup
    /// request), but the redaction rules only cover `*_key`/`*_secret`
    /// leaves and the `policies.auth.keys` subtree — the bearer token is
    /// returned in plaintext by GET /config.
    #[tokio::test]
    async fn warmup_sample_headers_are_redacted() {
        let repo = temp_repo("redact-warmup");
        write_config(
            &repo,
            "m",
            "1",
            "max_batch_size: 8\npolicies:\n  warmup:\n    samples:\n      - input_ref: w.json\n        headers:\n          authorization: Bearer topsecret-token\n",
        );
        let state = test_state(repo.clone());

        let out = model_version_config_json(&state, "m", "1").await.unwrap();
        assert!(
            !out.to_string().contains("topsecret-token"),
            "warmup Authorization header must not be served in plaintext: {out}"
        );
        let _ = std::fs::remove_dir_all(&repo);
    }

    // ===== control-plane write ledger (watcher suppression) =====

    /// A PATCH write must be recorded in the worker manager's
    /// control-plane write ledger (content-hash keyed), so the file watcher
    /// can recognize its own echo of the atomic rename and leave the PATCH
    /// mode's reload decision alone.
    #[tokio::test]
    async fn write_only_patch_records_control_plane_write() {
        let repo = temp_repo("h3-ledger-write");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let (state, worker_manager, _registry) = test_state_with_handles(repo.clone());

        model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::WriteOnly),
        )
        .await
        .unwrap();

        // Look the entry up the way the WATCHER does: from its own resolved
        // repo root, not from the raw configured spelling. Using `repo`
        // directly here is what previously made this test unable to catch the
        // raw-vs-canonical mismatch — both ends were spelled the same way, so
        // it passed while production's suppression was dead.
        let path = crate::config::resolve_repo_path(&repo)
            .join("m")
            .join("1")
            .join("config.yaml");
        let etag = content_etag(&std::fs::read(&path).unwrap());
        assert!(
            worker_manager.take_config_write(&path, &etag),
            "the PATCH's write must be recorded for watcher suppression"
        );
        // Consumed on match — a second lookup does not match.
        assert!(!worker_manager.take_config_write(&path, &etag));

        let _ = std::fs::remove_dir_all(&repo);
    }

    /// The rollback after a failed apply_reload is itself a
    /// control-plane write — the watcher must not fire a reload for the
    /// restored bytes either.
    #[tokio::test]
    async fn rollback_write_is_recorded_for_watcher_suppression() {
        let repo = temp_repo("h3-ledger-rollback");
        write_config(&repo, "m", "1", "max_batch_size: 16\n");
        let (state, worker_manager, _registry) = test_state_with_handles(repo.clone());
        let original_etag = content_etag(b"max_batch_size: 16\n");

        let prepared = match prepare_config_patch(
            &state,
            "m",
            "1",
            &patch_req(json!({"max_batch_size": 32}), ConfigPatchMode::ApplyReload),
        )
        .await
        .unwrap()
        {
            PrepareOutcome::Ready(p) => p,
            PrepareOutcome::DryRun(_) => panic!("apply_reload never yields a dry-run report"),
        };
        write_prepared(&prepared).await.unwrap();
        let err = finish_apply_reload(
            &worker_manager,
            *prepared,
            Err(AppError::Config("worker refused".to_string())),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            ConfigPatchError::ReloadFailed {
                rolled_back: true,
                ..
            }
        ));

        // Resolved the way the watcher resolves its root (see the sibling test
        // above): asserting against the raw configured spelling would let the
        // raw-vs-canonical mismatch go unnoticed.
        let path = crate::config::resolve_repo_path(&repo)
            .join("m")
            .join("1")
            .join("config.yaml");
        assert!(
            worker_manager.take_config_write(&path, &original_etag),
            "the rollback write must be recorded for watcher suppression"
        );

        let _ = std::fs::remove_dir_all(&repo);
    }

    /// An apply_reload PATCH whose reload fails at
    /// RUNTIME (valid merged config, but the warmup sample file does not
    /// exist) must not leave the model unserving — the file is rolled back
    /// AND the version is brought back up with the previous config. A bare
    /// file rollback leaves the version Failed with no workers until manual
    /// intervention.
    #[cfg(unix)]
    #[tokio::test]
    async fn apply_reload_failure_restores_service_with_previous_config() {
        let repo = temp_repo("h2-restore");
        let dir = repo.join("m").join("1");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("model.py"),
            r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output
"#,
        )
        .unwrap();
        let good =
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\n";
        std::fs::write(dir.join("config.yaml"), good).unwrap();

        let (state, worker_manager, registry) = test_state_with_handles(repo.clone());
        let config = crate::config::load_model_config(&dir.join("config.yaml")).unwrap();
        worker_manager.load_model("m", "1", &config).await.unwrap();

        // Patch in a warmup policy whose sample file does not exist — the
        // merged config is valid, but the reload fails after the old
        // workers are already gone.
        let err = model_version_config_patch(
            &state,
            "m",
            "1",
            &patch_req(
                json!({"policies": {"warmup": {"enabled": true, "samples": [{"input_ref": "warmup/missing.json"}]}}}),
                ConfigPatchMode::ApplyReload,
            ),
        )
        .await
        .unwrap_err();
        match err {
            ConfigPatchError::ReloadFailed {
                message,
                rolled_back,
                ..
            } => {
                assert!(rolled_back, "the file must be rolled back");
                assert!(
                    message.contains("service restored"),
                    "the response must report the service restore, got: {message}"
                );
            }
            other => panic!("expected reload failure, got {other:?}"),
        }

        // The file is back to the pre-write bytes…
        assert_eq!(
            read_file(&repo, "m", "1", "config.yaml").as_deref(),
            Some(good)
        );
        // …and the version is SERVING again with the previous config — not
        // left Failed with no workers.
        let mv = registry
            .get("m", Some("1"))
            .expect("H2: the version must be restored, not left Failed/removed");
        assert_eq!(
            mv.status,
            crate::registry::types::VersionStatus::Ready,
            "H2: the version must be back to Ready after a failed apply_reload"
        );
        assert!(
            mv.config.policies.warmup.is_none(),
            "H2: the restored version must run the PREVIOUS config (no warmup)"
        );

        let _ = worker_manager.unload_model("m", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }
}
