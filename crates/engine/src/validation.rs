use crate::error::AppError;
use ids::{IdError, ModelId, RouteId, VersionId};

const MAX_IDENTIFIER_LEN: usize = 64;

/// Client-supplied request IDs are echoed into logs, traces, and response
/// headers — bound length and charset to keep them safe to handle.
/// Rules: non-empty, ≤ 512 chars, ASCII only. Shared by HTTP and gRPC paths.
pub fn is_valid_request_id(s: &str) -> bool {
    ids::RequestId::try_new(s).is_ok()
}

/// Validate a model name and return the typed value in one step.
///
/// Allowed: alphanumeric, underscore, hyphen. Length: 1-64. The message stays
/// byte-identical to [`validate_identifier`], which is implemented through this
/// helper.
///
/// # Errors
///
/// Returns [`AppError::Validation`] when the name is empty, longer than 64
/// characters, or contains characters outside `[a-zA-Z0-9_-]`.
pub fn model_id(value: &str) -> Result<ModelId, AppError> {
    ModelId::try_new(value).map_err(identifier_error)
}

/// Validate a version string and return the typed value in one step.
///
/// Like [`model_id`] but also allows dots (for semantic versioning like
/// `1.0.0`). Rejects `..` and leading/trailing dots to prevent path traversal.
/// The messages stay byte-identical to [`validate_version`].
///
/// # Errors
///
/// Returns [`AppError::Validation`] when the version is empty, longer than
/// 64 characters, contains characters outside `[a-zA-Z0-9_.-]`, or carries
/// `..` / leading / trailing dots.
pub fn version_id(value: &str) -> Result<VersionId, AppError> {
    VersionId::try_new(value).map_err(|error| version_error(value, error))
}

/// Parse a server-selected inference route into its typed form.
///
/// Routes are literals or matched custom-route tails chosen by the server, so a
/// validation failure is an internal invariant break, not a client error.
///
/// # Errors
///
/// Returns [`AppError::Internal`] when the value fails `RouteId`
/// validation (empty, over-long, or invalid characters).
pub fn route_id(value: &str) -> Result<RouteId, AppError> {
    RouteId::try_new(value)
        .map_err(|error| AppError::Internal(format!("invalid inference route: {error}")))
}

fn identifier_error(error: IdError) -> AppError {
    match error {
        IdError::Empty { .. } => AppError::Validation("identifier cannot be empty".to_string()),
        IdError::TooLong { .. } => AppError::Validation(format!(
            "identifier exceeds maximum length of {} characters",
            MAX_IDENTIFIER_LEN
        )),
        IdError::InvalidCharacters { .. } => AppError::Validation(
            "identifier contains invalid characters; allowed: a-z, A-Z, 0-9, _, -".to_string(),
        ),
    }
}

fn version_error(value: &str, error: IdError) -> AppError {
    match error {
        IdError::Empty { .. } => AppError::Validation("version cannot be empty".to_string()),
        IdError::TooLong { .. } => AppError::Validation(format!(
            "version exceeds maximum length of {} characters",
            MAX_IDENTIFIER_LEN
        )),
        IdError::InvalidCharacters { .. } => {
            // The typed check folds traversal, edge dots, and the character
            // set into one variant; the two historical messages are kept so
            // the wire text does not change.
            if value.contains("..") || value.starts_with('.') || value.ends_with('.') {
                AppError::Validation("version contains invalid characters".to_string())
            } else {
                AppError::Validation(
                    "version contains invalid characters; allowed: a-z, A-Z, 0-9, _, -, ."
                        .to_string(),
                )
            }
        }
    }
}

/// Validate that a model name contains only safe characters.
/// Allowed: alphanumeric, underscore, hyphen. Length: 1-64.
///
/// # Errors
///
/// Returns [`AppError::Validation`] under the same conditions as
/// [`model_id`].
pub fn validate_identifier(s: &str) -> Result<(), AppError> {
    model_id(s).map(|_| ())
}

/// Validate a version string. Like validate_identifier but also allows dots
/// (for semantic versioning like 1.0.0). Rejects ".." to prevent path traversal.
///
/// # Errors
///
/// Returns [`AppError::Validation`] under the same conditions as
/// [`version_id`].
pub fn validate_version(s: &str) -> Result<(), AppError> {
    version_id(s).map(|_| ())
}

/// Resolve a model directory under the repository root and ensure it does not
/// escape the repository via path traversal. Returns the canonicalized path
/// if it exists, or the original joined path if it does not.
///
/// # Errors
///
/// Returns [`AppError::ModelNotFound`] when the joined path contains a
/// parent-dir component or canonicalizes outside the repository root, and
/// [`AppError::Io`] when canonicalization itself fails.
pub fn resolve_model_dir(
    repo_path: &std::path::Path,
    model_name: &str,
    version: &str,
) -> Result<std::path::PathBuf, AppError> {
    let model_dir = repo_path.join(model_name).join(version);

    // Defensive: reject any path containing parent-dir components
    if model_dir
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(AppError::ModelNotFound(format!(
            "{} version {} not found",
            model_name, version
        )));
    }

    if model_dir.exists() {
        let canonical = model_dir.canonicalize().map_err(AppError::Io)?;
        let canonical_repo = repo_path.canonicalize().map_err(AppError::Io)?;
        if !canonical.starts_with(&canonical_repo) {
            return Err(AppError::ModelNotFound(format!(
                "{} version {} not found",
                model_name, version
            )));
        }
        Ok(canonical)
    } else {
        Ok(model_dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_valid_request_id() {
        assert!(is_valid_request_id("my-trace-123"));
        assert!(is_valid_request_id(&"x".repeat(512)));
        assert!(!is_valid_request_id(""));
        assert!(!is_valid_request_id(&"x".repeat(513)));
        assert!(!is_valid_request_id("trace-id-中文"));
    }

    #[test]
    fn test_validate_identifier_accepts_valid() {
        assert!(validate_identifier("bert").is_ok());
        assert!(validate_identifier("model-v1").is_ok());
        assert!(validate_identifier("bert_base").is_ok());
        assert!(validate_identifier("MyModel_123").is_ok());
        assert!(validate_identifier("a").is_ok());
        assert!(validate_identifier(&"x".repeat(64)).is_ok());
    }

    #[test]
    fn test_validate_identifier_rejects_empty() {
        assert!(validate_identifier("").is_err());
    }

    fn message(error: AppError) -> String {
        match error {
            AppError::Validation(message) => message,
            other => panic!("expected Validation, got {other:?}"),
        }
    }

    #[test]
    fn model_id_helper_returns_the_typed_value_and_legacy_messages() {
        assert_eq!(model_id("model-v1").unwrap().as_str(), "model-v1");
        assert_eq!(
            message(model_id("").unwrap_err()),
            "identifier cannot be empty"
        );
        assert_eq!(
            message(model_id(&"x".repeat(65)).unwrap_err()),
            "identifier exceeds maximum length of 64 characters"
        );
        assert_eq!(
            message(model_id("model/name").unwrap_err()),
            "identifier contains invalid characters; allowed: a-z, A-Z, 0-9, _, -"
        );
    }

    #[test]
    fn version_id_helper_returns_the_typed_value_and_legacy_messages() {
        assert_eq!(version_id("1.0.0").unwrap().as_str(), "1.0.0");
        assert_eq!(
            message(version_id("").unwrap_err()),
            "version cannot be empty"
        );
        assert_eq!(
            message(version_id(&"x".repeat(65)).unwrap_err()),
            "version exceeds maximum length of 64 characters"
        );
        // Traversal and edge dots keep the shorter historical message.
        assert_eq!(
            message(version_id("..").unwrap_err()),
            "version contains invalid characters"
        );
        assert_eq!(
            message(version_id(".1").unwrap_err()),
            "version contains invalid characters"
        );
        // A bad character set keeps the detailed historical message.
        assert_eq!(
            message(version_id("version/name").unwrap_err()),
            "version contains invalid characters; allowed: a-z, A-Z, 0-9, _, -, ."
        );
    }

    #[test]
    fn test_validate_identifier_rejects_too_long() {
        let long = "a".repeat(65);
        assert!(validate_identifier(&long).is_err());
    }

    #[test]
    fn test_validate_identifier_rejects_traversal_and_special_chars() {
        assert!(validate_identifier("../../etc/passwd").is_err());
        assert!(validate_identifier("..").is_err());
        assert!(validate_identifier("model/name").is_err());
        assert!(validate_identifier("model\\name").is_err());
        assert!(validate_identifier("model name").is_err());
        assert!(validate_identifier("model@name").is_err());
        assert!(validate_identifier("model.name").is_err());
        assert!(validate_identifier("model%20name").is_err());
        assert!(validate_identifier("model\x00name").is_err());
    }

    #[test]
    fn test_validate_version_accepts_semver() {
        assert!(validate_version("1").is_ok());
        assert!(validate_version("1.0").is_ok());
        assert!(validate_version("1.0.0").is_ok());
        assert!(validate_version("v1").is_ok());
        assert!(validate_version("v1.0.0").is_ok());
        assert!(validate_version("my_version_test").is_ok());
    }

    #[test]
    fn test_validate_version_rejects_traversal() {
        assert!(validate_version("..").is_err());
        assert!(validate_version("../etc").is_err());
        assert!(validate_version("a..b").is_err());
    }

    #[test]
    fn test_validate_version_rejects_bad_chars() {
        assert!(validate_version("").is_err());
        assert!(validate_version("1.0.0.0").is_ok()); // 4 segments is fine as version
        assert!(validate_version("version/name").is_err());
        assert!(validate_version("v1.0.0-rc1").is_ok()); // hyphens ok
        assert!(validate_version(".1").is_err()); // leading dot rejected
        assert!(validate_version("1.").is_err()); // trailing dot rejected
    }

    #[test]
    fn test_resolve_model_dir_rejects_outside_repo() {
        let tmp =
            std::env::temp_dir().join(format!("lite-server-resolve-test-{}", std::process::id()));
        let repo = tmp.join("repo");
        let safe = repo.join("safe_model").join("1");
        std::fs::create_dir_all(&safe).unwrap();

        // Valid path inside repo should succeed
        let result = resolve_model_dir(&repo, "safe_model", "1");
        assert!(result.is_ok());
        let resolved = result.unwrap();
        assert!(resolved.starts_with(repo.canonicalize().unwrap()));

        // Path traversal attempting to escape repo
        let result = resolve_model_dir(&repo, "../outside", "1");
        assert!(result.is_err());
        match result.unwrap_err() {
            AppError::ModelNotFound(_) => {}
            other => panic!("expected ModelNotFound, got {:?}", other),
        }

        // Non-existent path should return the joined path without error
        let result = resolve_model_dir(&repo, "nonexistent", "1");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), repo.join("nonexistent").join("1"));

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
