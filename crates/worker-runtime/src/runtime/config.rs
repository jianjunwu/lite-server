//! Model config loading: the `--config` YAML parsed once before setup.
//!
//! Python parity: `LitAPI.config` is the whole `config.yaml` mapping,
//! custom keys included. The Rust worker parses it here — locally, from the
//! path the core already passes — and hands backends a read-only
//! [`ModelConfig`] view. A launch that names a config it cannot read or
//! parse fails through the structured error handshake instead of serving
//! with a silently empty config: the core always passes a `config.yaml` path
//! for Rust-backend versions, so a missing or broken file means the launch
//! itself is broken.

use std::path::Path;

use worker_sdk::context::ModelConfig;

/// Read and parse the model version config into a read-only view.
///
/// `None` (no `--config` flag) yields the empty view. An empty or `null`
/// document normalizes to an empty mapping, matching the Python worker's
/// `yaml.safe_load(...) or {}`. The top level must otherwise be a mapping:
/// a scalar or sequence cannot become the key/value view backends expect.
///
/// # Errors
///
/// Returns an operator-facing message when the file cannot be read, the
/// YAML is invalid, or the document is not a mapping; the caller turns it
/// into the structured error handshake.
pub(crate) fn load_model_config(path: Option<&Path>) -> Result<ModelConfig, String> {
    let Some(path) = path else {
        return Ok(ModelConfig::default());
    };
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("read model config {}: {error}", path.display()))?;
    let values: serde_json::Value = serde_yaml::from_str(&text)
        .map_err(|error| format!("parse model config {}: {error}", path.display()))?;
    let values = if values.is_null() {
        serde_json::Value::Object(serde_json::Map::new())
    } else if values.is_object() {
        values
    } else {
        return Err(format!(
            "model config {} must be a YAML mapping at the top level",
            path.display()
        ));
    };
    Ok(ModelConfig::new(values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn write_config(tag: &str, contents: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "lite-server-model-config-{tag}-{}-{seq}.yaml",
            std::process::id()
        ));
        std::fs::write(&path, contents).expect("write config fixture");
        path
    }

    #[test]
    fn nested_values_arrays_and_bools_are_preserved() {
        let path = write_config(
            "nested",
            "backend: rust\n\
             custom:\n  label: parity\n  nested:\n    threshold: 7\n    enabled: true\n  \
             tags: [alpha, beta]\n",
        );
        let config = load_model_config(Some(&path)).expect("valid config loads");
        assert_eq!(config.get("backend"), Some(&serde_json::json!("rust")));
        let custom = config.get("custom").expect("custom key survives");
        assert_eq!(custom["label"], "parity");
        assert_eq!(custom["nested"]["threshold"], 7);
        assert_eq!(custom["nested"]["enabled"], true);
        assert_eq!(custom["tags"], serde_json::json!(["alpha", "beta"]));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn no_config_flag_yields_the_empty_view() {
        let config = load_model_config(None).expect("no config is not an error");
        assert!(config.is_empty());
    }

    #[test]
    fn empty_and_null_documents_normalize_to_an_empty_mapping() {
        for contents in ["", "null\n", "# only a comment\n"] {
            let path = write_config("empty", contents);
            let config = load_model_config(Some(&path)).expect("empty config loads");
            assert!(config.is_empty(), "{contents:?} must be empty");
            assert_eq!(config.as_value(), &serde_json::json!({}));
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn a_missing_file_is_an_error_naming_the_path() {
        let path = std::env::temp_dir().join("lite-server-model-config-does-not-exist.yaml");
        let _ = std::fs::remove_file(&path);
        let error = load_model_config(Some(&path)).unwrap_err();
        assert!(error.contains("read model config"), "{error}");
        assert!(error.contains("does-not-exist"), "{error}");
    }

    #[test]
    fn invalid_yaml_is_an_error_naming_the_path() {
        let path = write_config("invalid", "custom: [unclosed\n  : : :\n");
        let error = load_model_config(Some(&path)).unwrap_err();
        assert!(error.contains("parse model config"), "{error}");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn a_non_mapping_document_is_an_error() {
        let path = write_config("sequence", "- a\n- b\n");
        let error = load_model_config(Some(&path)).unwrap_err();
        assert!(error.contains("must be a YAML mapping"), "{error}");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn scalar_keys_are_stringified_into_the_view() {
        // serde_yaml coerces scalar YAML keys (here an integer) to strings
        // when projecting into a JSON mapping; the value is preserved, never
        // silently dropped.
        let path = write_config("int-keys", "1: one\n");
        let config = load_model_config(Some(&path)).expect("scalar keys load");
        assert_eq!(config.get("1"), Some(&serde_json::json!("one")));
        let _ = std::fs::remove_file(path);
    }
}
