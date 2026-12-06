use super::super::*;

#[test]
fn backend_defaults_to_python() {
    let cfg: ModelConfig = serde_yaml::from_str("name: echo\n").unwrap();
    assert_eq!(cfg.backend, crate::domain::BackendKind::Python);
    assert!(cfg.backend_manifest.is_none());
    assert!(cfg.backend_executable.is_none());
    cfg.validate().unwrap();
}

#[test]
fn rust_backend_parses_and_validates_relative_paths() {
    let cfg: ModelConfig = serde_yaml::from_str(
        "backend: rust\nbackend_manifest: worker.toml\nbackend_executable: bin/echo-worker\n",
    )
    .unwrap();
    assert_eq!(cfg.backend, crate::domain::BackendKind::Rust);
    assert_eq!(cfg.backend_manifest.as_deref(), Some("worker.toml"));
    assert_eq!(cfg.backend_executable.as_deref(), Some("bin/echo-worker"));
    cfg.validate().unwrap();
}

#[test]
fn rust_backend_without_manifest_or_executable_is_valid() {
    let cfg: ModelConfig = serde_yaml::from_str("backend: rust\n").unwrap();
    assert_eq!(cfg.backend, crate::domain::BackendKind::Rust);
    assert!(cfg.backend_manifest.is_none());
    assert!(cfg.backend_executable.is_none());
    cfg.validate().unwrap();
}

#[test]
fn rust_backend_rejects_explicitly_empty_paths() {
    // Empty values would otherwise hide a misspelled or unfinished config.
    for (field, yaml) in [
        (
            "backend_manifest",
            "backend: rust\nbackend_manifest: \"\"\n",
        ),
        (
            "backend_executable",
            "backend: rust\nbackend_executable: \"\"\n",
        ),
        (
            "backend_executable",
            "backend: rust\nbackend_executable: \"  \"\n",
        ),
    ] {
        let cfg: ModelConfig = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains(field), "{yaml}: {err}");
        assert!(err.contains("must not be empty"), "{yaml}: {err}");
    }
}

#[test]
fn default_backend_executable_uses_the_host_suffix() {
    let default = default_backend_executable("echo");
    assert_eq!(
        default,
        format!("bin/echo{}", std::env::consts::EXE_SUFFIX),
        "the default follows the host platform's executable suffix"
    );
    assert!(default.starts_with("bin/"));
}

#[test]
fn rust_backend_executable_resolver_prefers_the_configured_value() {
    let mut cfg = ModelConfig {
        backend: crate::domain::BackendKind::Rust,
        ..Default::default()
    };
    assert_eq!(
        cfg.rust_backend_executable("echo"),
        default_backend_executable("echo"),
        "no configured value resolves to the conventional default"
    );

    cfg.backend_executable = Some("bin/echo-worker".to_string());
    assert_eq!(
        cfg.rust_backend_executable("echo"),
        "bin/echo-worker",
        "an explicit override wins over the default"
    );
}

#[test]
fn rust_backend_paths_must_stay_inside_the_version_dir() {
    for bad in ["/etc/model.toml", "../escape.toml", "bin/../../escape"] {
        let cfg = ModelConfig {
            backend: crate::domain::BackendKind::Rust,
            backend_manifest: Some(bad.to_string()),
            ..Default::default()
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("relative path"), "{bad}: {err}");

        let cfg = ModelConfig {
            backend: crate::domain::BackendKind::Rust,
            backend_executable: Some(bad.to_string()),
            ..Default::default()
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("relative path"), "{bad}: {err}");
    }
}

#[test]
fn external_backend_is_rejected() {
    let cfg = ModelConfig {
        backend: crate::domain::BackendKind::External,
        ..Default::default()
    };
    let err = cfg.validate().unwrap_err().to_string();
    assert!(err.contains("external"), "{err}");
}

#[test]
fn probe_reads_only_backend_fields() {
    let probe = probe_model_backend(
        "backend: rust\nbackend_executable: bin/echo-worker\nmax_batch_size: 8\n",
    );
    assert_eq!(probe.backend, crate::domain::BackendKind::Rust);
    assert_eq!(probe.backend_executable.as_deref(), Some("bin/echo-worker"));

    assert_eq!(
        probe_model_backend("name: echo\n").backend,
        crate::domain::BackendKind::Python,
        "missing backend key defaults to Python"
    );
    assert_eq!(
        probe_model_backend("not: [valid").backend,
        crate::domain::BackendKind::Python,
        "malformed YAML degrades to the Python default"
    );
}
