// Tests moved out of lifecycle.rs to keep its file under the size ratchet.
// Compiled inside `mod tests` via include!; `use super::*` comes from there.

#[test]
fn should_report_registration_alive_only_while_loading_and_not_cancelled() {
    let registry = ModelRegistry::new();
    registry
        .register(
            "m",
            "1",
            crate::config::ModelConfig::default(),
            crate::registry::types::ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    registry
        .set_status("m", "1", VersionStatus::Loading)
        .unwrap();
    let token = tokio_util::sync::CancellationToken::new();

    assert!(
        load_registration_alive(&registry, &token, "m", "1"),
        "Loading version + live token → registration may proceed"
    );

    token.cancel();
    assert!(
        !load_registration_alive(&registry, &token, "m", "1"),
        "cancelled shutdown token → stop registering"
    );

    let token2 = tokio_util::sync::CancellationToken::new();
    registry.mark_ready("m", "1").unwrap();
    assert!(
        !load_registration_alive(&registry, &token2, "m", "1"),
        "status flipped out of Loading → stop registering"
    );
    assert!(
        !load_registration_alive(&registry, &token2, "m", "2"),
        "registry entry gone (concurrent unload) → stop registering"
    );
}

/// force_unload_version must clean the registry (and be a no-op
/// for versions that never existed — the delete escalation path calls
/// it blindly after a failed graceful unload).
#[test]
fn test_force_unload_version_cleans_registry_and_is_idempotent() {
    let registry = Arc::new(ModelRegistry::new());
    registry
        .register(
            "m",
            "1",
            crate::config::ModelConfig::default(),
            crate::registry::types::ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    registry.mark_ready("m", "1").unwrap();
    let wm = Arc::new(WorkerManager::new(
        registry.clone(),
        std::env::temp_dir(),
        Arc::new(InferenceQueue::new()),
        "error".to_string(),
        Arc::new(CallbackRunner::new()),
    ));

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        wm.force_unload_version("m", "1").await.unwrap();
        assert!(
            registry.get("m", Some("1")).is_none(),
            "version must be removed"
        );
        // Idempotent: a second call on the deleted version is a no-op.
        wm.force_unload_version("m", "1").await.unwrap();
    });
}
