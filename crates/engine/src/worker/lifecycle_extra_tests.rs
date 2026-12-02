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
