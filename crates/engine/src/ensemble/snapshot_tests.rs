// Version-snapshot concurrency tests, split out of tests.rs to hold the
// size ratchet. A standalone `#[cfg(test)]` module with its own imports.

use super::exec::VersionSnapshot;
use super::{EnsembleStep, OnErrorKind};
use std::collections::HashMap;

fn snapshot_step(model: &str, version: Option<&str>) -> EnsembleStep {
    EnsembleStep {
        forward_headers: Vec::new(),
        passthrough: false,
        name: "s".to_string(),
        model: model.to_string(),
        version: version.map(|v| v.to_string()),
        inputs: HashMap::new(),
        stream: false,
        params: HashMap::new(),
        timeout_secs: None,
        on_error: OnErrorKind::Fail,
        retries: 0,
        outputs_decl: None,
        when: None,
    }
}

/// A panicking writer poisons the snapshot mutex; resolution must recover
/// the guard (the map holds only completed inserts, so a torn entry is
/// impossible) instead of propagating the panic into every later step.
#[test]
fn snapshot_recovers_from_a_poisoned_mutex() {
    let registry = crate::registry::ModelRegistry::new();
    registry.force_pin_active_version("m", "1");
    let snapshot = std::sync::Arc::new(VersionSnapshot::default());
    let poisoned = std::sync::Arc::clone(&snapshot);
    let _ = std::thread::spawn(move || {
        let _guard = poisoned.resolved.lock().unwrap();
        panic!("poison the version snapshot");
    })
    .join();
    assert!(snapshot.resolved.is_poisoned());
    let step = snapshot_step("m", None);
    assert_eq!(snapshot.resolve(&registry, &step).unwrap(), "1");
}
