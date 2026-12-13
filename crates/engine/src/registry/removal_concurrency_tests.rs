//! Atomicity test for `ModelRegistry::remove` entry deletion, kept in its own
//! file to stay under the file-size ratchet.

use super::*;

fn test_config() -> crate::config::ModelConfig {
    crate::config::ModelConfig {
        max_batch_size: 1,
        ..Default::default()
    }
}

fn tmp_dir() -> PathBuf {
    std::env::temp_dir().join(format!("lite-server-reg-test-{}", std::process::id()))
}

/// Removing the last version must delete the model entry atomically with the
/// emptiness check. A registration that lands in the old check-then-delete
/// window used to be erased with the entry.
#[test]
fn remove_does_not_erase_a_concurrently_registered_version() {
    let reg = Arc::new(ModelRegistry::new());
    reg.register("m", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let (reached_tx, reached_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *super::removal_hook::HOOK
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(super::removal_hook::Hook {
        model: "m".to_string(),
        reached: reached_tx,
        release: release_rx,
    });

    let remover_reg = reg.clone();
    let remover = std::thread::spawn(move || remover_reg.remove("m", "1"));
    reached_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("remove never reached the entry-deletion point");

    // Land a new version while the remove is deciding whether to drop the
    // now-empty entry.
    reg.register("m", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    release_tx.send(()).unwrap();
    remover.join().unwrap().unwrap();

    assert!(
        reg.get("m", Some("1")).is_none(),
        "the removed version must be gone"
    );
    assert!(
        reg.get("m", Some("2")).is_some(),
        "a version registered before the entry deletion must survive"
    );
}

/// `deactivate_if` must not disturb a pin that already moved to another
/// version (unload's fallback or a concurrent activation); only the matching
/// version may be cleared.
#[test]
fn deactivate_if_clears_only_the_matching_pin() {
    let reg = ModelRegistry::new();
    reg.force_pin_active_version("m", "2");

    reg.deactivate_if("m", "1");
    assert_eq!(reg.active_version("m").as_deref(), Some("2"));

    reg.deactivate_if("m", "2");
    assert_eq!(reg.active_version("m"), None);
}

/// Activation's readiness check and its active-pin write must not straddle a
/// `remove` of the same version. The check used to run under the model shard
/// read guard but the pin was written after the guard was released, so a
/// remove completing in that window observed no pin (nothing to clear) and the
/// late insert stranded a pin for a deleted version.
#[test]
fn activate_does_not_strand_a_pin_when_the_version_is_removed_concurrently() {
    // The hook is process-global and keyed by model name; a unique name keeps
    // the many parallel `activate` tests from consuming this test's pause.
    let model = format!("activation-race-{}", uuid::Uuid::new_v4());
    let reg = Arc::new(ModelRegistry::new());
    reg.register(&model, "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready(&model, "1").unwrap();

    let (reached_tx, reached_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *super::activation_hook::HOOK
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(super::activation_hook::Hook {
        model: model.clone(),
        reached: reached_tx,
        release: release_rx,
    });

    let activator_reg = reg.clone();
    let activator_model = model.clone();
    let activator =
        std::thread::spawn(move || activator_reg.activate_version(&activator_model, "1"));
    reached_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("activate never reached the pin write");

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let remover_reg = reg.clone();
    let remover_model = model.clone();
    let remover = std::thread::spawn(move || {
        let result = remover_reg.remove(&remover_model, "1");
        let _ = done_tx.send(());
        result
    });

    // Holding the model shard guard across the pin write is what keeps the
    // remove from deciding "nothing to clear" before the pin exists. If the
    // remove completes while activation is parked, the guard was released too
    // early.
    let removed_while_parked = done_rx
        .recv_timeout(std::time::Duration::from_millis(500))
        .is_ok();
    assert!(
        !removed_while_parked,
        "remove must not complete while activation holds the model shard guard"
    );

    release_tx.send(()).unwrap();
    assert!(activator.join().unwrap().unwrap());
    remover.join().unwrap().unwrap();

    assert!(
        reg.get(&model, Some("1")).is_none(),
        "the version must be removed"
    );
    assert_eq!(
        reg.active_version(&model),
        None,
        "a pin must not survive for a version removed during activation"
    );
}
