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
