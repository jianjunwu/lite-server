use super::*;
use crate::config::ModelConfig;

fn test_config() -> ModelConfig {
    ModelConfig {
        max_batch_size: 1,
        ..Default::default()
    }
}

fn tmp_dir() -> PathBuf {
    std::env::temp_dir().join(format!("lite-server-reg-test-{}", std::process::id()))
}

// --- Type assertions: DashMap enables sync (no .await) reads ---

#[test]
fn registry_models_is_dashmap() {
    fn assert_type<T>() {}
    assert_type::<DashMap<String, ModelEntry>>();
}

#[test]
fn registry_active_versions_is_dashmap() {
    fn assert_type<T>() {}
    assert_type::<DashMap<String, String>>();
}

#[test]
fn registry_get_is_sync_no_await() {
    let reg = ModelRegistry::new();
    // This must compile without .await — proves DashMap not RwLock
    let _ = reg.get("m1", Some("1"));
    let _ = reg.is_ready("m1", Some("1"));
    let _ = reg.active_version("m1");
    let _ = reg.list_loaded();
    let _ = reg.list_versions("m1");
}

// --- Basic lifecycle ---

#[test]
fn test_register_and_get() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let mv = reg.get("m1", Some("1")).unwrap();
    assert_eq!(mv.version.as_str(), "1");
    assert_eq!(mv.status, VersionStatus::Pending);
    assert_eq!(mv.loaded_at, None);
}

// --- Handshake tensor metadata recording (0.9.0) ---

fn declared_metadata(name: &str) -> crate::domain::WorkerMetadata {
    crate::domain::WorkerMetadata {
        inputs: vec![crate::domain::TensorMetadata {
            name: name.to_string(),
            datatype: "FP32".to_string(),
            shape: vec![-1, 4],
        }],
        outputs: vec![crate::domain::TensorMetadata {
            name: "output".to_string(),
            datatype: "FP32".to_string(),
            shape: vec![-1, 1],
        }],
    }
}

#[test]
fn worker_metadata_starts_undeclared() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    assert_eq!(reg.get("m1", Some("1")).unwrap().metadata, None);
}

#[test]
fn record_worker_metadata_keeps_the_first_non_empty_declaration() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    // An empty declaration is "nothing declared": it must neither be stored
    // nor block a later real declaration.
    reg.record_worker_metadata("m1", "1", crate::domain::WorkerMetadata::default());
    assert_eq!(reg.get("m1", Some("1")).unwrap().metadata, None);

    let first = declared_metadata("input");
    reg.record_worker_metadata("m1", "1", first.clone());
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().metadata,
        Some(first.clone())
    );

    // A matching later declaration (every worker of the version runs the
    // same model) is accepted silently.
    reg.record_worker_metadata("m1", "1", first.clone());
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().metadata,
        Some(first.clone())
    );

    // A conflicting later declaration is ignored: first-handshake-wins.
    reg.record_worker_metadata("m1", "1", declared_metadata("other"));
    assert_eq!(reg.get("m1", Some("1")).unwrap().metadata, Some(first));
}

#[test]
fn record_worker_metadata_ignores_unknown_versions() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    // No registry entry for these — must be a no-op, not a panic.
    reg.record_worker_metadata("ghost", "1", declared_metadata("input"));
    reg.record_worker_metadata("m1", "9", declared_metadata("input"));
    assert_eq!(reg.get("m1", Some("1")).unwrap().metadata, None);
}

#[test]
fn model_version_without_metadata_deserializes_for_compatibility() {
    // Snapshots written before the field existed must keep loading.
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    let mut value = serde_json::to_value(reg.get("m1", Some("1")).unwrap()).unwrap();
    value.as_object_mut().unwrap().remove("metadata");
    let mv: ModelVersion = serde_json::from_value(value).unwrap();
    assert_eq!(mv.metadata, None);
}

#[test]
fn test_register_duplicate_version_rejected() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    // Silent overwrite would orphan the old version's workers/queues.
    let err = reg
        .register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap_err();
    assert!(
        matches!(err, AppError::VersionAlreadyLoaded { ref model, ref version } if model.as_str() == "m1" && version.as_str() == "1"),
        "duplicate register must be rejected, got {err:?}"
    );

    // A different version of the same model is fine.
    reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
}

// --- Explicit state machine ---

#[test]
fn version_status_serializes_snake_case() {
    let cases = [
        (VersionStatus::Pending, "pending"),
        (VersionStatus::Loading, "loading"),
        (VersionStatus::WarmingUp, "warming_up"),
        (VersionStatus::Ready, "ready"),
        (VersionStatus::Impaired, "impaired"),
        (VersionStatus::Degraded, "degraded"),
        (VersionStatus::Failed, "failed"),
        (VersionStatus::Unloading, "unloading"),
    ];
    for (status, expected) in cases {
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, format!("\"{}\"", expected));
        let back: VersionStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(back, status);
    }
}

// --- WarmingUp state + last_failure ---

#[test]
fn test_mark_warming_up_sets_status_not_ready() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_warming_up("m1", "1").unwrap();
    let mv = reg.get("m1", Some("1")).unwrap();
    assert_eq!(mv.status, VersionStatus::WarmingUp);
    // WarmingUp is not Ready → not routable / not activatable.
    assert!(!reg.is_ready("m1", Some("1")));
}

#[test]
fn test_mark_failed_sets_status_and_last_failure() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_failed("m1", "1", "warmup inference returned error")
        .unwrap();
    let mv = reg.get("m1", Some("1")).unwrap();
    assert_eq!(mv.status, VersionStatus::Failed);
    assert_eq!(
        mv.last_failure.as_deref(),
        Some("warmup inference returned error")
    );
}

#[test]
fn test_mark_ready_rejects_failed_and_unloading() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_failed("m1", "1", "prior load crash").unwrap();
    assert!(reg.get("m1", Some("1")).unwrap().last_failure.is_some());

    // A Failed version is torn down: a stale load completion must not
    // resurrect it as Ready.
    assert!(matches!(
        reg.mark_ready("m1", "1"),
        Err(AppError::Internal(_))
    ));
    let mv = reg.get("m1", Some("1")).unwrap();
    assert_eq!(mv.status, VersionStatus::Failed);
    assert!(mv.last_failure.is_some());

    // Same for a version that unload has already claimed.
    reg.set_status("m1", "1", VersionStatus::Unloading).unwrap();
    assert!(matches!(
        reg.mark_ready("m1", "1"),
        Err(AppError::Internal(_))
    ));
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().status,
        VersionStatus::Unloading
    );
}

#[test]
fn test_mark_warming_up_rejects_failed_and_unloading() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_failed("m1", "1", "prior load crash").unwrap();
    assert!(matches!(
        reg.mark_warming_up("m1", "1"),
        Err(AppError::Internal(_))
    ));
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().status,
        VersionStatus::Failed
    );

    reg.set_status("m1", "1", VersionStatus::Unloading).unwrap();
    assert!(matches!(
        reg.mark_warming_up("m1", "1"),
        Err(AppError::Internal(_))
    ));
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().status,
        VersionStatus::Unloading
    );
}

#[test]
fn test_mark_ready_and_warming_up_still_allow_normal_transitions() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    reg.mark_warming_up("m1", "1").unwrap();
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().status,
        VersionStatus::WarmingUp
    );
    reg.mark_ready("m1", "1").unwrap();
    assert_eq!(
        reg.get("m1", Some("1")).unwrap().status,
        VersionStatus::Ready
    );
    // Runtime recovery (Impaired/Degraded) and respawn re-affirm Ready.
    reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.set_status("m1", "1", VersionStatus::Degraded).unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
    reg.mark_ready("m1", "1").unwrap();
}

#[test]
fn test_mark_warming_up_and_failed_nonexistent_errors() {
    let reg = ModelRegistry::new();
    assert!(reg.mark_warming_up("nope", "1").is_err());
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    assert!(reg.mark_failed("m1", "9", "x").is_err());
}

// --- cache_registry stale pin: a pin seeded by restore is only a
// hint; when the pinned version fails to reload, it must read as not
// usable so reconcile's auto-activate fallback can promote a healthy one. ---

#[test]
fn active_version_is_ready_false_when_no_active_version() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("m1", "1").unwrap();
    assert!(!reg.active_version_is_ready("m1"));
}

#[test]
fn active_version_is_ready_true_when_pinned_version_ready() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.activate_version("m1", "1").unwrap();
    assert!(reg.active_version_is_ready("m1"));
}

#[test]
fn active_version_is_ready_false_when_pinned_version_failed() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.force_pin_active_version("m1", "1");
    reg.mark_failed("m1", "1", "warmup crash").unwrap();
    assert!(!reg.active_version_is_ready("m1"));
}

#[test]
fn active_version_is_ready_false_when_pinned_version_loading() {
    // SyntaxError crash: load_model returns Err, version left at Loading.
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Loading).unwrap();
    reg.force_pin_active_version("m1", "1");
    assert!(!reg.active_version_is_ready("m1"));
}

#[test]
fn active_version_is_ready_treats_impaired_as_serving() {
    // `active_version_is_ready` gates reconcile's auto-activate fallback
    // (reconcile.rs:120). A partially-impaired version (some workers
    // ejected) KEEPS SERVING — `routing_pick` and `has_serving` treat
    // `Ready | Impaired` as serving and the circuit self-heals the slot.
    // Reading an Impaired active version as "not usable" lets reconcile
    // steal activation to `versions_loaded[0]` at runtime, abandoning the
    // admin-intended (still-serving) version. The pin-stranded case this
    // prevents (Failed/Loading/WarmingUp/Pending) must still read false.
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.activate_version("m1", "1").unwrap();
    // Runtime: a worker is ejected → version is impaired but KEEPS SERVING.
    reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
    assert!(
        reg.active_version_is_ready("m1"),
        "an Impaired active version is still serving (Ready|Impaired) and \
             must read as usable, else reconcile steals activation at runtime"
    );
}

#[test]
fn active_version_is_ready_rejects_a_degraded_version() {
    // `Degraded` means NO worker is left in rotation, so the version does
    // not serve. Reconcile is then free to re-activate a usable version
    // rather than leaving the model bound to one that cannot answer.
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.activate_version("m1", "1").unwrap();
    reg.set_status("m1", "1", VersionStatus::Degraded).unwrap();
    assert!(
        !reg.active_version_is_ready("m1"),
        "a Degraded active version has no usable worker and must not read \
             as serving"
    );
}

#[test]
fn server_status_warming_up_is_initializing_not_serving() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_warming_up("m1", "1").unwrap();
    let status = reg.server_status();
    assert!(!status.has_serving(), "WarmingUp must not count as serving");
    assert_eq!(
        status.initializing(),
        vec![("m1".to_string(), "1".to_string())],
        "WarmingUp must count as initializing (startupz)"
    );
    assert!(status.serving_model_names().is_empty());
}

#[test]
fn server_status_carries_last_failure() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_failed("m1", "1", "cuda oom during warmup")
        .unwrap();
    let status = reg.server_status();
    let e = status
        .entries
        .iter()
        .find(|e| e.name.as_str() == "m1" && e.version.as_str() == "1")
        .unwrap();
    assert_eq!(e.status, VersionStatus::Failed);
    assert_eq!(e.last_failure.as_deref(), Some("cuda oom during warmup"));
}

#[test]
fn routing_pick_excludes_warming_up() {
    let reg = ModelRegistry::new();
    for v in ["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
    }
    reg.mark_ready("m1", "1").unwrap();
    reg.mark_warming_up("m1", "2").unwrap();
    reg.set_weights(
        "m1",
        &HashMap::from([("1".into(), 1u32), ("2".into(), 100u32)]),
    )
    .unwrap();
    // v2 has 100% weight but is WarmingUp → never picked; v1 is the only
    // serving candidate. Run many times to be sure.
    for _ in 0..50 {
        assert_eq!(reg.routing_pick("m1"), Some("1".to_string()));
    }
}

#[test]
fn test_mark_ready_stamps_loaded_at_once() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    reg.mark_ready("m1", "1").unwrap();
    let first = reg.get("m1", Some("1")).unwrap();
    assert_eq!(first.status, VersionStatus::Ready);
    let stamped = first.loaded_at.expect("loaded_at stamped on first Ready");

    // Impaired → Ready (coordinator / respawn path) preserves the stamp.
    reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
    reg.mark_ready("m1", "1").unwrap();
    let second = reg.get("m1", Some("1")).unwrap();
    assert_eq!(second.loaded_at, Some(stamped));
}

#[test]
fn test_mark_ready_nonexistent_errors() {
    let reg = ModelRegistry::new();
    assert!(reg.mark_ready("nope", "1").is_err());
}

// --- LRU last_used_at ---

#[test]
fn test_touch_last_used_sets_and_coalesces() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    assert!(reg.get("m1", Some("1")).unwrap().last_used_at.is_none());

    reg.touch_last_used("m1", "1");
    let first = reg
        .get("m1", Some("1"))
        .unwrap()
        .last_used_at
        .expect("touch must set last_used_at");

    // Coarse (1s): an immediate second touch is a no-op, keeping the hot
    // path on a shared read instead of a per-request write.
    reg.touch_last_used("m1", "1");
    let second = reg.get("m1", Some("1")).unwrap().last_used_at.unwrap();
    assert_eq!(first, second);
}

#[test]
fn test_touch_last_used_missing_is_noop() {
    let reg = ModelRegistry::new();
    reg.touch_last_used("nope", "1"); // unknown model — must not panic
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.touch_last_used("m1", "2"); // unknown version — must not panic
    assert!(reg.get("m1", Some("1")).unwrap().last_used_at.is_none());
}

#[test]
fn test_lru_eviction_candidate_skips_active_prefers_never_used() {
    let reg = ModelRegistry::new();
    for v in ["1", "2", "3"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.activate_version("m1", "3").unwrap();

    // "2" never used → first candidate; active "3" is never picked.
    reg.touch_last_used("m1", "1");
    assert_eq!(reg.lru_eviction_candidate("m1"), Some("2".to_string()));

    // All non-active used → candidate is one of them, never active "3".
    reg.touch_last_used("m1", "2");
    let c = reg.lru_eviction_candidate("m1").unwrap();
    assert!(
        c == "1" || c == "2",
        "active version must never be a candidate"
    );
}

#[test]
fn test_lru_eviction_candidate_none_when_only_active_loaded() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.activate_version("m1", "1").unwrap();
    assert_eq!(reg.lru_eviction_candidate("m1"), None);
}

// --- Weighted routing ---

#[test]
fn test_set_weights_atomic_and_unlisted_zeroed() {
    let reg = ModelRegistry::new();
    for v in ["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
    }

    reg.set_weights(
        "m1",
        &HashMap::from([("1".into(), 90u32), ("2".into(), 10)]),
    )
    .unwrap();
    assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 90);
    assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 10);

    // Atomic full-set: versions not listed in the new map are zeroed.
    reg.set_weights("m1", &HashMap::from([("2".into(), 50u32)]))
        .unwrap();
    assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 0);
    assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 50);
}

#[test]
fn test_set_weights_unknown_version_rejected() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    let err = reg
        .set_weights("m1", &HashMap::from([("nope".into(), 100u32)]))
        .unwrap_err();
    assert!(matches!(err, AppError::Validation(_)), "got {err:?}");
    // Rejected wholesale: the valid version's weight is untouched.
    assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 0);

    assert!(reg.set_weights("nope", &HashMap::new()).is_err());
}

#[test]
fn test_register_inherits_strategy_weights() {
    let reg = ModelRegistry::new();
    let strategy = ModelStrategyConfig {
        name: "m1".to_string(),
        weights: Some(HashMap::from([("1".to_string(), 80u32)])),
        ..Default::default()
    };
    reg.set_strategy("m1", &strategy).unwrap();

    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 80);
    assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 0);
}

#[test]
fn test_routing_pick_deterministic_single_candidate() {
    let reg = ModelRegistry::new();
    for v in ["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.set_weights(
        "m1",
        &HashMap::from([("1".into(), 100u32), ("2".into(), 0)]),
    )
    .unwrap();
    for _ in 0..20 {
        assert_eq!(reg.routing_pick("m1"), Some("1".to_string()));
    }
}

#[test]
fn test_routing_pick_excludes_not_serving_and_zero_weight() {
    let reg = ModelRegistry::new();
    for v in ["1", "2", "3"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.set_weights(
        "m1",
        &HashMap::from([
            ("1".into(), 100u32),
            ("2".into(), 1u32),
            ("3".into(), 100u32),
        ]),
    )
    .unwrap();
    // "1" Failed and "3" still Loading (reset below) → only "2" is eligible.
    reg.set_status("m1", "1", VersionStatus::Failed).unwrap();
    reg.set_status("m1", "3", VersionStatus::Loading).unwrap();
    for _ in 0..20 {
        assert_eq!(reg.routing_pick("m1"), Some("2".to_string()));
    }

    // Impaired still counts as serving.
    reg.set_status("m1", "2", VersionStatus::Impaired).unwrap();
    assert_eq!(reg.routing_pick("m1"), Some("2".to_string()));

    // Degraded does not: no worker is left in rotation, so routing must not
    // hand it traffic (callers fall back to the active version).
    reg.set_status("m1", "2", VersionStatus::Degraded).unwrap();
    assert_eq!(reg.routing_pick("m1"), None);
}

#[test]
fn test_routing_pick_none_when_no_candidate() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    // All weights zero (default) → None (caller falls back to active).
    assert_eq!(reg.routing_pick("m1"), None);
    // Weight > 0 but not serving → None.
    reg.set_weights("m1", &HashMap::from([("1".into(), 100u32)]))
        .unwrap();
    assert_eq!(reg.routing_pick("m1"), None, "Pending is not serving");
    // Unknown model → None.
    assert_eq!(reg.routing_pick("nope"), None);
}

#[test]
fn test_activate_version_does_not_touch_weights() {
    // Registry-level activate moves the pointer only: the weight
    // hard-switch lives in the HTTP handler, so internal re-activations
    // (e.g. auto-recycle reload) never clobber a canary split.
    let reg = ModelRegistry::new();
    for v in ["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.set_weights(
        "m1",
        &HashMap::from([("1".into(), 90u32), ("2".into(), 10)]),
    )
    .unwrap();

    reg.activate_version("m1", "2").unwrap();
    assert_eq!(reg.get("m1", Some("1")).unwrap().weight, 90);
    assert_eq!(reg.get("m1", Some("2")).unwrap().weight, 10);
}

#[test]
fn test_routing_pick_distribution_roughly_proportional() {
    let reg = ModelRegistry::new();
    for v in ["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.set_weights(
        "m1",
        &HashMap::from([("1".into(), 90u32), ("2".into(), 10)]),
    )
    .unwrap();

    let mut v2 = 0usize;
    let n = 10_000;
    for _ in 0..n {
        if reg.routing_pick("m1").as_deref() == Some("2") {
            v2 += 1;
        }
    }
    // Expected 1000 ± wide tolerance (best-effort weights, no flake).
    assert!(
        (500..=1500).contains(&v2),
        "v2 picked {v2}/{n} times, expected ~10%"
    );
}

// --- Server-wide status rollup ---

#[test]
fn server_status_empty_registry_not_serving_nor_initializing() {
    let reg = ModelRegistry::new();
    let status = reg.server_status();
    assert!(!status.has_serving());
    assert!(status.initializing().is_empty());
    assert!(status.serving_model_names().is_empty());
}

fn strategy_with_default(default: Option<&str>) -> crate::config::ModelStrategyConfig {
    crate::config::ModelStrategyConfig {
        name: "m1".to_string(),
        load_policy: "explicit".to_string(),
        default_version: default.map(|s| s.to_string()),
        ..Default::default()
    }
}

/// With no configured `default_version`, the replacement for a deleted
/// active version must be DETERMINISTIC. It used to be "the first serving
/// version found while iterating a `HashMap`" — neither the newest nor the
/// configured default, and different from run to run.
#[test]
fn removing_the_active_version_picks_the_highest_serving_replacement() {
    let reg = ModelRegistry::new();
    for v in ["1", "2", "3"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.activate_version("m1", "2").unwrap();

    reg.remove("m1", "2").unwrap();

    assert_eq!(
        reg.active_version("m1").as_deref(),
        Some("3"),
        "the replacement must be the highest serving version"
    );
}

/// When the operator declared a `default_version` and traffic is on another
/// version, deleting the active one must restore the declared default —
/// not silently move to whatever else is co-loaded.
#[test]
fn removing_the_active_version_prefers_the_configured_default() {
    let reg = ModelRegistry::new();
    for v in ["1", "2", "3"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    // Declared default is 1; traffic is on 2.
    reg.set_strategy("m1", &strategy_with_default(Some("1")))
        .unwrap();
    reg.activate_version("m1", "2").unwrap();

    reg.remove("m1", "2").unwrap();

    assert_eq!(
        reg.active_version("m1").as_deref(),
        Some("1"),
        "deleting the active version must restore the configured default_version while it \
             is still serving"
    );
}

#[test]
fn server_status_impaired_counts_as_serving() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Impaired).unwrap();
    let status = reg.server_status();
    assert!(status.has_serving());
    assert_eq!(status.serving_model_names(), vec!["m1".to_string()]);
    assert!(status.initializing().is_empty());
}

#[test]
fn server_status_degraded_is_not_serving() {
    // Readiness must never claim a version serves when the request gate
    // refuses it — that mismatch is what made /readyz return 200 while
    // every inference to the model returned 503.
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("m1", "1").unwrap();
    reg.set_status("m1", "1", VersionStatus::Degraded).unwrap();
    let status = reg.server_status();
    assert!(!status.has_serving(), "Degraded has no usable worker");
    assert!(status.serving_model_names().is_empty());
    assert!(
        !reg.is_ready("m1", Some("1")),
        "the request gate must agree with the readiness rollup"
    );
}

#[test]
fn server_status_pending_and_loading_are_initializing() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap(); // Pending
    reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "2", VersionStatus::Loading).unwrap();
    let status = reg.server_status();
    assert!(!status.has_serving());
    let mut init = status.initializing();
    init.sort();
    assert_eq!(
        init,
        vec![
            ("m1".to_string(), "1".to_string()),
            ("m1".to_string(), "2".to_string()),
        ]
    );
}

#[test]
fn server_status_sorted_and_carries_workers_and_loaded_at() {
    let reg = ModelRegistry::new();
    reg.register("b", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("a", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.mark_ready("a", "1").unwrap();
    let status = reg.server_status();
    let names: Vec<&str> = status.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["a", "b"]);
    let a = &status.entries[0];
    assert_eq!(a.status, VersionStatus::Ready);
    assert!(a.loaded_at.is_some());
    assert_eq!(a.workers, 0);
}

#[test]
fn test_set_status() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();

    let mv = reg.get("m1", Some("1")).unwrap();
    assert_eq!(mv.status, VersionStatus::Ready);
}

#[test]
fn test_is_ready() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    assert!(!reg.is_ready("m1", Some("1")));

    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();

    assert!(reg.is_ready("m1", Some("1")));
}

#[test]
fn test_is_ready_nonexistent() {
    let reg = ModelRegistry::new();
    assert!(!reg.is_ready("nope", Some("1")));
}

// --- Activate version ---

#[test]
fn test_activate_version() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();

    let ok = reg.activate_version("m1", "1").unwrap();
    assert!(ok);
    assert_eq!(reg.active_version("m1"), Some("1".to_string()));
}

#[test]
fn test_activate_not_ready_fails() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let ok = reg.activate_version("m1", "1").unwrap();
    assert!(!ok);
    assert_eq!(reg.active_version("m1"), None);
}

#[test]
fn test_activate_nonexistent_model_errors() {
    let reg = ModelRegistry::new();
    let result = reg.activate_version("nope", "1");
    assert!(result.is_err());
}

// --- Deactivate ---

#[test]
fn test_deactivate() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
    reg.activate_version("m1", "1").unwrap();

    reg.deactivate("m1");
    assert_eq!(reg.active_version("m1"), None);
}

// --- Multiple versions ---

#[test]
fn test_multiple_versions() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let versions = reg.list_versions("m1");
    assert_eq!(versions.len(), 2);
}

#[test]
fn test_activate_switches_version() {
    let reg = ModelRegistry::new();
    for v in &["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", v, VersionStatus::Ready).unwrap();
    }

    reg.activate_version("m1", "1").unwrap();
    assert_eq!(reg.active_version("m1"), Some("1".to_string()));

    reg.activate_version("m1", "2").unwrap();
    assert_eq!(reg.active_version("m1"), Some("2".to_string()));
}

// --- Remove ---

#[test]
fn test_remove_version() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    reg.remove("m1", "1").unwrap();
    assert!(reg.get("m1", Some("1")).is_none());
}

#[test]
fn test_remove_auto_activates_another_ready() {
    let reg = ModelRegistry::new();
    for v in &["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.set_status("m1", v, VersionStatus::Ready).unwrap();
    }
    reg.activate_version("m1", "1").unwrap();

    reg.remove("m1", "1").unwrap();
    // Should auto-activate v2
    assert_eq!(reg.active_version("m1"), Some("2".to_string()));
}

#[test]
fn test_remove_active_no_other_ready_clears_active() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
    reg.activate_version("m1", "1").unwrap();

    reg.remove("m1", "1").unwrap();
    assert_eq!(reg.active_version("m1"), None);
}

#[test]
fn test_remove_last_version_removes_model() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    reg.remove("m1", "1").unwrap();
    assert!(reg.list_loaded().is_empty());
}

// --- list_loaded ---

#[test]
fn test_list_loaded_empty() {
    let reg = ModelRegistry::new();
    assert!(reg.list_loaded().is_empty());
}

#[test]
fn test_list_loaded_multiple_models() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("m2", "1", test_config(), ModelType::Ensemble, tmp_dir())
        .unwrap();

    let loaded = reg.list_loaded();
    assert_eq!(loaded.len(), 2);
}

// --- Set workers ---

#[test]
fn test_set_workers() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let workers = vec![WorkerInfo {
        worker_id: 0.into(),
        device: "cpu:0".to_string(),
        endpoint: "ipc:///tmp/w0.sock".to_string(),
        pid: Some(1234),
        status: WorkerStatus::Ready,
        capacity: None,
    }];
    reg.set_workers("m1", "1", workers).unwrap();

    let mv = reg.get("m1", Some("1")).unwrap();
    assert_eq!(mv.workers.len(), 1);
    assert_eq!(mv.workers[0].pid, Some(1234));
}

// --- get with active version ---

#[test]
fn test_get_uses_active_version_when_none_specified() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
    reg.activate_version("m1", "1").unwrap();

    let mv = reg.get("m1", None).unwrap();
    assert_eq!(mv.version.as_str(), "1");
}

#[test]
fn test_get_returns_none_when_no_active() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let mv = reg.get("m1", None);
    assert!(mv.is_none());
}

// --- Strategy ---

#[test]
fn test_set_strategy_roundtrip() {
    let reg = ModelRegistry::new();
    let strategy = ModelStrategyConfig {
        name: "m1".to_string(),
        load_policy: "latest".to_string(),
        max_loaded_versions: Some(2),
        ..Default::default()
    };

    reg.set_strategy("m1", &strategy).unwrap();
    let got = reg.strategy("m1").unwrap();
    assert_eq!(got.load_policy, "latest");
    assert_eq!(got.max_loaded_versions, Some(2));
}

// --- set_status on nonexistent ---

#[test]
fn test_set_status_nonexistent_model_errors() {
    let reg = ModelRegistry::new();
    let result = reg.set_status("nope", "1", VersionStatus::Ready);
    assert!(result.is_err());
}

#[test]
fn test_set_status_nonexistent_version_errors() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();

    let result = reg.set_status("m1", "99", VersionStatus::Ready);
    assert!(result.is_err());
}

// --- Concurrent access ---

#[test]
fn test_list_loaded_keys() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("m2", "1", test_config(), ModelType::Ensemble, tmp_dir())
        .unwrap();

    let keys = reg.list_loaded_keys();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&("m1".to_string(), "1".to_string())));
    assert!(keys.contains(&("m1".to_string(), "2".to_string())));
    assert!(keys.contains(&("m2".to_string(), "1".to_string())));
}

#[test]
fn test_list_loaded_keys_empty() {
    let reg = ModelRegistry::new();
    assert!(reg.list_loaded_keys().is_empty());
}

#[tokio::test]
async fn test_concurrent_reads_and_writes() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_status("m1", "1", VersionStatus::Ready).unwrap();
    reg.activate_version("m1", "1").unwrap();

    let reg_clone = reg.clone();
    let mut handles = Vec::new();

    // Spawn concurrent readers
    for _ in 0..10 {
        let r = reg_clone.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..100 {
                assert!(r.is_ready("m1", Some("1")));
                let _ = r.get("m1", None);
                let _ = r.active_version("m1");
            }
        }));
    }

    // Spawn concurrent writers
    for i in 0..5 {
        let r = reg_clone.clone();
        handles.push(tokio::spawn(async move {
            let v = format!("{}", i + 2);
            r.register("m1", &v, test_config(), ModelType::LitAPI, tmp_dir())
                .unwrap();
            r.set_status("m1", &v, VersionStatus::Ready).unwrap();
        }));
    }

    for h in handles {
        h.await.unwrap();
    }
}

/// Removing a version must
/// also drop its key from the entry's strategy `weights` map — a dead
/// key there is a dirty read for anything that reads weights directly.
#[test]
fn remove_version_drops_dead_weight_key() {
    let reg = ModelRegistry::new();
    reg.register("m1", "1", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.register("m1", "2", test_config(), ModelType::LitAPI, tmp_dir())
        .unwrap();
    reg.set_weights(
        "m1",
        &HashMap::from([("1".into(), 60u32), ("2".into(), 40)]),
    )
    .unwrap();

    reg.remove("m1", "1").unwrap();

    let snap = reg.snapshot_strategies();
    assert_eq!(snap.len(), 1, "model entry must survive while v2 remains");
    let weights = &snap[0].3;
    assert!(
        !weights.contains_key("1"),
        "deleted version must not leave a dead weight key: {weights:?}"
    );
    assert_eq!(weights.get("2"), Some(&40));
}

#[test]
fn test_routing_pick_with_large_weights_does_not_overflow() {
    // u32 weight sum: two versions at 3e9 each overflow the `total`
    // accumulator (debug builds panic, release wraps to garbage). Weights
    // come from operator config, so this is config-error territory — but
    // the pick must not panic or misdistribute.
    let reg = ModelRegistry::new();
    for v in ["1", "2"] {
        reg.register("m1", v, test_config(), ModelType::LitAPI, tmp_dir())
            .unwrap();
        reg.mark_ready("m1", v).unwrap();
    }
    reg.set_weights(
        "m1",
        &HashMap::from([
            ("1".into(), 3_000_000_000u32),
            ("2".into(), 3_000_000_000u32),
        ]),
    )
    .unwrap();
    for _ in 0..50 {
        assert!(
            reg.routing_pick("m1").is_some(),
            "weighted pick must not panic on a large weight sum"
        );
    }
}
