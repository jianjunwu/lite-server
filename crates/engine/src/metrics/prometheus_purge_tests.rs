// Per-version metric purge coverage, split out to keep `prometheus.rs` under
// the file-size ratchet.

/// Unloading a version must remove every per-(model,version) series —
/// long-running servers (tune/profile campaigns cycle many versions)
/// otherwise grow the label set without bound. Neighbor versions stay.
#[test]
fn remove_version_metrics_clears_all_per_version_series() {
    let _ = register_metrics();
    let model = "b2_clean_m";
    let version = "9";
    // Seed across label shapes: 2-label, 3-label, 4-label families.
    record_request_end(model, version, "2xx", 0.01);
    record_request_end(model, version, "5xx", 0.02);
    inc_queue_depth(model, version);
    set_active_workers(model, version, 2.0);
    set_worker_health(model, version, 0, true);
    set_worker_health(model, version, 1, false);
    record_worker_inference(model, version, 0, 3);
    record_stream_rejected(model, version, "4xx", 0.001, "concurrency_limit");
    inc_health_check(model, version, "ok");
    // Crash-signal and recycle-eviction counters are per-version families
    // too; the generic leftover sweep below proves both purge paths.
    record_worker_crash_signal(model, version, 9);
    record_recycle_streams_evicted(model, version, 1);
    // The reload-restore counter is a per-version family and must be
    // covered by the purge (seeded here so the leftover check below
    // proves it).
    record_model_reload_restore(model, version, ReloadRestoreStatus::Restored);
    // MODEL_LOAD_TOTAL is the lifecycle event log — it must SURVIVE the
    // cleanup (operators query it after unload).
    record_model_load(model, version, true);
    // Neighbor version must survive the cleanup.
    record_request_end(model, "8", "2xx", 0.01);

    remove_version_metrics(model, version);

    assert!(
        !gathered_has_series(
            "liteserver_worker_crash_signals_total",
            &[("model", model), ("version", version)]
        ),
        "crash-signal series for {model}/{version} must be purged on unload"
    );
    assert!(
        !gathered_has_series(
            "liteserver_recycle_streams_evicted_total",
            &[("model", model), ("version", version)]
        ),
        "recycle-eviction series for {model}/{version} must be purged on unload"
    );
    assert_eq!(
        MODEL_LOAD_TOTAL
            .with_label_values(&[model, version, "load", "success"])
            .get(),
        1.0,
        "load/unload event log must survive cleanup"
    );
    let families = REGISTRY.gather();
    let leftover: Vec<String> = families
        .iter()
        .filter(|mf| mf.name() != "liteserver_model_load_total")
        .flat_map(|mf| {
            mf.get_metric()
                .iter()
                .filter(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "model" && l.value() == model)
                        && m.get_label()
                            .iter()
                            .any(|l| l.name() == "version" && l.value() == version)
                })
                .map(|m| format!("{}:{:?}", mf.name(), m.get_label()))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        leftover.is_empty(),
        "series left after cleanup: {leftover:?}"
    );
    assert_eq!(
        REQUESTS_TOTAL.with_label_values(&[model, "8", "2xx"]).get(),
        1.0,
        "neighbor version must be untouched"
    );
}
