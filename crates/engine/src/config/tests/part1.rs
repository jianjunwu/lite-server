use super::super::*;

use std::fs;

// --- Default values ---

#[test]
fn telemetry_protocol_http_fails_validation_when_enabled() {
    // protocol=http is not implemented yet (docs mark it reserved) — when
    // enabled, fail fast at startup instead of warning and silently disabling
    // telemetry.
    let mut cfg = Config::default();
    cfg.telemetry.enabled = true;
    cfg.telemetry.protocol = TelemetryProtocol::Http;
    let err = cfg
        .validate()
        .expect_err("protocol=http + enabled 必须 fail-fast");
    assert!(
        err.to_string().contains("telemetry.protocol"),
        "报错须点名字段: {err}"
    );
    // grpc (the default) and enabled=false are unaffected.
    cfg.telemetry.protocol = TelemetryProtocol::Grpc;
    assert!(cfg.validate().is_ok());
    cfg.telemetry.protocol = TelemetryProtocol::Http;
    cfg.telemetry.enabled = false;
    assert!(cfg.validate().is_ok());
}

#[test]
fn warmup_policy_default_is_disabled() {
    let p = WarmupPolicy::default();
    assert!(!p.enabled);
    assert!(p.samples.is_empty());
    assert_eq!(p.timeout_secs, 0.0);
}

#[test]
fn warmup_samples_parse_with_iteration_defaults() {
    // New schema: the samples list covers multiple input shapes/batches
    // (the Triton ModelWarmup pattern); iterations defaults to 1.
    let p: WarmupPolicy = serde_yaml::from_str(
            "enabled: true\nsamples:\n  - input_ref: warmup/batch1.json\n  - input_ref: warmup/batch8.json\n    iterations: 4\ntimeout_secs: 10.0\n",
        )
        .unwrap();
    assert!(p.enabled);
    assert_eq!(p.samples.len(), 2);
    assert_eq!(p.samples[0].input_ref, "warmup/batch1.json");
    assert_eq!(p.samples[0].iterations, 1, "iterations 缺省 1");
    assert_eq!(p.samples[1].iterations, 4);
    assert_eq!(p.timeout_secs, 10.0);
}

#[test]
fn warmup_scope_defaults_to_worker() {
    // Every worker process has its own engine state (CUDA
    // graphs / allocator pools), so the default must warm ALL workers —
    // `worker` scope, not the legacy version-wide single pass.
    let p: WarmupPolicy =
        serde_yaml::from_str("enabled: true\nsamples:\n  - input_ref: warmup/input.json\n")
            .unwrap();
    assert_eq!(p.scope, WarmupScope::Worker);
}

#[test]
fn warmup_scope_version_parses() {
    let p: WarmupPolicy = serde_yaml::from_str(
        "enabled: true\nscope: version\nsamples:\n  - input_ref: warmup/input.json\n",
    )
    .unwrap();
    assert_eq!(p.scope, WarmupScope::Version);
}

#[test]
fn warmup_scope_invalid_value_rejected() {
    let res: Result<WarmupPolicy, _> = serde_yaml::from_str(
        "enabled: true\nscope: bogus\nsamples:\n  - input_ref: warmup/input.json\n",
    );
    assert!(res.is_err(), "unknown scope variant must fail to parse");
}

#[test]
fn warmup_respawn_flag_defaults_to_true() {
    // A respawned replacement worker is a cold process, so re-warming
    // after respawn defaults on; `respawn: false`
    // opts out.
    let p: WarmupPolicy =
        serde_yaml::from_str("enabled: true\nsamples:\n  - input_ref: warmup/input.json\n")
            .unwrap();
    assert!(p.respawn, "respawn re-warm must default on");
    let p: WarmupPolicy = serde_yaml::from_str(
        "enabled: true\nrespawn: false\nsamples:\n  - input_ref: warmup/input.json\n",
    )
    .unwrap();
    assert!(!p.respawn);
    assert!(WarmupPolicy::default().respawn);
}

#[test]
fn warmup_batch4_knobs_parse_with_defaults() {
    // Total budget / concurrency / retries are all additive —
    // defaults preserve the pre-knob behavior (no total budget, serial,
    // fail-fast).
    let p: WarmupPolicy =
        serde_yaml::from_str("enabled: true\nsamples:\n  - input_ref: warmup/input.json\n")
            .unwrap();
    assert_eq!(p.total_timeout_secs, 0.0, "no total budget by default");
    assert_eq!(p.concurrency, 1, "serial by default");
    assert_eq!(p.retries, 0, "fail-fast by default");

    let p: WarmupPolicy = serde_yaml::from_str(
            "enabled: true\ntotal_timeout_secs: 30.0\nconcurrency: 4\nretries: 2\nsamples:\n  - input_ref: warmup/input.json\n",
        )
        .unwrap();
    assert_eq!(p.total_timeout_secs, 30.0);
    assert_eq!(p.concurrency, 4);
    assert_eq!(p.retries, 2);
}

#[test]
fn warmup_sample_route_and_headers_parse_with_defaults() {
    // A sample may target a custom @route with explicit headers;
    // defaults keep the /predict queue path.
    let s: WarmupSample = serde_yaml::from_str("input_ref: warmup/in.json\n").unwrap();
    assert_eq!(s.route, "/predict", "default route is the inference path");
    assert!(s.headers.is_empty());

    let s: WarmupSample = serde_yaml::from_str(
        "input_ref: warmup/in.json\nroute: /preprocess\nheaders:\n  x-mode: warm\n",
    )
    .unwrap();
    assert_eq!(s.route, "/preprocess");
    assert_eq!(s.headers.get("x-mode").map(String::as_str), Some("warm"));
}

#[test]
fn warmup_sample_stream_mode_parses_with_defaults() {
    // Mode defaults to unary; completion stays None unless
    // explicitly set (first_chunk is the point-of-use default).
    let s: WarmupSample = serde_yaml::from_str("input_ref: warmup/in.json\n").unwrap();
    assert_eq!(s.mode, WarmupSampleMode::Unary);
    assert_eq!(s.completion, None);

    let s: WarmupSample =
        serde_yaml::from_str("input_ref: warmup/in.json\nmode: stream\ncompletion: drain\n")
            .unwrap();
    assert_eq!(s.mode, WarmupSampleMode::Stream);
    assert_eq!(s.completion, Some(WarmupStreamCompletion::Drain));
}

#[test]
fn warmup_sample_stream_mode_validation() {
    // stream mode is an inference-stream concept: combining it with a
    // custom route is unsupported (route streaming is out of scope, and a
    // silent skip would leave the handler cold); completion without
    // mode: stream is a config mistake worth failing fast on.
    let mut p = WarmupPolicy {
        enabled: true,
        samples: vec![WarmupSample {
            input_ref: "w/in.json".to_string(),
            mode: WarmupSampleMode::Stream,
            route: "/custom".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(
        p.validate().is_err(),
        "stream mode + custom route must be rejected"
    );

    p.samples[0].route = "/predict".to_string();
    p.samples[0].mode = WarmupSampleMode::Unary;
    p.samples[0].completion = Some(WarmupStreamCompletion::Drain);
    assert!(
        p.validate().is_err(),
        "completion without mode: stream must be rejected"
    );
}

#[test]
fn warmup_sample_route_and_header_validation() {
    // route must be an absolute path; header keys must be HTTP token chars.
    for (route, why) in [("", "empty"), ("preprocess", "no leading slash")] {
        let p = WarmupPolicy {
            enabled: true,
            samples: vec![WarmupSample {
                input_ref: "w/in.json".to_string(),
                route: route.to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(
            p.validate().is_err(),
            "route {route:?} ({why}) must fail validation"
        );
    }
    let p = WarmupPolicy {
        enabled: true,
        samples: vec![WarmupSample {
            input_ref: "w/in.json".to_string(),
            headers: [("bad header".to_string(), "v".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(
        p.validate().is_err(),
        "a space in a header key must fail validation"
    );
}

#[test]
fn warmup_legacy_fields_fail_fast_with_migration_pointer() {
    // Legacy dummy_input_ref/iterations shapes fail fast and point at the
    // migration (hard cutover; a silent no-op would quietly restore the
    // first-request spike — worse than an error).
    for yaml in [
        "enabled: true\niterations: 2\ndummy_input_ref: warmup/input.json\n",
        "enabled: true\ndummy_input_ref: warmup/input.json\n",
    ] {
        let p: WarmupPolicy = serde_yaml::from_str(yaml).unwrap();
        let err = p
            .validate()
            .expect_err("legacy warmup shape must fail validation");
        assert!(err.to_string().contains("M7"), "error must name M7: {err}");
    }
}

#[test]
fn warmup_enabled_requires_nonempty_samples_with_input_ref() {
    let p: WarmupPolicy = serde_yaml::from_str("enabled: true\n").unwrap();
    assert!(
        p.validate().is_err(),
        "enabled but samples empty → fail-fast"
    );
    let p: WarmupPolicy =
        serde_yaml::from_str("enabled: true\nsamples:\n  - input_ref: \"\"\n").unwrap();
    assert!(p.validate().is_err(), "empty input_ref → fail-fast");
    // Explicit enabled:false plus empty samples is valid (an explicit warmup-off).
    let p: WarmupPolicy = serde_yaml::from_str("enabled: false\n").unwrap();
    assert!(p.validate().is_ok());
}

#[test]
fn warmup_legacy_config_file_fails_load() {
    // End to end: a config.yaml with legacy fields fails directly in
    // load_model_config (the reconcile/ensemble swallow points now surface
    // visible errors instead of silently defaulting).
    let tmp = std::env::temp_dir().join(format!("liteserver-warmup-m7-{}", std::process::id()));
    fs::create_dir_all(&tmp).unwrap();
    let path = tmp.join("config.yaml");
    fs::write(
            &path,
            "policies:\n  warmup:\n    enabled: true\n    iterations: 2\n    dummy_input_ref: warmup/input.json\n",
        )
        .unwrap();
    let err = load_model_config(&path).expect_err("legacy warmup config must fail to load");
    assert!(err.to_string().contains("M7"), "error must name M7: {err}");
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn warmup_effective_timeout_owns_then_falls_back_then_unbounded() {
    // Own timeout wins.
    let p = WarmupPolicy {
        enabled: true,
        timeout_secs: 5.0,
        ..Default::default()
    };
    assert_eq!(
        p.effective_timeout(60.0),
        Some(Duration::from_secs_f32(5.0))
    );
    // Falls back to the model request_timeout.
    let p = WarmupPolicy::default();
    assert_eq!(
        p.effective_timeout(30.0),
        Some(Duration::from_secs_f32(30.0))
    );
    // Both zero → unbounded.
    assert_eq!(p.effective_timeout(0.0), None);
}

#[test]
fn model_policies_is_empty_includes_warmup() {
    let mut p = ModelPolicies::default();
    assert!(p.is_empty());
    p.warmup = Some(WarmupPolicy::default());
    assert!(!p.is_empty());
}

#[test]
fn test_server_config_defaults() {
    let cfg = ServerConfig::default();
    assert_eq!(cfg.http_port, 8000);
    assert_eq!(cfg.grpc_port, 8001);
    assert_eq!(cfg.host, "0.0.0.0");
    assert_eq!(cfg.timeout, 30.0);
    assert_eq!(cfg.graceful_timeout, 30.0);
    assert_eq!(cfg.keepalive_timeout, 5.0);
    assert_eq!(cfg.shutdown_stream_grace_ms, 2000);
}

#[test]
fn test_config_defaults() {
    let cfg = Config::default();
    assert_eq!(cfg.server.http_port, 8000);
    assert!(cfg.grpc.enabled);
    assert!(cfg.metrics.enabled);
    assert_eq!(cfg.model_repository.path, "./model_repo");
    assert!(cfg.features.streaming);
    assert!(cfg.features.websocket_streaming);
    assert!(cfg.features.streaming_metrics);
    // x-lite-version pinning is off by default (breaking).
    assert!(!cfg.features.canary_override);
    assert_eq!(cfg.orchestration.control_mode, "explicit");
    assert_eq!(cfg.orchestration.poll_interval, 30);
}

#[test]
fn test_canary_override_deserializes_from_yaml() {
    let cfg: Config = serde_yaml::from_str("features:\n  canary_override: true\n").unwrap();
    assert!(cfg.features.canary_override);
    // Unset → default false (the breaking default is off).
    let cfg: Config = serde_yaml::from_str("features:\n  streaming: true\n").unwrap();
    assert!(!cfg.features.canary_override);
}

/// Alert thresholds are configurable; defaults preserve the
/// legacy hardcoded AlertThresholds (100/500/500/2000) so existing
/// deployments see zero behavior change.
#[test]
fn alerts_config_defaults_match_legacy_hardcoded() {
    let cfg = Config::default();
    assert_eq!(cfg.alerts.queue_depth_warning, 100);
    assert_eq!(cfg.alerts.queue_depth_critical, 500);
    assert_eq!(cfg.alerts.p99_ms_warning, 500.0);
    assert_eq!(cfg.alerts.p99_ms_critical, 2000.0);
    // New rules ship with non-zero thresholds except the optional memory /
    // stream-latency rules, whose 0 default means "disabled".
    assert_eq!(cfg.alerts.error_ratio_warning, 0.05);
    assert_eq!(cfg.alerts.error_ratio_critical, 0.2);
    assert!(cfg.alerts.retries_per_s_warning > 0.0);
    assert!(cfg.alerts.ejections_per_s_warning > 0.0);
    assert!(cfg.alerts.stream_errors_per_s_warning > 0.0);
    assert!(cfg.alerts.warmup_failures_per_s_warning > 0.0);
    assert!(cfg.alerts.load_failures_per_s_warning > 0.0);
    assert!(cfg.alerts.respawn_failures_per_s_warning > 0.0);
    assert_eq!(cfg.alerts.worker_rss_mb_warning, 0.0);
    assert_eq!(cfg.alerts.worker_rss_mb_critical, 0.0);
    assert_eq!(cfg.alerts.ttft_p99_ms_warning, 0.0);
    assert_eq!(cfg.alerts.ttft_p99_ms_critical, 0.0);
    assert_eq!(cfg.alerts.tbt_p99_ms_warning, 0.0);
    assert_eq!(cfg.alerts.tbt_p99_ms_critical, 0.0);
}

#[test]
fn alerts_config_parses_expanded_thresholds() {
    let cfg: Config = serde_yaml::from_str(
        "alerts:\n  error_ratio_critical: 0.5\n  worker_rss_mb_warning: 2048\n  ttft_p99_ms_critical: 9000\n",
    )
    .expect("expanded alerts section must parse");
    assert_eq!(cfg.alerts.error_ratio_critical, 0.5);
    assert_eq!(cfg.alerts.worker_rss_mb_warning, 2048.0);
    assert_eq!(cfg.alerts.ttft_p99_ms_critical, 9000.0);
    // Unspecified thresholds keep their defaults.
    assert_eq!(cfg.alerts.error_ratio_warning, 0.05);
}

/// `max_request_body_bytes: 0` rejects EVERY request body (HTTP 413
/// on anything non-empty, gRPC decode-fails every message) — almost
/// certainly an operator typo. Fail fast at validation with guidance
/// instead of serving a server that refuses all inference traffic.
#[test]
fn validate_rejects_zero_max_request_body_bytes() {
    let cfg: Config = serde_yaml::from_str("server:\n  max_request_body_bytes: 0\n").unwrap();
    let err = cfg.validate().expect_err("0 must be rejected");
    assert!(
        err.to_string().contains("max_request_body_bytes"),
        "error must name the field: {err}"
    );
    // Absent (default 64 MiB) and a positive value still pass.
    Config::default().validate().expect("default validates");
    let cfg: Config = serde_yaml::from_str("server:\n  max_request_body_bytes: 1048576\n").unwrap();
    cfg.validate().expect("positive value validates");
}

#[test]
fn alerts_config_parses_partial_yaml() {
    let cfg: Config = serde_yaml::from_str("alerts:\n  queue_depth_critical: 42\n")
        .expect("alerts section must parse");
    assert_eq!(cfg.alerts.queue_depth_critical, 42);
    // Unspecified thresholds keep their defaults.
    assert_eq!(cfg.alerts.queue_depth_warning, 100);
}

/// Timeline/p99 window knobs live in the metrics section;
/// defaults preserve the legacy constants (30 points × 10 s, 1000-sample
/// p99 window, no age bound).
#[test]
fn metrics_timeline_window_knobs_default() {
    let cfg = Config::default();
    assert_eq!(cfg.metrics.timeline_max_points, 30);
    assert_eq!(cfg.metrics.timeline_sample_interval_secs, 10);
    assert_eq!(cfg.metrics.p99_window_max_samples, 1000);
    assert_eq!(cfg.metrics.p99_window_max_age_secs, 0.0);
}

#[test]
fn metrics_timeline_window_knobs_parse() {
    let cfg: Config = serde_yaml::from_str(
        "metrics:\n  timeline_max_points: 60\n  p99_window_max_age_secs: 300\n",
    )
    .expect("metrics window knobs must parse");
    assert_eq!(cfg.metrics.timeline_max_points, 60);
    assert_eq!(cfg.metrics.p99_window_max_age_secs, 300.0);
    // Unspecified knobs keep their defaults.
    assert_eq!(cfg.metrics.timeline_sample_interval_secs, 10);
    assert_eq!(cfg.metrics.p99_window_max_samples, 1000);
}

#[test]
fn features_defaults_and_removed_keys_ignored() {
    let f = FeaturesConfig::default();
    // 8 live toggles + their defaults.
    assert!(!f.timeline);
    assert!(!f.custom_metrics);
    assert!(f.alerts);
    assert!(!f.version_compare);
    assert!(f.streaming);
    assert!(f.grpc_streaming);
    assert!(f.sse);
    assert!(f.websocket_streaming);
    // The two live fields that are not part of the 8 also keep their defaults.
    assert!(f.streaming_metrics);
    assert!(!f.canary_override);

    // A server.yaml still listing the removed reserved keys must parse —
    // serde ignores unknown fields, so old configs keep working.
    let yaml = "features:\n  system_overview: true\n  benchmarks: true\n  playground: false\n";
    let cfg: Config =
        serde_yaml::from_str(yaml).expect("removed feature keys must be ignored, not error");
    assert!(cfg.features.alerts);
    assert!(cfg.features.streaming);
    assert!(!cfg.features.timeline);
}

#[test]
fn test_model_config_defaults() {
    let cfg = ModelConfig::default();
    assert_eq!(cfg.max_batch_size, 1);
    assert!(!cfg.stream);
    assert!(!cfg.continuous_batching);
    assert_eq!(cfg.max_queue_size, 1000);
}

// --- load_config ---

#[test]
fn test_load_config_valid_yaml() {
    let dir = std::env::temp_dir().join("lite-server-config-test-valid");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("server.yaml");
    fs::write(&path, "server:\n  http_port: 9090\n  host: 127.0.0.1\n").unwrap();

    let cfg = load_config(path.to_str().unwrap()).unwrap();
    assert_eq!(cfg.server.http_port, 9090);
    assert_eq!(cfg.server.host, "127.0.0.1");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_load_config_missing_file() {
    let result = load_config("/tmp/nonexistent-lite-server-config.yaml");
    assert!(result.is_err());
}

#[test]
fn test_load_config_invalid_yaml() {
    let dir = std::env::temp_dir().join("lite-server-config-test-invalid");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("bad.yaml");
    fs::write(&path, "server: [invalid").unwrap();

    let result = load_config(path.to_str().unwrap());
    assert!(result.is_err());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_load_config_partial_fields() {
    let dir = std::env::temp_dir().join("lite-server-config-test-partial");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("partial.yaml");
    fs::write(&path, "server:\n  http_port: 7777\n").unwrap();

    let cfg = load_config(path.to_str().unwrap()).unwrap();
    assert_eq!(cfg.server.http_port, 7777);
    // Other fields should be defaults
    assert_eq!(cfg.server.host, "0.0.0.0");
    assert_eq!(cfg.server.grpc_port, 8001);

    let _ = fs::remove_dir_all(&dir);
}

// --- load_model_config ---

#[test]
fn test_load_model_config_valid() {
    let dir = std::env::temp_dir().join("lite-server-model-config-valid");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("config.yaml");
    fs::write(&path, "max_batch_size: 4\nstream: true\n").unwrap();

    let cfg = load_model_config(&path).unwrap();
    assert_eq!(cfg.max_batch_size, 4);
    assert!(cfg.stream);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_load_model_config_missing_file_returns_default() {
    let path = Path::new("/tmp/nonexistent-lite-server-model-config.yaml");
    let cfg = load_model_config(path).unwrap();
    assert_eq!(cfg.max_batch_size, 1);
    assert!(!cfg.stream);
}

#[test]
fn test_load_model_config_empty_file_returns_default() {
    let dir = std::env::temp_dir().join("lite-server-model-config-empty");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("config.yaml");
    fs::write(&path, "").unwrap();

    let cfg = load_model_config(&path).unwrap();
    assert_eq!(cfg.max_batch_size, 1);

    let _ = fs::remove_dir_all(&dir);
}

// --- Serialization roundtrip ---

#[test]
fn test_orchestration_section_parses_poll_interval() {
    let yaml =
        "orchestration:\n  control_mode: auto\n  poll_interval: 10\n  load_models:\n    - m1\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.orchestration.control_mode, "auto");
    assert_eq!(cfg.orchestration.poll_interval, 10);
    assert_eq!(cfg.orchestration.load_models, vec!["m1".to_string()]);
}

#[test]
fn test_config_yaml_roundtrip() {
    let cfg = Config::default();
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: Config = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.server.http_port, cfg.server.http_port);
    assert_eq!(parsed.server.host, cfg.server.host);
    assert_eq!(parsed.grpc.enabled, cfg.grpc.enabled);
}

#[test]
fn test_grpc_http2_config_parses() {
    let yaml = "grpc:\n  http2_keepalive_interval_secs: 30\n  http2_keepalive_timeout_secs: 5\n  http2_adaptive_window: true\n  http2_max_frame_size: 1048576\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.grpc.http2_keepalive_interval_secs, Some(30));
    assert_eq!(cfg.grpc.http2_keepalive_timeout_secs, Some(5));
    assert!(cfg.grpc.http2_adaptive_window);
    assert_eq!(cfg.grpc.http2_max_frame_size, Some(1048576));
}

#[test]
fn should_default_metric_namespace_to_liteserver() {
    let cfg = MetricsConfig::default();
    assert_eq!(cfg.metric_namespace, "liteserver");
}

#[test]
fn should_parse_custom_metric_namespace() {
    let yaml = "metrics:\n  metric_namespace: vllm\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.metrics.metric_namespace, "vllm");
    assert!(cfg.metrics.enabled, "enabled keeps its default when unset");
}

/// Pre-deployment validation gaps: `config-check` and
/// `validate_server_config` run only `Config::validate`, so fields
/// checked ONLY at serve time pass the gate and fail at boot instead:
/// - metrics.metric_namespace ("9bad" fails register_gie_metrics at boot)
/// - server.trusted_proxies ("10.0.0.0/33" fails the CIDR parse when the
///   HTTP server builds its extractor)
/// - telemetry.sample_ratio outside [0,1] (handed unchecked to
///   Sampler::TraceIdRatioBased — silently never-samples)
/// - orchestration.control_mode free-form ("Auto" == "explicit" at
///   server/mod.rs:455, silently disabling the reconcile loop)
#[test]
fn should_reject_serve_time_only_invalid_configs_at_validate() {
    let bad_namespace: Config =
        serde_yaml::from_str("metrics:\n  metric_namespace: \"9bad\"\n").unwrap();
    assert!(
        bad_namespace.validate().is_err(),
        "metric_namespace '9bad' must fail config-check, not boot"
    );

    let bad_proxy: Config =
        serde_yaml::from_str("server:\n  trusted_proxies: [\"10.0.0.0/33\"]\n").unwrap();
    assert!(
        bad_proxy.validate().is_err(),
        "an unparseable trusted_proxies CIDR must fail config-check, not boot"
    );

    for bad in [
        "telemetry:\n  sample_ratio: 7\n",
        "telemetry:\n  sample_ratio: -0.5\n",
    ] {
        let bad_ratio: Config = serde_yaml::from_str(bad).unwrap();
        assert!(
            bad_ratio.validate().is_err(),
            "sample_ratio outside [0,1] must fail validation: {bad}"
        );
    }

    let bad_mode: Config =
        serde_yaml::from_str("orchestration:\n  control_mode: \"Auto\"\n").unwrap();
    assert!(
        bad_mode.validate().is_err(),
        "an unrecognized control_mode must fail validation, not silently select manual mode"
    );

    let all_mode: Config =
        serde_yaml::from_str("orchestration:\n  control_mode: \"all\"\n").unwrap();
    assert!(
        all_mode.validate().is_ok(),
        "\"all\" (load every model in the repo at boot) is a documented control_mode"
    );
}

/// `shutdown_stream_grace_ms` >= `graceful_timeout` silently breaks the
/// shutdown negotiated-close contract (server/mod.rs
/// close_streams_for_shutdown): `fire_after = window − grace − margin`
/// saturates to 0, so the wrap-up cancel fires the moment shutdown
/// starts; and when the HTTP/gRPC drain join completes the closer is
/// aborted before `fail_all_streams` runs — in-flight streams get no
/// terminal error frame and the evicted/closed metrics never record.
/// The combination must fail config-check (serve-time-only
/// invariants belong in the pre-deployment gate).
#[test]
fn should_reject_shutdown_stream_grace_exceeding_graceful_window() {
    let bad: Config = serde_yaml::from_str(
        "server:\n  graceful_timeout: 5.0\n  shutdown_stream_grace_ms: 10000\n",
    )
    .unwrap();
    assert!(
        bad.validate().is_err(),
        "shutdown_stream_grace_ms (10s) >= graceful_timeout (5s) must fail validation — \
             the negotiated close can never run inside the drain window"
    );

    let ok: Config = serde_yaml::from_str(
        "server:\n  graceful_timeout: 30.0\n  shutdown_stream_grace_ms: 2000\n",
    )
    .unwrap();
    assert!(
        ok.validate().is_ok(),
        "the default-shaped combination (2s grace inside a 30s window) must stay valid"
    );
}

#[test]
fn test_grpc_http2_config_defaults_off() {
    // Everything off by default — no keepalive, tonic-default window/frame.
    let cfg = Config::default();
    assert_eq!(cfg.grpc.http2_keepalive_interval_secs, None);
    assert_eq!(cfg.grpc.http2_keepalive_timeout_secs, None);
    assert!(!cfg.grpc.http2_adaptive_window);
    assert_eq!(cfg.grpc.http2_max_frame_size, None);
}

#[test]
fn test_grpc_admin_bind_parse_and_default() {
    // admin_bind is unset by default (single server, all 3 services).
    assert!(Config::default().grpc.admin_bind.is_none());
    let yaml = "grpc:\n  admin_bind: unix:/var/run/lite-server-admin.sock\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(
        cfg.grpc.admin_bind.as_deref(),
        Some("unix:/var/run/lite-server-admin.sock")
    );
    let yaml = "grpc:\n  admin_bind: 127.0.0.1:19090\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.grpc.admin_bind.as_deref(), Some("127.0.0.1:19090"));
}

#[test]
fn test_grpc_response_compression_config() {
    // Off by default; opt-in via grpc.response_compression.
    assert!(!Config::default().grpc.response_compression);
    let yaml = "grpc:\n  response_compression: true\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert!(cfg.grpc.response_compression);
}

#[test]
fn test_server_compression_config() {
    // Off by default; opt-in via server.compression.
    assert!(!Config::default().server.compression);
    let yaml = "server:\n  compression: true\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert!(cfg.server.compression);
}

/// `Duration::from_secs_f32` panics for finite values that overflow a
/// `std::time::Duration` (anything above `u64::MAX` seconds, e.g. 1e20).
/// These fields are converted at runtime construction and during shutdown, so
/// a huge YAML value must fail config validation instead of panicking there.
#[test]
fn should_reject_durations_that_overflow_std_duration() {
    for field in ["timeout", "graceful_timeout", "keepalive_timeout"] {
        let cfg: Config = serde_yaml::from_str(&format!("server:\n  {field}: 1e20\n")).unwrap();
        let err = cfg
            .validate()
            .expect_err(&format!("server.{field} = 1e20 must be rejected"));
        assert!(
            err.to_string().contains(field),
            "the error must name the offending field: {err}"
        );
    }

    let model = ModelConfig {
        batch_timeout: 1e20,
        ..Default::default()
    };
    let err = model
        .validate()
        .expect_err("a model duration of 1e20 must be rejected");
    assert!(err.to_string().contains("batch_timeout"), "{err}");

    // Large but representable values still pass.
    let ok: Config = serde_yaml::from_str("server:\n  timeout: 86400.0\n").unwrap();
    assert!(
        ok.validate().is_ok(),
        "a one-day timeout is representable and must stay valid"
    );
}

#[test]
fn test_request_decompression_config() {
    // Off by default; opt-in via server.request_decompression.
    assert!(!Config::default().server.request_decompression);
    let yaml = "server:\n  request_decompression: true\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert!(cfg.server.request_decompression);
}

// ===== trusted_proxies =====

#[test]
fn trusted_origins_defaults_empty_and_parses_from_yaml() {
    assert!(Config::default().server.trusted_origins.is_empty());
    let cfg: Config =
        serde_yaml::from_str("server:\n  trusted_origins: [\"https://console.example\"]\n")
            .unwrap();
    assert_eq!(cfg.server.trusted_origins, vec!["https://console.example"]);
}

#[test]
fn trusted_proxies_defaults_empty() {
    // fail-safe default: empty → client proxy headers ignored, peer used.
    assert!(Config::default().server.trusted_proxies.is_empty());
    assert!(ServerConfig::default()
        .trusted_networks()
        .unwrap()
        .is_empty());
}

#[test]
fn trusted_proxies_parses_cidr_and_bare_ip() {
    let cfg: Config =
        serde_yaml::from_str("server:\n  trusted_proxies: [\"10.0.0.0/8\", \"192.168.0.1\"]\n")
            .unwrap();
    let nets = cfg.server.trusted_networks().unwrap();
    assert_eq!(nets.len(), 2);
    use std::net::IpAddr;
    let ip = |s: &str| -> IpAddr { s.parse().unwrap() };
    assert!(nets[0].contains(&ip("10.1.2.3")));
    assert!(nets[1].contains(&ip("192.168.0.1")));
}

#[test]
fn trusted_proxies_invalid_entry_fails_fast() {
    let cfg: Config =
        serde_yaml::from_str("server:\n  trusted_proxies: [\"not-a-network\"]\n").unwrap();
    let err = cfg.server.trusted_networks().unwrap_err();
    assert!(
        err.to_string().contains("not-a-network"),
        "error must name the offending entry: {err}"
    );
}

#[test]
fn test_logging_hostname_in_log_name_from_yaml() {
    // Explicit `true` in server.yaml is honored.
    let yaml = "logging:\n  hostname_in_log_name: true\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert!(cfg.logging.hostname_in_log_name);

    // Omitting the field falls back to the serde default (false).
    let yaml = "logging:\n  level: debug\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    assert!(!cfg.logging.hostname_in_log_name);
}

#[test]
fn test_examples_logging_yaml_loads_with_hostname() {
    // The 11_logging example ships hostname_in_log_name: true; ensure it loads.
    let cfg = load_config(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../examples/11_logging/server.yaml"
    ))
    .unwrap();
    assert!(cfg.logging.hostname_in_log_name);
    assert!(cfg.logging.info_output.is_some());
}

#[test]
fn test_model_config_yaml_roundtrip() {
    let cfg = ModelConfig {
        max_batch_size: 8,
        stream: true,
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: ModelConfig = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.max_batch_size, 8);
    assert!(parsed.stream);
}

// --- apply_overrides ---

#[test]
fn test_apply_overrides_partial() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        port: Some(9090),
        host: Some("127.0.0.1".to_string()),
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);

    assert_eq!(cfg.server.http_port, 9090);
    assert_eq!(cfg.server.host, "127.0.0.1");
    // Unchanged fields keep defaults
    assert_eq!(cfg.server.grpc_port, 8001);
    assert!(cfg.grpc.enabled);
}

#[test]
fn test_apply_overrides_none_keeps_defaults() {
    let mut cfg = Config::default();
    let overrides = CliOverrides::default();
    cfg.apply_overrides(&overrides);

    assert_eq!(cfg.server.http_port, 8000);
    assert_eq!(cfg.server.host, "0.0.0.0");
    assert!(cfg.grpc.enabled);
    assert!(cfg.metrics.enabled);
    assert!(cfg.features.streaming_metrics);
}

#[test]
fn test_apply_overrides_bool_flags() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        no_grpc: true,
        no_metrics: true,
        no_streaming_metrics: true,
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);

    assert!(!cfg.grpc.enabled);
    assert!(!cfg.metrics.enabled);
    assert!(!cfg.features.streaming_metrics);
}

#[test]
fn test_apply_overrides_log_level_propagates() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        log_level: Some("debug".to_string()),
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);

    assert_eq!(cfg.logging.level, "debug");
}

#[test]
fn test_apply_overrides_shutdown_stream_grace_ms() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        shutdown_stream_grace_ms: Some(0),
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);

    assert_eq!(cfg.server.shutdown_stream_grace_ms, 0);
}

// --- Model defaults ---

#[test]
fn overridden_paths_empty_by_default() {
    assert!(CliOverrides::default().overridden_paths().is_empty());
}

#[test]
fn overridden_paths_cover_every_override_kind() {
    let overrides = CliOverrides {
        port: Some(9090),
        host: Some("127.0.0.1".to_string()),
        model_repo: Some("/repo".to_string()),
        threads: Some(4),
        timeout: Some(10.0),
        log_level: Some("debug".to_string()),
        log_format: Some("json".to_string()),
        log_info_output: Some("/tmp/i.log".to_string()),
        log_error_output: Some("/tmp/e.log".to_string()),
        log_rotation: Some("daily".to_string()),
        grpc_port: Some(9001),
        metrics_port: Some(9002),
        no_grpc: true,
        no_metrics: true,
        no_streaming_metrics: true,
        graceful_timeout: Some(5.0),
        keepalive_timeout: Some(2.0),
        shutdown_stream_grace_ms: Some(100),
        tunables: ModelTunables {
            max_queue_size: Some(500),
            request_timeout: Some(60.0),
            ..Default::default()
        },
    };
    let paths = overrides.overridden_paths();
    for expected in [
        "server.http_port",
        "server.host",
        "model_repository.path",
        "server.threads",
        "server.timeout",
        "logging.level",
        "logging.format",
        "logging.info_output",
        "logging.error_output",
        "logging.rotation",
        "server.grpc_port",
        "server.metrics_port",
        "grpc.enabled",
        "metrics.enabled",
        "features.streaming_metrics",
        "server.graceful_timeout",
        "server.keepalive_timeout",
        "server.shutdown_stream_grace_ms",
        "model_defaults.max_queue_size",
        "model_defaults.request_timeout",
    ] {
        assert!(paths.contains(expected), "missing cli path {expected}");
    }
    assert_eq!(paths.len(), 20);
}

#[test]
fn test_model_defaults_none_by_default() {
    let cfg = Config::default();
    assert!(cfg.model_defaults.max_queue_size.is_none());
    assert!(cfg.model_defaults.max_requests.is_none());
    assert!(cfg.model_defaults.request_timeout.is_none());
    assert!(cfg.model_defaults.health_check_interval.is_none());
}

#[test]
fn test_apply_overrides_model_defaults() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        tunables: ModelTunables {
            max_queue_size: Some(500),
            max_requests: Some(10000),
            request_timeout: Some(60.0),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);

    assert_eq!(cfg.model_defaults.max_queue_size, Some(500));
    assert_eq!(cfg.model_defaults.max_requests, Some(10000));
    assert_eq!(cfg.model_defaults.request_timeout, Some(60.0));
}

#[test]
fn test_apply_model_defaults_overrides_model_config() {
    let cfg = Config {
        model_defaults: ModelTunables {
            max_queue_size: Some(200),
            max_requests: Some(5000),
            request_timeout: Some(45.0),
            ..Default::default()
        },
        ..Default::default()
    };

    let mut model = ModelConfig::default();
    assert_eq!(model.max_queue_size, 1000); // default
    assert_eq!(model.max_requests, 0); // default
    assert_eq!(model.request_timeout, 0.0); // default

    cfg.apply_model_defaults(&mut model);
    assert_eq!(model.max_queue_size, 200);
    assert_eq!(model.max_requests, 5000);
    assert_eq!(model.request_timeout, 45.0);
}

#[test]
fn test_apply_model_defaults_none_keeps_model_config() {
    let cfg = Config::default(); // all model_defaults are None

    let mut model = ModelConfig {
        max_queue_size: 500,
        max_requests: 100,
        request_timeout: 10.0,
        ..Default::default()
    };

    cfg.apply_model_defaults(&mut model);
    assert_eq!(model.max_queue_size, 500); // unchanged
    assert_eq!(model.max_requests, 100); // unchanged
    assert_eq!(model.request_timeout, 10.0); // unchanged
}

#[test]
fn test_model_defaults_yaml_roundtrip() {
    let cfg = Config {
        model_defaults: ModelTunables {
            max_queue_size: Some(300),
            max_requests: Some(8000),
            request_timeout: Some(120.0),
            ..Default::default()
        },
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: Config = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.model_defaults.max_queue_size, Some(300));
    assert_eq!(parsed.model_defaults.max_requests, Some(8000));
    assert_eq!(parsed.model_defaults.request_timeout, Some(120.0));
}

// --- ServerTunables (tunables: section) ---

#[test]
fn test_server_tunables_defaults_match_former_hardcoded_values() {
    let t = ServerTunables::default();
    assert_eq!(t.reconcile_coalesce_secs, 2.0);
    assert_eq!(t.hot_reload_cooldown_secs, 3.0);
    assert_eq!(t.watcher_debounce_secs, 2.5);
    assert_eq!(t.file_changed_timeout_secs, 60.0);
    assert_eq!(t.worker_stderr_tail_bytes, 64 * 1024);
    assert_eq!(t.worker_stderr_drain_secs, 5.0);
    assert_eq!(t.unpack_timeout_secs, 120.0);
}
