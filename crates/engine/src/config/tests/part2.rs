use super::super::*;
use std::fs;
use std::path::{Path, PathBuf};

/// Unique temp directory removed on drop (including on panic).
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "lite-server-cfg-{tag}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Restores the previous value of a process-global env var on drop, so a
/// panicking assertion cannot leak state into parallel tests. Pair with
/// `#[serial_test::serial(policy_env)]`.
struct EnvVarGuard {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var_os(key);
        std::env::set_var(key, value);
        Self { key, previous }
    }

    fn unset(key: &'static str) -> Self {
        let previous = std::env::var_os(key);
        std::env::remove_var(key);
        Self { key, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match self.previous.take() {
            Some(value) => std::env::set_var(self.key, value),
            None => std::env::remove_var(self.key),
        }
    }
}

#[test]
fn test_server_tunables_yaml_roundtrip() {
    let yaml = "tunables:\n  reconcile_coalesce_secs: 1.5\n  unpack_timeout_secs: 60.0\n";
    let parsed: Config = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(parsed.tunables.reconcile_coalesce_secs, 1.5);
    assert_eq!(parsed.tunables.unpack_timeout_secs, 60.0);
    // Unset fields fall back to the former hardcoded values.
    assert_eq!(parsed.tunables.hot_reload_cooldown_secs, 3.0);
    assert_eq!(parsed.tunables.watcher_debounce_secs, 2.5);
}

// --- health_check_interval ---

#[test]
fn test_health_check_interval_default() {
    let cfg = ModelConfig::default();
    assert_eq!(cfg.health_check_interval, 15.0);
}

#[test]
fn test_health_check_interval_zero_disables() {
    let cfg = ModelConfig {
        health_check_interval: 0.0,
        ..Default::default()
    };
    assert_eq!(cfg.health_check_interval, 0.0);
}

#[test]
fn test_apply_overrides_health_check_interval() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        tunables: ModelTunables {
            health_check_interval: Some(30.0),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);
    assert_eq!(cfg.model_defaults.health_check_interval, Some(30.0));
}

#[test]
fn test_model_tunables_merge_from_cli_wins() {
    let mut yaml_defaults = ModelTunables {
        max_queue_size: Some(100),
        request_timeout: Some(30.0),
        ..Default::default()
    };
    let cli = ModelTunables {
        max_queue_size: Some(500),
        ..Default::default()
    };
    yaml_defaults.merge_from(&cli);
    assert_eq!(yaml_defaults.max_queue_size, Some(500), "CLI field wins");
    assert_eq!(
        yaml_defaults.request_timeout,
        Some(30.0),
        "unset CLI field preserves YAML value"
    );
}

#[test]
fn test_apply_overrides_merges_into_existing_model_defaults() {
    // config.yaml model_defaults + CLI flags: CLI wins per-field, other
    // YAML defaults survive.
    let mut cfg = Config {
        model_defaults: ModelTunables {
            max_queue_size: Some(100),
            max_retries: Some(5),
            ..Default::default()
        },
        ..Default::default()
    };
    let overrides = CliOverrides {
        tunables: ModelTunables {
            max_queue_size: Some(500),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);
    assert_eq!(cfg.model_defaults.max_queue_size, Some(500));
    assert_eq!(cfg.model_defaults.max_retries, Some(5));
}

#[test]
fn test_apply_model_defaults_health_check_interval() {
    let cfg = Config {
        model_defaults: ModelTunables {
            health_check_interval: Some(10.0),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut model = ModelConfig::default();
    assert_eq!(model.health_check_interval, 15.0); // default
    cfg.apply_model_defaults(&mut model);
    assert_eq!(model.health_check_interval, 10.0);
}

#[test]
fn test_health_check_interval_yaml_roundtrip() {
    let cfg = ModelConfig {
        health_check_interval: 20.0,
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: ModelConfig = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.health_check_interval, 20.0);
}

// --- health_check_kill_threshold ---

#[test]
fn test_health_check_kill_threshold_default() {
    let cfg = ModelConfig::default();
    assert_eq!(
        cfg.health_check_kill_threshold, 0,
        "kill should be disabled by default"
    );
}

#[test]
fn test_health_check_kill_threshold_yaml_roundtrip() {
    let yaml = "health_check_kill_threshold: 5\n";
    let cfg: ModelConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.health_check_kill_threshold, 5);
}

#[test]
fn test_apply_model_defaults_health_check_kill_threshold() {
    let cfg = Config {
        model_defaults: ModelTunables {
            health_check_kill_threshold: Some(4),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut model = ModelConfig::default();
    cfg.apply_model_defaults(&mut model);
    assert_eq!(model.health_check_kill_threshold, 4);
}

// --- respawn_max_retries ---

#[test]
fn test_respawn_max_retries_default() {
    assert_eq!(
        ModelConfig::default().respawn_max_retries,
        2,
        "a failed replacement start is retried twice by default"
    );
}

#[test]
fn test_respawn_max_retries_yaml_roundtrip() {
    let cfg: ModelConfig = serde_yaml::from_str("respawn_max_retries: 0\n").unwrap();
    assert_eq!(cfg.respawn_max_retries, 0, "0 disables respawn retries");
    let cfg: ModelConfig = serde_yaml::from_str("respawn_max_retries: 5\n").unwrap();
    assert_eq!(cfg.respawn_max_retries, 5);
}

#[test]
fn test_apply_model_defaults_respawn_max_retries() {
    let cfg = Config {
        model_defaults: ModelTunables {
            respawn_max_retries: Some(5),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut model = ModelConfig::default();
    cfg.apply_model_defaults(&mut model);
    assert_eq!(model.respawn_max_retries, 5);
}

// --- per-model policies ---

// ===== CorsPolicy extended fields + server.cors =====

#[test]
fn cors_policy_defaults_credentials_off_max_age_7200() {
    let p = CorsPolicy::default();
    assert!(!p.allow_credentials);
    assert_eq!(p.max_age_secs, 7200);
    assert!(p.expose_headers.is_empty());
}

#[test]
fn server_cors_defaults_none() {
    assert!(Config::default().server.cors.is_none());
}

#[test]
fn server_cors_parses_from_yaml() {
    let yaml = "server:\n  cors:\n    allow_origins: [\"https://app.example.com\"]\n    allow_methods: [\"GET\", \"POST\"]\n    allow_headers: [\"content-type\"]\n    expose_headers: [\"x-request-id\"]\n    allow_credentials: true\n    max_age_secs: 3600\n";
    let cfg: Config = serde_yaml::from_str(yaml).unwrap();
    let cors = cfg.server.cors.expect("server.cors parsed");
    assert_eq!(cors.allow_origins, vec!["https://app.example.com"]);
    assert_eq!(cors.allow_methods, vec!["GET", "POST"]);
    assert_eq!(cors.expose_headers, vec!["x-request-id"]);
    assert!(cors.allow_credentials);
    assert_eq!(cors.max_age_secs, 3600);
}

#[test]
fn test_policies_default_empty() {
    let cfg = ModelConfig::default();
    assert!(cfg.policies.is_empty());
}

#[test]
fn test_policies_yaml_roundtrip() {
    let yaml = r#"
name: m
policies:
  rate_limit: { requests_per_minute: 100, key: ip, burst: 20 }
  cors:
    allow_origins: ["https://app.example"]
    allow_methods: ["POST"]
    allow_headers: ["content-type"]
  auth: { header: "Authorization", keys: ["sk-a", "sk-b"] }
  request_log: {}
"#;
    let cfg: ModelConfig = serde_yaml::from_str(yaml).unwrap();
    assert!(!cfg.policies.is_empty());
    let rl = cfg.policies.rate_limit.unwrap();
    assert_eq!(rl.requests_per_minute, 100.0);
    assert_eq!(rl.key, "ip");
    assert_eq!(rl.burst, Some(20.0));
    let cors = cfg.policies.cors.unwrap();
    assert_eq!(cors.allow_origins, vec!["https://app.example"]);
    let auth = cfg.policies.auth.unwrap();
    assert_eq!(auth.header, "Authorization");
    assert_eq!(auth.keys, vec!["sk-a", "sk-b"]);
    assert!(cfg.policies.request_log.is_some());
}

#[test]
fn test_auth_policy_defaults() {
    let yaml = "policies:\n  auth: {}\n";
    let cfg: ModelConfig = serde_yaml::from_str(yaml).unwrap();
    let auth = cfg.policies.auth.unwrap();
    assert_eq!(auth.header, "X-API-Key");
    assert!(
        auth.keys.is_empty(),
        "empty keys = any non-empty value passes"
    );
}

#[test]
#[serial_test::serial(policy_env)]
fn test_auth_keys_env_expansion() {
    let _env = EnvVarGuard::set("LITE_TEST_POLICY_KEY", "sk-from-env");
    let dir = TempDir::new("policy-env");
    let path = dir.path().join("config.yaml");
    std::fs::write(
        &path,
        "policies:\n  auth:\n    keys: [\"${LITE_TEST_POLICY_KEY}\", \"sk-static\"]\n",
    )
    .unwrap();
    let cfg = load_model_config(&path).unwrap();
    let auth = cfg.policies.auth.unwrap();
    assert_eq!(auth.keys, vec!["sk-from-env", "sk-static"]);
}

#[test]
#[serial_test::serial(policy_env)]
fn test_auth_keys_env_expansion_fail_closed() {
    let _env = EnvVarGuard::unset("LITE_TEST_POLICY_MISSING");
    let dir = TempDir::new("policy-env-fail");
    let path = dir.path().join("config.yaml");
    std::fs::write(
        &path,
        "policies:\n  auth:\n    keys: [\"${LITE_TEST_POLICY_MISSING}\"]\n",
    )
    .unwrap();
    let err = load_model_config(&path).unwrap_err();
    assert!(
        err.to_string().contains("LITE_TEST_POLICY_MISSING"),
        "error must name the missing variable: {err}"
    );
}

/// `metrics.host` selects the dedicated metrics listener's bind address;
/// unset it follows the HTTP TCP host (the historical behaviour, kept so
/// existing remote-scraping deployments do not break). The listener has no
/// authentication, which is why the knob exists and why `server/mod.rs`
/// warns when the resolved address is remotely reachable.
#[test]
fn test_metrics_bind_host_follows_metrics_host_then_the_http_host() {
    let default_cfg = Config::default();
    assert_eq!(
        default_cfg.metrics.host, None,
        "precondition: unset by default, so the bind follows server.host"
    );
    assert_eq!(
        default_cfg.metrics_bind_host("0.0.0.0"),
        "0.0.0.0",
        "unset must fall back to the HTTP TCP host"
    );

    let mut cfg = Config::default();
    cfg.metrics.host = Some("127.0.0.1".to_string());
    assert_eq!(
        cfg.metrics_bind_host("0.0.0.0"),
        "127.0.0.1",
        "an explicit metrics.host must win over the HTTP host"
    );
}

/// A mis-spelled field under `policies.auth` must fail the parse, not
/// silently reduce the gate to "any non-empty value passes".
///
/// `AuthPolicy.keys` carries `#[serde(default)]`, and an empty `keys` list
/// means "accept any non-empty value" (`http/handlers/mod.rs::enforce_auth`,
/// the retired Python `RequireApiKey` semantics). Without
/// `deny_unknown_fields` serde drops the unknown field silently, so
/// writing `key: ["sk-prod"]` instead of `keys: [...]` leaves the model
/// serving with its declared API-key allowlist replaced by an open gate —
/// and nothing anywhere reports a problem.
#[test]
fn test_misspelled_auth_field_fails_the_load() {
    let dir = TempDir::new("policy-typo");
    let path = dir.path().join("config.yaml");
    // `key` (singular) instead of `keys`.
    std::fs::write(&path, "policies:\n  auth:\n    key: [\"sk-prod\"]\n").unwrap();

    let outcome = load_model_config(&path);
    match outcome {
        Ok(cfg) => panic!(
            "a mis-spelled `key` must fail the load rather than silently emptying `keys`, \
                 which makes the API-key gate accept any caller: got {:?}",
            cfg.policies.auth.map(|a| a.keys)
        ),
        Err(e) => {
            let msg = e.to_string();
            assert!(
                msg.contains("key") || msg.contains("unknown field"),
                "the error must name the unrecognized field: {msg}"
            );
        }
    }
}

/// `expand_policy_env_vars` documents the invariant "Fail-closed: an unset
/// variable is a load error, never an empty key." Only the UNSET case is
/// handled — and only that case has a test.
///
/// `std::env::var` returns `Ok("")` for a variable that is set but empty, so
/// `keys: ["${VAR}"]` with `VAR=""` expands to `[""]`, the load SUCCEEDS, and
/// the model then rejects every request with "invalid API key"
/// (`http/handlers/mod.rs:456` compares against the key list) with no
/// configuration error anywhere to explain it. Empty env values are the
/// norm in container/CI deployments (`docker run -e API_KEY`,
/// `export API_KEY=`, an unpopulated secret mount).
///
/// The server-level secret resolution gets this right — `resolve_secret`
/// (`access_control.rs:239`) explicitly rejects `Ok(v) if v.is_empty()` —
/// so this is a gap in the per-model path, not a deliberate policy.
#[test]
#[serial_test::serial(policy_env)]
fn test_auth_keys_env_expansion_rejects_a_set_but_empty_variable() {
    const VAR: &str = "LITE_TEST_POLICY_EMPTY";
    let _env = EnvVarGuard::set(VAR, "");
    let dir = TempDir::new("policy-env-empty");
    let path = dir.path().join("config.yaml");
    std::fs::write(
        &path,
        format!("policies:\n  auth:\n    keys: [\"${{{VAR}}}\"]\n"),
    )
    .unwrap();

    let outcome = load_model_config(&path);

    match outcome {
        Ok(cfg) => panic!(
            "a set-but-empty ${{{VAR}}} must fail the load rather than silently become an \
                 empty API key (which 401s every request with no config error to explain it): \
                 got keys={:?}",
            cfg.policies.auth.map(|a| a.keys)
        ),
        Err(e) => assert!(
            e.to_string().contains(VAR),
            "the error must name the variable: {e}"
        ),
    }
}

// --- Unix socket path detection ---

#[test]
fn test_unix_socket_path_detects_unix_prefix() {
    assert_eq!(
        unix_socket_path("unix:/tmp/lite-server.sock"),
        Some("/tmp/lite-server.sock")
    );
    assert_eq!(
        unix_socket_path("unix:./lite-server.sock"),
        Some("./lite-server.sock")
    );
}

#[test]
fn test_unix_socket_path_returns_none_for_tcp_host() {
    assert_eq!(unix_socket_path("0.0.0.0"), None);
    assert_eq!(unix_socket_path("127.0.0.1"), None);
    assert_eq!(unix_socket_path("[::1]"), None);
}

// --- Config YAML with new fields ---

#[test]
fn test_load_config_with_unix_host_and_timeouts() {
    let dir = TempDir::new("unix-host");
    let path = dir.path().join("server.yaml");
    fs::write(
            &path,
            "server:\n  host: unix:/tmp/test.sock\n  graceful_timeout: 60.0\n  keepalive_timeout: 10.0\n",
        )
        .unwrap();

    let cfg = load_config(path.to_str().unwrap()).unwrap();
    assert_eq!(cfg.server.host, "unix:/tmp/test.sock");
    assert_eq!(cfg.server.graceful_timeout, 60.0);
    assert_eq!(cfg.server.keepalive_timeout, 10.0);
}

// --- CLI overrides for new fields ---

#[test]
fn test_apply_overrides_graceful_timeout() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        graceful_timeout: Some(60.0),
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);
    assert_eq!(cfg.server.graceful_timeout, 60.0);
}

#[test]
fn test_apply_overrides_keepalive_timeout() {
    let mut cfg = Config::default();
    let overrides = CliOverrides {
        keepalive_timeout: Some(0.0),
        ..Default::default()
    };
    cfg.apply_overrides(&overrides);
    assert_eq!(cfg.server.keepalive_timeout, 0.0);
}

#[test]
fn test_new_fields_yaml_roundtrip() {
    let cfg = Config {
        server: ServerConfig {
            host: "unix:/tmp/test.sock".to_string(),
            graceful_timeout: 60.0,
            keepalive_timeout: 10.0,
            ..Default::default()
        },
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: Config = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.server.host, "unix:/tmp/test.sock");
    assert_eq!(parsed.server.graceful_timeout, 60.0);
    assert_eq!(parsed.server.keepalive_timeout, 10.0);
}

// --- max_requests_jitter ---

#[test]
fn test_max_requests_jitter_default() {
    let cfg = ModelConfig::default();
    assert_eq!(cfg.max_requests_jitter, 0);
}

#[test]
fn test_max_requests_jitter_yaml_roundtrip() {
    let cfg = ModelConfig {
        max_requests: 100,
        max_requests_jitter: 10,
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: ModelConfig = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.max_requests, 100);
    assert_eq!(parsed.max_requests_jitter, 10);
}

// --- recycle_max_percent ---

#[test]
fn test_recycle_max_percent_default() {
    let cfg = ModelConfig::default();
    assert_eq!(cfg.recycle_max_percent, 10);
}

#[test]
fn test_recycle_max_percent_yaml_roundtrip() {
    let cfg = ModelConfig {
        recycle_max_percent: 25,
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: ModelConfig = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.recycle_max_percent, 25);
}

#[test]
fn test_recycle_max_percent_model_defaults_override() {
    let mut model = ModelConfig::default();
    let tunables = ModelTunables {
        recycle_max_percent: Some(30),
        ..Default::default()
    };
    tunables.apply_to(&mut model);
    assert_eq!(model.recycle_max_percent, 30);
}

// --- count_streams_toward_max_requests / recycle_stream_drain_timeout_secs ---

#[test]
fn should_default_to_counting_streams_and_a_60s_stream_drain() {
    let cfg = ModelConfig::default();
    assert!(cfg.count_streams_toward_max_requests);
    assert_eq!(cfg.recycle_stream_drain_timeout_secs, 60.0);
}

#[test]
fn should_parse_stream_budget_fields_from_yaml() {
    let parsed: ModelConfig = serde_yaml::from_str(
        "count_streams_toward_max_requests: false\nrecycle_stream_drain_timeout_secs: 5.5\n",
    )
    .unwrap();
    assert!(!parsed.count_streams_toward_max_requests);
    assert_eq!(parsed.recycle_stream_drain_timeout_secs, 5.5);
}

#[test]
fn should_apply_stream_budget_tunables_as_model_defaults() {
    let mut model = ModelConfig::default();
    let tunables = ModelTunables {
        count_streams_toward_max_requests: Some(false),
        recycle_stream_drain_timeout_secs: Some(12.0),
        ..Default::default()
    };
    tunables.apply_to(&mut model);
    assert!(!model.count_streams_toward_max_requests);
    assert_eq!(model.recycle_stream_drain_timeout_secs, 12.0);
}

#[test]
fn should_reject_negative_stream_drain_timeout() {
    let cfg = ModelConfig {
        recycle_stream_drain_timeout_secs: -1.0,
        ..Default::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn test_recycle_max_percent_validate_range() {
    let validate = |recycle_max_percent| {
        ModelConfig {
            recycle_max_percent,
            ..Default::default()
        }
        .validate()
    };
    assert!(
        validate(0).is_err(),
        "0% would silently floor to one concurrent recycle via .max(1)"
    );
    assert!(
        validate(101).is_err(),
        ">100% re-enables the all-workers-recycling herd"
    );
    assert!(validate(1).is_ok());
    assert!(validate(100).is_ok());
}

// --- Worker Hooks ---

#[test]
fn test_worker_hooks_default_empty() {
    let cfg = ModelConfig::default();
    assert!(cfg.hooks.on_ready.is_none());
    assert!(cfg.hooks.on_exit.is_none());
    assert!(cfg.hooks.on_error.is_none());
}

#[test]
fn test_worker_hooks_yaml_roundtrip() {
    let cfg = ModelConfig {
        hooks: WorkerHooksConfig {
            on_ready: Some("echo ready".to_string()),
            on_exit: Some("echo exit".to_string()),
            on_error: Some("echo error".to_string()),
            on_ready_http: Some(HttpHookConfig {
                url: "http://localhost/ready".to_string(),
                method: "POST".to_string(),
                body_template: Some(r#"{"model":"$MODEL"}"#.to_string()),
            }),
            on_exit_http: None,
            on_error_http: None,
            ..Default::default()
        },
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: ModelConfig = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.hooks.on_ready, Some("echo ready".to_string()));
    assert_eq!(parsed.hooks.on_exit, Some("echo exit".to_string()));
    assert!(parsed.hooks.on_ready_http.is_some());
    assert_eq!(parsed.hooks.on_ready_http.as_ref().unwrap().method, "POST");
}

#[test]
fn test_http_hook_config_default_method() {
    // When method is not specified, should default to POST
    let yaml = r#"url: "http://localhost/hook""#;
    let parsed: HttpHookConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(parsed.method, "POST");
}

// --- rate_limit config (#7) ---

#[test]
fn test_rate_limit_config_defaults() {
    let cfg = Config::default();
    assert_eq!(cfg.rate_limit.max_buckets, 65_536);
}

#[test]
fn test_rate_limit_config_yaml_roundtrip() {
    let cfg = Config {
        rate_limit: RateLimitConfig { max_buckets: 4096 },
        ..Default::default()
    };
    let yaml = serde_yaml::to_string(&cfg).unwrap();
    let parsed: Config = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.rate_limit.max_buckets, 4096);
}

#[test]
fn test_negative_float_tunable_is_rejected_at_config_boundary() {
    // A negative or non-finite float tunable must be rejected at the
    // config boundary (load_config / apply_overrides / load_model) so it
    // never reaches Duration::from_secs_f* and panics the server.
    //
    // serde accepts the value unchanged (ModelConfig is #[serde(default)]),
    // so without validation a YAML typo or `--health-check-interval -1`
    // would crash at model load.
    let cfg: ModelConfig = serde_yaml::from_str("health_check_interval: -1.0\n").expect("parses");
    let err = cfg.validate().unwrap_err();
    assert!(
        err.to_string().contains("health_check_interval"),
        "validation should name the offending field; got: {err}"
    );

    // Non-finite values are rejected too (NaN/Inf also panic Duration):
    let cfg = ModelConfig {
        request_timeout: f32::NAN,
        ..Default::default()
    };
    assert!(cfg.validate().is_err());

    // Regression: hook_http_timeout is NOT validated — negative/NaN
    // values panic at Duration::from_secs_f32 in worker/mod.rs when an
    // HTTP lifecycle hook fires. All 8 other duration fields are checked.
    let cfg: ModelConfig =
        serde_yaml::from_str("hooks:\n  hook_http_timeout: -1.0\n").expect("parses");
    let err = cfg.validate().unwrap_err();
    assert!(
        err.to_string().contains("hook_http_timeout"),
        "B1: hook_http_timeout must be validated; got: {err}"
    );

    // Valid defaults pass:
    assert!(ModelConfig::default().validate().is_ok());

    // Server-level + tunables fields are validated on Config too:
    let mut cfg = Config::default();
    cfg.server.timeout = -1.0;
    assert!(cfg.validate().is_err());
    cfg.server.timeout = 30.0;
    cfg.tunables.watcher_debounce_secs = f32::INFINITY;
    assert!(cfg.validate().is_err());
    assert!(Config::default().validate().is_ok());
}

#[test]
fn decoupled_idle_timeout_secs_is_validated_before_duration_conversion() {
    // `server.decoupled_idle_timeout_secs` reaches `Duration::from_secs_f32`
    // in the gRPC startup path; an infinite/negative value panics there. It
    // must be rejected at the config boundary like every other duration.
    let mut cfg = Config::default();
    cfg.server.decoupled_idle_timeout_secs = f32::INFINITY;
    let err = cfg.validate().unwrap_err().to_string();
    assert!(
        err.contains("decoupled_idle_timeout_secs"),
        "validation should name the offending field; got: {err}"
    );

    cfg.server.decoupled_idle_timeout_secs = -1.0;
    assert!(cfg.validate().is_err());

    // 0 means "disabled" and stays valid.
    cfg.server.decoupled_idle_timeout_secs = 0.0;
    assert!(cfg.validate().is_ok());
    assert!(Config::default().validate().is_ok());
}

#[test]
fn model_config_rejects_devices_zero_to_avoid_spawn_loop_panic() {
    // `devices: 0` passes ModelConfig::validate() today,
    // but worker/lifecycle.rs:247 computes `worker_id % devices` inside the
    // spawn loop. With devices=0 the loop runs worker_id=0 and
    // executes `0 % 0` → divide-by-zero panic. validate() is the gate that
    // load_model (lifecycle.rs:135) already calls, so rejecting devices<1
    // there closes every load path (YAML / CLI defaults / Admin API / ensemble).
    let cfg: ModelConfig = serde_yaml::from_str("devices: 0\n").expect("parses");
    assert!(
            cfg.validate().is_err(),
            "devices:0 must be rejected at validation — else load_model panics on `worker_id % devices`"
        );
    // Sanity: a positive devices value stays valid.
    let cfg_ok: ModelConfig = serde_yaml::from_str("devices: 1\n").expect("parses");
    assert!(cfg_ok.validate().is_ok());
}

// ===== Device placement: resolve_device_plan =====

fn plan(yaml: &str) -> Vec<usize> {
    let cfg: ModelConfig = serde_yaml::from_str(yaml).expect("parses");
    cfg.resolve_device_plan().expect("valid plan")
}

fn plan_err(yaml: &str) -> String {
    let cfg: ModelConfig = serde_yaml::from_str(yaml).expect("parses");
    cfg.resolve_device_plan().unwrap_err().to_string()
}

#[test]
fn device_plan_legacy_forms_match_modulo_round_robin() {
    // Backward-compat acceptance criterion: integer N expands exactly as
    // the legacy `worker_id % devices` round-robin did.
    assert_eq!(plan("devices: 1\n"), vec![0]);
    assert_eq!(plan("devices: 3\n"), vec![0, 1, 2]);
    assert_eq!(
        plan("devices: 4\nworkers_per_device: 2\n"),
        vec![0, 1, 2, 3, 0, 1, 2, 3]
    );
    // None / "auto" resolve to a single device 0.
    assert_eq!(plan(""), vec![0]);
    assert_eq!(plan("devices: auto\n"), vec![0]);
    assert_eq!(
        plan("devices: \"auto\"\nworkers_per_device: 2\n"),
        vec![0, 0]
    );
}

#[test]
fn device_plan_list_form_round_robins_listed_devices() {
    assert_eq!(plan("devices: [1, 3]\n"), vec![1, 3]);
    assert_eq!(
        plan("devices: [1, 3]\nworkers_per_device: 2\n"),
        vec![1, 3, 1, 3]
    );
    // Written order is the round-robin order (not sorted).
    assert_eq!(plan("devices: [3, 1]\n"), vec![3, 1]);
}

#[test]
fn device_plan_map_form_groups_workers_per_device_index() {
    // Map keys are device indices (quoted strings), values are explicit
    // per-device worker counts; expansion groups by ascending index.
    assert_eq!(plan("devices: { \"1\": 2, \"3\": 1 }\n"), vec![1, 1, 3]);
    // Ascending-device expansion holds regardless of YAML key order.
    assert_eq!(plan("devices: { \"3\": 1, \"1\": 2 }\n"), vec![1, 1, 3]);
}

#[test]
fn device_plan_continuous_batching_gets_one_worker_per_unique_device() {
    assert_eq!(
        plan("continuous_batching: true\ndevices: 4\nworkers_per_device: 2\n"),
        vec![0, 1, 2, 3]
    );
    assert_eq!(
        plan("continuous_batching: true\ndevices: [1, 3]\nworkers_per_device: 2\n"),
        vec![1, 3]
    );
    assert_eq!(
        plan("continuous_batching: true\ndevices: { \"1\": 2, \"3\": 1 }\n"),
        vec![1, 3]
    );
}

#[test]
fn device_plan_rejects_invalid_values() {
    assert!(plan_err("devices: 0\n").contains("positive integer"));
    assert!(plan_err("devices: -1\n").contains("positive integer"));
    assert!(plan_err("devices: 1.5\n").contains("positive integer"));
    assert!(plan_err("devices: []\n").contains("empty"));
    assert!(plan_err("devices: {}\n").contains("empty"));
    assert!(plan_err("devices: [1, \"x\"]\n").contains("device index"));
    assert!(plan_err("devices: [1, 1]\n").contains("duplicate"));
    assert!(plan_err("devices: { \"x\": 1 }\n").contains("device index"));
    assert!(plan_err("devices: { \"1\": 0 }\n").contains("positive integer"));
    // Non-"auto" strings were silently treated as 1 device; now rejected.
    assert!(plan_err("devices: \"gpu\"\n").contains("auto"));
    assert!(plan_err("devices: true\n").contains("unsupported"));
}

#[test]
fn device_plan_rejects_map_form_with_workers_per_device() {
    let err = plan_err("devices: { \"1\": 2 }\nworkers_per_device: 2\n");
    assert!(err.contains("workers_per_device"), "unexpected: {err}");
}

#[test]
fn device_plan_rejects_empty_plan_from_zero_workers_per_device() {
    // devices * workers_per_device = N * 0 = 0 workers would load a Ready
    // version with no routing target (traffic blackhole).
    assert!(plan_err("devices: 1\nworkers_per_device: 0\n").contains("workers_per_device"));
}

#[test]
fn validate_rejects_invalid_device_forms() {
    // validate() is the gate every load path calls; it must surface the
    // same errors as resolve_device_plan.
    for bad in [
        "devices: 0\n",
        "devices: []\n",
        "devices: {}\n",
        "devices: [1, 1]\n",
        "devices: { \"1\": 2 }\nworkers_per_device: 2\n",
        "devices: \"gpu\"\n",
    ] {
        let cfg: ModelConfig = serde_yaml::from_str(bad).expect("parses");
        assert!(cfg.validate().is_err(), "must reject: {bad}");
    }
    for good in [
        "devices: [1, 3]\nworkers_per_device: 2\n",
        "devices: { \"1\": 2, \"3\": 1 }\n",
    ] {
        let cfg: ModelConfig = serde_yaml::from_str(good).expect("parses");
        assert!(cfg.validate().is_ok(), "must accept: {good}");
    }
}

// ===== TLS/mTLS config validation =====

fn tls_err(cfg: &Config) -> String {
    cfg.validate().unwrap_err().to_string()
}

#[test]
fn tls_disabled_by_default_is_valid() {
    assert!(Config::default().validate().is_ok());
    assert!(ServerConfig::default().tls_settings().is_none());
    assert!(GrpcConfig::default().tls_settings().is_none());
}

#[test]
fn tls_cert_without_key_is_error_http_and_grpc() {
    let mut cfg = Config::default();
    cfg.server.tls_cert_path = Some("/c.pem".into());
    assert!(tls_err(&cfg).contains("server.tls_cert_path"));

    let mut cfg = Config::default();
    cfg.grpc.tls_cert_path = Some("/c.pem".into());
    assert!(tls_err(&cfg).contains("grpc.tls_cert_path"));
}

#[test]
fn tls_key_without_cert_is_error_http_and_grpc() {
    let mut cfg = Config::default();
    cfg.server.tls_key_path = Some("/k.pem".into());
    assert!(tls_err(&cfg).contains("server.tls_key_path"));

    let mut cfg = Config::default();
    cfg.grpc.tls_key_path = Some("/k.pem".into());
    assert!(tls_err(&cfg).contains("grpc.tls_key_path"));
}

#[test]
fn mtls_ca_alone_is_error_http_and_grpc() {
    // A lone mtls_ca_path must fail: mTLS without cert/key is meaningless.
    let mut cfg = Config::default();
    cfg.server.mtls_ca_path = Some("/ca.pem".into());
    assert!(tls_err(&cfg).contains("server.mtls_ca_path"));

    let mut cfg = Config::default();
    cfg.grpc.mtls_ca_path = Some("/ca.pem".into());
    assert!(tls_err(&cfg).contains("grpc.mtls_ca_path"));
}

#[test]
fn tls_and_uds_are_mutually_exclusive() {
    // HTTP: a UDS server.host combined with TLS must fail.
    let mut cfg = Config::default();
    cfg.server.host = "unix:/tmp/x.sock".into();
    cfg.server.tls_cert_path = Some("/c.pem".into());
    cfg.server.tls_key_path = Some("/k.pem".into());
    assert!(tls_err(&cfg).contains("UDS"));

    // gRPC: an explicit `grpc.host: unix:` plus mtls_ca must fail.
    let mut cfg = Config::default();
    cfg.grpc.host = Some("unix:/tmp/g.sock".into());
    cfg.grpc.tls_cert_path = Some("/c.pem".into());
    cfg.grpc.tls_key_path = Some("/k.pem".into());
    cfg.grpc.mtls_ca_path = Some("/ca.pem".into());
    assert!(tls_err(&cfg).contains("UDS"));

    // With a UDS server.host, gRPC falls back to TCP 127.0.0.1, so gRPC
    // TLS is legal.
    let mut cfg = Config::default();
    cfg.server.host = "unix:/tmp/x.sock".into();
    cfg.grpc.tls_cert_path = Some("/c.pem".into());
    cfg.grpc.tls_key_path = Some("/k.pem".into());
    assert!(cfg.validate().is_ok(), "gRPC on TCP fallback may use TLS");
}

#[test]
fn tls_min_version_must_be_12_or_13() {
    for bad in ["1.1", "1.0", "tls13", "v1.3"] {
        let mut cfg = Config::default();
        cfg.server.tls_min_version = Some(bad.into());
        assert!(tls_err(&cfg).contains("tls_min_version"), "{bad}");

        let mut cfg = Config::default();
        cfg.grpc.tls_min_version = Some(bad.into());
        assert!(tls_err(&cfg).contains("tls_min_version"), "{bad}");
    }
    for ok in ["1.2", "1.3"] {
        let mut cfg = Config::default();
        cfg.server.tls_cert_path = Some("/c.pem".into());
        cfg.server.tls_key_path = Some("/k.pem".into());
        cfg.server.tls_min_version = Some(ok.into());
        assert!(cfg.validate().is_ok(), "{ok}");
    }
}

#[test]
fn tls_settings_resolve_defaults_and_fields() {
    let cfg = ServerConfig {
        tls_cert_path: Some("/c.pem".into()),
        tls_key_path: Some("/k.pem".into()),
        mtls_ca_path: Some("/ca.pem".into()),
        ..Default::default()
    };
    let s = cfg.tls_settings().expect("cert+key set");
    assert_eq!(s.cert_path, "/c.pem");
    assert_eq!(s.key_path, "/k.pem");
    assert_eq!(s.mtls_ca_path.as_deref(), Some("/ca.pem"));
    assert_eq!(s.min_version, "1.2", "default min version");
}

#[test]
fn unknown_config_key_warns_once_per_key() {
    let yaml = "server:\n  host: 127.0.0.1\n  unknown_knob: 1\n";
    let counts = testkit::test_tracing::event_counts(|| {
        let _: Config =
            deserialize_with_unknown_key_warnings("unknown-key-server-test", yaml).unwrap();
        let _: Config =
            deserialize_with_unknown_key_warnings("unknown-key-server-test", yaml).unwrap();
    });
    assert_eq!(
        counts.warn, 1,
        "the first occurrence warns; the repeat is deduplicated"
    );
}

#[test]
fn unknown_model_config_key_is_ignored_but_warns() {
    let yaml = "bogus_knob: 1\nmax_batch_size: 2\n";
    let counts = testkit::test_tracing::event_counts(|| {
        let config: ModelConfig =
            deserialize_with_unknown_key_warnings("unknown-key-model-test", yaml).unwrap();
        assert_eq!(config.max_batch_size, 2, "known keys still parse");
    });
    assert_eq!(counts.warn, 1);
}

// --- Typed config error contract ---

#[test]
fn load_config_read_error_carries_the_path() {
    let dir = TempDir::new("missing-config");
    let path = dir.path().join("missing.yaml");
    let err = load_config(path.to_str().unwrap()).unwrap_err();
    match err {
        ConfigError::Read { path: reported, .. } => {
            assert_eq!(reported, path, "the error must carry the file it read");
        }
        other => panic!("expected ConfigError::Read, got {other:?}"),
    }
}

#[test]
fn load_config_parse_error_carries_path_and_source() {
    let dir = TempDir::new("parse-config");
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, "server: [unterminated\n").unwrap();
    let err = load_config(path.to_str().unwrap()).unwrap_err();
    match err {
        ConfigError::Parse {
            path: reported,
            source,
        } => {
            assert_eq!(reported, path.display().to_string());
            assert!(
                !source.to_string().is_empty(),
                "the YAML source must stay inspectable"
            );
        }
        other => panic!("expected ConfigError::Parse, got {other:?}"),
    }
}

// --- The single config resolver ---

#[test]
fn resolved_config_applies_cli_over_precedence_from_a_file() {
    let dir = TempDir::new("resolve");
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, "server:\n  http_port: 8123\n  timeout: 12.5\n").unwrap();

    let cli = CliOverrides {
        port: Some(9000),
        timeout: Some(7.0),
        ..CliOverrides::default()
    };
    let resolved = ResolvedConfig::load(Some(path.to_str().unwrap()), &cli).unwrap();

    assert_eq!(resolved.config().server.http_port, 9000, "CLI wins");
    assert_eq!(resolved.config().server.timeout, 7.0);
    assert_eq!(
        resolved.source(),
        &ConfigSource::File(path.clone()),
        "the resolver must report where the raw config came from"
    );
    assert!(resolved.cli_overridden().contains("server.http_port"));
    assert!(resolved.cli_overridden().contains("server.timeout"));
}

#[test]
fn resolved_config_defaults_without_a_file() {
    let resolved = ResolvedConfig::load(None, &CliOverrides::default()).unwrap();
    assert_eq!(resolved.source(), &ConfigSource::Defaults);
    assert_eq!(resolved.config().server.http_port, 8000);
    assert_eq!(resolved.config().server.max_inflight, DEFAULT_MAX_INFLIGHT);
}

#[test]
fn resolved_config_validates_after_overrides() {
    let cli = CliOverrides {
        timeout: Some(-1.0),
        ..CliOverrides::default()
    };
    let err = ResolvedConfig::resolve(Config::default(), &cli).unwrap_err();
    assert_eq!(err.field(), Some("server.timeout"));
}

#[test]
fn default_inflight_cap_is_bounded() {
    assert_eq!(
        Config::default().server.max_inflight,
        DEFAULT_MAX_INFLIGHT,
        "in-flight concurrency must be bounded out of the box"
    );
}

#[test]
fn validation_error_names_the_offending_field() {
    let cfg = Config {
        server: ServerConfig {
            timeout: -1.0,
            ..ServerConfig::default()
        },
        ..Config::default()
    };
    let err = cfg.validate().unwrap_err();
    assert_eq!(err.field(), Some("server.timeout"));
    assert!(err.to_string().contains("server.timeout"), "{err}");
}

#[test]
fn logging_format_defaults_to_text_and_parses_json() {
    assert_eq!(Config::default().logging.format, LogFormat::Text);
    let parsed: Config = serde_yaml::from_str("logging:\n  format: json\n").unwrap();
    assert_eq!(parsed.logging.format, LogFormat::Json);
    assert!(
        serde_yaml::from_str::<Config>("logging:\n  format: logfmt\n").is_err(),
        "unknown log formats must fail fast at parse time"
    );
}

#[test]
fn cli_log_format_override_wins() {
    let mut cfg = Config::default();
    cfg.apply_overrides(&CliOverrides {
        log_format: Some("json".to_string()),
        ..CliOverrides::default()
    });
    assert_eq!(cfg.logging.format, LogFormat::Json);

    cfg.apply_overrides(&CliOverrides {
        log_format: Some("text".to_string()),
        ..CliOverrides::default()
    });
    assert_eq!(cfg.logging.format, LogFormat::Text);
}

#[test]
fn readiness_policy_defaults_to_any_and_parses_all() {
    assert_eq!(
        Config::default().health.readiness_policy,
        ReadinessPolicy::Any
    );
    let parsed: Config = serde_yaml::from_str("health:\n  readiness_policy: all\n").unwrap();
    assert_eq!(parsed.health.readiness_policy, ReadinessPolicy::All);
}
