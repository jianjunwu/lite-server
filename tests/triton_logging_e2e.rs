// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end `/v2/logging` runtime log-level control over a real server.
//!
//! Boots `lite-server-core` (no models needed — the endpoint governs the
//! Rust core's own filters) and verifies the Triton field surface: the
//! default GET, partial POST merges (`debug`/`off`), the error codes for
//! unrepresentable shapes and startup-only fields, the RUST_LOG lock, the
//! admin auth/CSRF posture, the `logging` extension claim, and that a
//! restart reverts to the configured level (runtime changes are never
//! persisted). One in-process test drives `logging::init` directly to cover
//! the re-serve control-reuse path against the real global subscriber under
//! the narrow `logging_init` lock; the subprocess tests run in parallel.

mod common;

use common::process_guard::{assert_no_repo_processes, TestServer};
use common::server_harness::{lite_server_bin, project_root, BoundEndpoints, TestDir};
use serde_json::{json, Value};
use serial_test::serial;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::time::sleep;

/// Spawn a real core with HTTP on port 0, gRPC and metrics explicitly
/// disabled, and a scrubbed `RUST_LOG` (unless supplied in `extra_env`).
/// Unlike `ServerConfig`, this keeps `.env_remove("RUST_LOG")` Command-scoped
/// without touching the test runner's own environment.
async fn boot(
    dir: &TestDir,
    repo: &Path,
    extra_env: &[(&str, &str)],
    extra_yaml: Option<&str>,
) -> Result<(TestServer, String), String> {
    let yaml = format!(
        "server:\n  host: 127.0.0.1\n  http_port: 0\n  timeout: 30.0\n  log_level: info\n  threads: 2\n\
         \ngrpc:\n  enabled: false\n\
         \nmetrics:\n  enabled: false\n  host: 127.0.0.1\n\
         \nmodel_repository:\n  path: {}\n",
        repo.display()
    );
    let yaml = match extra_yaml {
        Some(extra) if !extra.trim().is_empty() => {
            format!("{yaml}\n{}\n", extra.trim_matches('\n'))
        }
        _ => yaml,
    };
    let config_path = dir.join("server.yaml");
    std::fs::write(&config_path, yaml).unwrap();
    let bound_path = dir.join("bound.json");
    // A restart in the same TestDir must not read the previous core's
    // announcement while the replacement is still binding its new port.
    let _ = std::fs::remove_file(&bound_path);
    let log_path = dir.join("server.log");
    let log = std::fs::File::create(&log_path).expect("create server log");
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .arg("--config")
        .arg(&config_path)
        .current_dir(project_root())
        .stdout(Stdio::from(log.try_clone().expect("clone server log")))
        .stderr(Stdio::from(log))
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        .env("LITESERVER_BOUND_FILE", &bound_path)
        // A RUST_LOG leaked from the invoking environment would lock the
        // endpoint under test; each test opts in explicitly via extra_env.
        .env_remove("RUST_LOG");
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }
    let mut server = TestServer::new(cmd.spawn().expect("start server"), repo.to_path_buf());
    let base = announce_base(&mut server, dir, &bound_path).await?;
    Ok((server, base))
}

async fn announce_base(
    server: &mut TestServer,
    dir: &TestDir,
    bound_path: &Path,
) -> Result<String, String> {
    let log_tail = || {
        std::fs::read_to_string(dir.join("server.log"))
            .map(|text| {
                text.lines()
                    .rev()
                    .take(30)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let endpoints = loop {
        if let Some(status) = server.try_wait() {
            return Err(format!(
                "core exited before announcing bound endpoints ({status}):\n{}",
                log_tail()
            ));
        }
        if let Ok(bytes) = std::fs::read(bound_path) {
            if let Ok(endpoints) = serde_json::from_slice::<BoundEndpoints>(&bytes) {
                break endpoints;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "bound announcement {} never became readable:\n{}",
                bound_path.display(),
                log_tail()
            ));
        }
        sleep(Duration::from_millis(50)).await;
    };
    let base = format!("http://{}", endpoints.http_addr());
    let client = reqwest::Client::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut last_probe = String::from("no probe completed");
    while tokio::time::Instant::now() < deadline {
        if let Some(status) = server.try_wait() {
            return Err(format!(
                "core exited before serving /health ({status}):\n{}",
                log_tail()
            ));
        }
        match client
            .get(format!("{base}/health"))
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            Ok(resp) => {
                let code = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if code == 200 {
                    return Ok(base);
                }
                last_probe = format!("HTTP {code}: {body}");
            }
            Err(err) => last_probe = format!("request error: {err}"),
        }
        sleep(Duration::from_millis(100)).await;
    }
    Err(format!(
        "server did not start at {base} ({last_probe}):\n{}",
        log_tail()
    ))
}

fn unique_repo(dir: &TestDir) -> PathBuf {
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    repo.canonicalize().unwrap_or(repo)
}

async fn get_logging(base: &str) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .get(format!("{base}/v2/logging"))
        .send()
        .await
        .expect("GET /v2/logging");
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

async fn post_logging(base: &str, body: Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(format!("{base}/v2/logging"))
        .json(&body)
        .send()
        .await
        .expect("POST /v2/logging");
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

fn assert_level_shape(body: &Value, info: bool, warning: bool, error: bool, verbose: i64) {
    assert_eq!(body["log_info"], info, "{body}");
    assert_eq!(body["log_warning"], warning, "{body}");
    assert_eq!(body["log_error"], error, "{body}");
    assert_eq!(body["log_verbose_level"], verbose, "{body}");
}

#[tokio::test]
async fn logging_roundtrip_and_restart_reverts_to_config() {
    let dir = TestDir::new();
    let repo = unique_repo(&dir);
    let (server, base) = boot(&dir, &repo, &[], None)
        .await
        .unwrap_or_else(|err| panic!("{err}"));

    // Default GET: the configured info level, stdout only, default format.
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 200, "default GET: {body}");
    assert_level_shape(&body, true, true, true, 0);
    assert_eq!(body["log_file"], "", "no info_output configured: {body}");
    assert_eq!(body["log_format"], "default");

    // Capability discovery declares the logging extension (existing ones preserved).
    let resp = reqwest::Client::new()
        .get(format!("{base}/v2"))
        .send()
        .await
        .unwrap();
    let meta: Value = resp.json().await.unwrap();
    let extensions = meta["extensions"].as_array().expect("extensions array");
    for expected in ["binary_tensor_data", "statistics", "parameters", "logging"] {
        assert!(
            extensions.iter().any(|e| e == expected),
            "extensions must include {expected}: {meta}"
        );
    }

    // POST verbose 1 -> debug; the full merged state comes back.
    let (status, body) = post_logging(&base, json!({"log_verbose_level": 1})).await;
    assert_eq!(status, 200, "POST debug: {body}");
    assert_level_shape(&body, true, true, true, 1);

    // POST all severities off -> off; GET afterwards reports the runtime
    // state. (The verbose level must come back to 0 in the same update —
    // from debug, the merged verbose=1 would conflict with severities off.)
    let (status, body) = post_logging(
        &base,
        json!({"log_info": false, "log_warning": false, "log_error": false, "log_verbose_level": 0}),
    )
    .await;
    assert_eq!(status, 200, "POST off: {body}");
    assert_level_shape(&body, false, false, false, 0);
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 200);
    assert_level_shape(&body, false, false, false, 0);

    // Back to info, then the error surface.
    let (status, body) = post_logging(
        &base,
        json!({"log_info": true, "log_warning": true, "log_error": true}),
    )
    .await;
    assert_eq!(status, 200, "POST info: {body}");
    assert_level_shape(&body, true, true, true, 0);

    // A severity gap cannot be expressed by a level filter.
    let (status, body) = post_logging(&base, json!({"log_warning": false})).await;
    assert_eq!(status, 400, "unrepresentable combination: {body}");
    // Unknown fields and wrong types are rejected, not ignored.
    let (status, _) = post_logging(&base, json!({"log_levell": "debug"})).await;
    assert_eq!(status, 400, "unknown field");
    let (status, _) = post_logging(&base, json!({"log_info": "yes"})).await;
    assert_eq!(status, 400, "wrong type");
    // Startup-only fields: log_file changes and non-default formats are 501.
    let (status, _) = post_logging(&base, json!({"log_file": "/tmp/other.log"})).await;
    assert_eq!(status, 501, "log_file update");
    let (status, _) = post_logging(&base, json!({"log_format": "ISO8601"})).await;
    assert_eq!(status, 501, "non-default log_format");

    // Runtime changes are not persisted: a fresh process on the same repo
    // reports the configured level again.
    drop(server);
    assert_no_repo_processes(&repo).await;
    let (server, base) = boot(&dir, &repo, &[], None)
        .await
        .unwrap_or_else(|err| panic!("{err}"));
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 200);
    assert_level_shape(&body, true, true, true, 0);

    drop(server);
    assert_no_repo_processes(&repo).await;
}

/// A valid RUST_LOG owns the filter: reads and writes both answer 409. An
/// invalid RUST_LOG falls back to the configured level and stays writable.
#[tokio::test]
async fn rust_log_locks_the_endpoint_only_when_valid() {
    let dir = TestDir::new();
    let repo = unique_repo(&dir);
    let (server, base) = boot(&dir, &repo, &[("RUST_LOG", "debug")], None)
        .await
        .unwrap_or_else(|err| panic!("{err}"));
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 409, "GET under a valid RUST_LOG: {body}");
    let (status, body) = post_logging(&base, json!({"log_verbose_level": 0})).await;
    assert_eq!(status, 409, "POST under a valid RUST_LOG: {body}");
    drop(server);
    assert_no_repo_processes(&repo).await;

    let (server, base) = boot(&dir, &repo, &[("RUST_LOG", "lite_server=debu")], None)
        .await
        .unwrap_or_else(|err| panic!("{err}"));
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 200, "invalid RUST_LOG falls back to config: {body}");
    assert_level_shape(&body, true, true, true, 0);
    let (status, body) = post_logging(&base, json!({"log_verbose_level": 1})).await;
    assert_eq!(status, 200, "the fallback stays writable: {body}");
    assert_level_shape(&body, true, true, true, 1);
    drop(server);
    assert_no_repo_processes(&repo).await;
}

/// The route is Admin-classified with no bypass: the cross-site CSRF guard
/// rejects a browser-style cross-origin POST on the loopback exemption, and
/// a configured admin key gates both read and write.
#[tokio::test]
async fn admin_auth_and_csrf_apply() {
    // Default posture (loopback exemption): unsafe cross-site requests are
    // refused, safe ones and same-site writes pass.
    let dir = TestDir::new();
    let repo = unique_repo(&dir);
    let (server, base) = boot(&dir, &repo, &[], None)
        .await
        .unwrap_or_else(|err| panic!("{err}"));
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/logging"))
        .header("origin", "http://evil.example")
        .json(&json!({"log_verbose_level": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        401,
        "a cross-site POST on the loopback exemption must be refused"
    );
    let resp = client
        .get(format!("{base}/v2/logging"))
        .header("origin", "http://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "safe methods are not CSRF-gated");
    let (status, _) = post_logging(&base, json!({"log_verbose_level": 1})).await;
    assert_eq!(status, 200, "a same-site (header-less) POST passes");
    drop(server);
    assert_no_repo_processes(&repo).await;

    // Keyed admin: no key -> 401 for both verbs; the key admits the request.
    let admin_yaml =
        "access_control:\n  admin:\n    http: { mode: key, key: x-admin-key, value: e2e-secret }\n";
    let (server, base) = boot(&dir, &repo, &[], Some(admin_yaml))
        .await
        .unwrap_or_else(|err| panic!("{err}"));
    let (status, _) = get_logging(&base).await;
    assert_eq!(status, 401, "unauthenticated GET must be denied");
    let resp = client
        .post(format!("{base}/v2/logging"))
        .json(&json!({"log_verbose_level": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "unauthenticated POST must be denied");
    let resp = client
        .get(format!("{base}/v2/logging"))
        .header("x-admin-key", "e2e-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "the configured key admits GET");
    // An authenticated request is not subject to the loopback-exemption CSRF
    // guard (a browser cannot attach the key cross-origin).
    let resp = client
        .post(format!("{base}/v2/logging"))
        .header("x-admin-key", "e2e-secret")
        .header("origin", "http://evil.example")
        .json(&json!({"log_verbose_level": 0}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "keyed POST passes the CSRF guard");
    drop(server);
    assert_no_repo_processes(&repo).await;
}

/// Restores the parent process's `RUST_LOG` value on drop, including unwind
/// after a failed assertion.
struct RustLogEnvGuard(Option<std::ffi::OsString>);

impl RustLogEnvGuard {
    fn clear() -> Self {
        let previous = std::env::var_os("RUST_LOG");
        std::env::remove_var("RUST_LOG");
        Self(previous)
    }
}

impl Drop for RustLogEnvGuard {
    fn drop(&mut self) {
        match self.0.take() {
            Some(value) => std::env::set_var("RUST_LOG", value),
            None => std::env::remove_var("RUST_LOG"),
        }
    }
}

/// In-process coverage of the re-serve discipline against the real global
/// subscriber: the first `init` installs it, a second `init` must reuse the
/// SAME control (never a fake-success handle), and the control's updates
/// actually move the live filters — the stdout/main filter AND the info-file
/// filter, while the error file stays error-only — with the audit target
/// pinned through `off`. Serialized with the narrow `logging_init` lock: this
/// owns the process-global subscriber and `RUST_LOG` for the rest of the test
/// binary, while unrelated subprocess logging tests run in parallel.
#[tokio::test]
#[serial(logging_init)]
async fn init_reloads_the_live_filters_and_re_serve_reuses_the_control() {
    // A leaked RUST_LOG from the invoking environment would lock the control.
    let _env_guard = RustLogEnvGuard::clear();
    let dir = TestDir::with_label("logging-init");
    let info_path = dir.join("info.log");
    let error_path = dir.join("error.log");

    let (guard, control) = lite_server::logging::init(
        "info",
        lite_server::config::LogFormat::Text,
        Some(info_path.to_str().unwrap()),
        Some(error_path.to_str().unwrap()),
        "none",
        1,
        1,
        false,
        None,
    );
    let control = control.expect("the first init installs the subscriber and yields a control");

    let (_guard2, control2) = lite_server::logging::init(
        "warn",
        lite_server::config::LogFormat::Text,
        None,
        None,
        "none",
        1,
        1,
        false,
        None,
    );
    let control2 = control2.expect("re-serve must still report a control");
    assert!(
        std::sync::Arc::ptr_eq(&control, &control2),
        "re-serve must reuse the first installed control"
    );

    use tracing::Level;
    assert!(
        !tracing::enabled!(target: "lite_server", Level::DEBUG),
        "debug is disabled at the configured info level"
    );
    tracing::debug!(target: "lite_server", "probe-debug-before");
    control
        .set_level(lite_server::log_control::LogLevel::Debug)
        .unwrap();
    tracing::callsite::rebuild_interest_cache();
    assert!(
        tracing::enabled!(target: "lite_server", Level::DEBUG),
        "the live filter must follow the control"
    );
    tracing::debug!(target: "lite_server", "probe-debug-after");
    tracing::info!(target: "lite_server", "probe-info-after");

    control
        .set_level(lite_server::log_control::LogLevel::Off)
        .unwrap();
    tracing::callsite::rebuild_interest_cache();
    assert!(
        !tracing::enabled!(target: "lite_server", Level::INFO),
        "off silences ordinary server logging"
    );
    assert!(
        tracing::enabled!(target: "lite_server::audit", Level::INFO),
        "the audit target stays pinned at info even under off"
    );
    // Leave the shared subscriber at the configured level for hygiene.
    control
        .set_level(lite_server::log_control::LogLevel::Info)
        .unwrap();

    // Dropping the guard flushes the non-blocking file writers.
    drop(guard);
    let info_log = std::fs::read_to_string(&info_path).unwrap_or_default();
    assert!(
        !info_log.contains("probe-debug-before"),
        "the info file must not hold debug lines from before the update"
    );
    assert!(
        info_log.contains("probe-debug-after"),
        "the info-file filter must follow the runtime level: {info_log}"
    );
    assert!(
        info_log.contains("probe-info-after"),
        "info lines keep flowing to the info file: {info_log}"
    );
    let error_log = std::fs::read_to_string(&error_path).unwrap_or_default();
    assert!(
        !error_log.contains("probe-"),
        "the error file stays error-only whatever the runtime level: {error_log}"
    );
}
