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
//! the re-serve control-reuse path against the real global subscriber; every
//! test that touches process-global state runs under `#[serial]`.

mod common;

use common::process_guard::{assert_no_repo_processes, TestServer};
use serde_json::{json, Value};
use serial_test::serial;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::time::sleep;

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn cargo_target_dir() -> PathBuf {
    let configured = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("target"));
    if configured.is_absolute() {
        configured
    } else {
        project_root().join(configured)
    }
}

fn lite_server_bin() -> PathBuf {
    cargo_target_dir()
        .join("debug")
        .join(format!("lite-server-core{}", std::env::consts::EXE_SUFFIX))
}

/// Port block 21400-21499 (triton_parameters_e2e owns 21300-21399).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(21400);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 21500, "triton logging port range 21400-21499 exhausted");
    p
}

/// An empty model repository — `/v2/logging` needs no loaded models.
fn unique_repo(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo = std::env::temp_dir().join(format!(
        "lite-server-triton-logging-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&repo).unwrap();
    repo.canonicalize().unwrap_or(repo)
}

fn start_server(
    port: u16,
    repo: &Path,
    extra_env: &[(&str, &str)],
    config: Option<&Path>,
) -> TestServer {
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .current_dir(project_root())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        // A RUST_LOG leaked from the invoking environment would lock the
        // endpoint under test; each test opts in explicitly via extra_env.
        .env_remove("RUST_LOG")
        .args([
            "--port",
            &port.to_string(),
            "--model-repo",
            &repo.to_string_lossy(),
            "--no-metrics",
            "--no-grpc",
            "--log-level",
            "info",
            "--threads",
            "2",
        ]);
    if let Some(config) = config {
        cmd.arg("--config").arg(config);
    }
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
    TestServer::new(cmd.spawn().expect("start server"), repo.to_path_buf())
}

async fn wait_for_server(port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/health");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client
            .get(&url)
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if resp.status() == 200 {
                return;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("server did not start");
}

async fn boot(
    tag: &str,
    extra_env: &[(&str, &str)],
    config: Option<&Path>,
) -> (TestServer, String, PathBuf) {
    let port = next_test_port();
    let repo = unique_repo(tag);
    let server = start_server(port, &repo, extra_env, config);
    wait_for_server(port).await;
    (server, format!("http://127.0.0.1:{port}"), repo)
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
#[serial]
async fn logging_roundtrip_and_restart_reverts_to_config() {
    let (server, base, repo) = boot("roundtrip", &[], None).await;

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
    let (server, base, repo) = {
        let port = next_test_port();
        let server = start_server(port, &repo, &[], None);
        wait_for_server(port).await;
        (server, format!("http://127.0.0.1:{port}"), repo)
    };
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 200);
    assert_level_shape(&body, true, true, true, 0);

    drop(server);
    assert_no_repo_processes(&repo).await;
}

/// A valid RUST_LOG owns the filter: reads and writes both answer 409. An
/// invalid RUST_LOG falls back to the configured level and stays writable.
#[tokio::test]
#[serial]
async fn rust_log_locks_the_endpoint_only_when_valid() {
    let (server, base, repo) = boot("envlock", &[("RUST_LOG", "debug")], None).await;
    let (status, body) = get_logging(&base).await;
    assert_eq!(status, 409, "GET under a valid RUST_LOG: {body}");
    let (status, body) = post_logging(&base, json!({"log_verbose_level": 0})).await;
    assert_eq!(status, 409, "POST under a valid RUST_LOG: {body}");
    drop(server);
    assert_no_repo_processes(&repo).await;

    let (server, base, repo) = boot("envfall", &[("RUST_LOG", "lite_server=debu")], None).await;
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
#[serial]
async fn admin_auth_and_csrf_apply() {
    // Default posture (loopback exemption): unsafe cross-site requests are
    // refused, safe ones and same-site writes pass.
    let (server, base, repo) = boot("csrf", &[], None).await;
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
    let port = next_test_port();
    let repo = unique_repo("authkey");
    let config_path = repo.join("server.yaml");
    std::fs::write(
        &config_path,
        "access_control:\n  admin:\n    http: { mode: key, key: x-admin-key, value: e2e-secret }\n",
    )
    .unwrap();
    let server = start_server(port, &repo, &[], Some(&config_path));
    wait_for_server(port).await;
    let base = format!("http://127.0.0.1:{port}");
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

/// In-process coverage of the re-serve discipline against the real global
/// subscriber: the first `init` installs it, a second `init` must reuse the
/// SAME control (never a fake-success handle), and the control's updates
/// actually move the live filters — the stdout/main filter AND the info-file
/// filter, while the error file stays error-only — with the audit target
/// pinned through `off`. Serialized: this owns the process-global subscriber
/// for the rest of the test binary.
#[tokio::test]
#[serial]
async fn init_reloads_the_live_filters_and_re_serve_reuses_the_control() {
    // A leaked RUST_LOG from the invoking environment would lock the control.
    std::env::remove_var("RUST_LOG");
    let dir = std::env::temp_dir().join(format!(
        "lite-server-logging-init-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let info_path = dir.join("info.log");
    let error_path = dir.join("error.log");

    let (guard, control) = lite_server::logging::init(
        "info",
        Some(info_path.to_str().unwrap()),
        Some(error_path.to_str().unwrap()),
        "none",
        1,
        1,
        false,
        None,
    );
    let control = control.expect("the first init installs the subscriber and yields a control");

    let (_guard2, control2) =
        lite_server::logging::init("warn", None, None, "none", 1, 1, false, None);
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
    let _ = std::fs::remove_dir_all(&dir);
}
