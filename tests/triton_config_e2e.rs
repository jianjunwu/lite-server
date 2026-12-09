// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end unversioned model config over a real server.
//!
//! Boots `lite-server-core` around the reference echo-worker backend and
//! checks `GET /v2/models/:m/config`: it must resolve the ACTIVE version
//! (not Triton's highest-numbered rule — with versions 1 and 2 loaded and
//! the pointer pinned to 1, the answer is version 1's config.yaml), match
//! the versioned GET byte-for-byte including the etag, 404 when no active
//! version exists, and reject PATCH with the router's standard 405.

mod common;

use common::process_guard::{assert_no_repo_processes, TestServer};
use serde_json::Value;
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

/// `cargo test` builds the workspace default members, including the reference
/// backend. Locate it next to the core binary (same pattern as the rust
/// worker smoke suite).
fn echo_worker_bin() -> PathBuf {
    let candidate = cargo_target_dir()
        .join("debug")
        .join(format!("echo-worker{}", std::env::consts::EXE_SUFFIX));
    if !candidate.is_file() {
        let status = Command::new(env!("CARGO"))
            .args(["build", "-p", "worker-runtime", "--bin", "echo-worker"])
            .current_dir(project_root())
            .status()
            .expect("spawn cargo build for echo-worker");
        assert!(
            status.success(),
            "cargo build -p worker-runtime --bin echo-worker failed"
        );
    }
    candidate
}

/// Port block 21500-21599 (triton_logging_e2e owns 21400-21499,
/// audit_resleak_streaming owns 23100-23199).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(21500);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 21600, "triton config port range 21500-21599 exhausted");
    p
}

/// Repository with one `backend: rust` echo model per requested version; the
/// `max_batch_size` differs per version so the served config identifies the
/// version it came from.
fn unique_repo(model: &str, versions: &[&str]) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo = std::env::temp_dir().join(format!(
        "lite-server-triton-config-{}-{nanos}",
        std::process::id()
    ));
    for version in versions {
        let version_dir = repo.join(model).join(version);
        std::fs::create_dir_all(version_dir.join("bin")).unwrap();
        std::fs::write(
            version_dir.join("config.yaml"),
            format!(
                "backend: rust\n\
                 accelerator: cpu\n\
                 devices: 1\n\
                 workers_per_device: 1\n\
                 max_batch_size: {version}\n\
                 batch_timeout: 0.0\n\
                 stream: false\n"
            ),
        )
        .unwrap();
        let destination = version_dir
            .join("bin")
            .join(format!("{model}{}", std::env::consts::EXE_SUFFIX));
        std::fs::copy(echo_worker_bin(), &destination).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(&destination, permissions).unwrap();
        }
    }
    repo.canonicalize().unwrap_or(repo)
}

fn start_server(port: u16, repo: &Path) -> TestServer {
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .current_dir(project_root())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        .args([
            "--port",
            &port.to_string(),
            "--model-repo",
            &repo.to_string_lossy(),
            "--no-metrics",
            "--no-grpc",
            "--log-level",
            "warn",
            "--threads",
            "2",
        ]);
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

async fn wait_version_ready(base: &str, model: &str, version: &str) {
    let client = reqwest::Client::new();
    let url = format!("{base}/v2/models/{model}/versions/{version}/ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client
            .get(&url)
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if let Ok(body) = resp.json::<Value>().await {
                if body["ready"].as_bool() == Some(true) {
                    return;
                }
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("model {model} version {version} did not become ready");
}

/// Boot the core on a fresh repository, load every requested version, wait
/// for readiness, and pin the active pointer to `active`.
async fn boot(model: &str, versions: &[&str], active: &str) -> (TestServer, String, PathBuf) {
    let port = next_test_port();
    let repo = unique_repo(model, versions);
    let server = start_server(port, &repo);
    wait_for_server(port).await;
    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::new();
    for version in versions {
        let resp = client
            .post(format!(
                "{base}/v2/repository/models/{model}/versions/{version}/load"
            ))
            .send()
            .await
            .expect("load request");
        assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
        wait_version_ready(&base, model, version).await;
    }
    let resp = client
        .post(format!(
            "{base}/v2/models/{model}/versions/{active}/activate"
        ))
        .send()
        .await
        .expect("activate request");
    assert_eq!(
        resp.status(),
        200,
        "activate failed: {:?}",
        resp.text().await
    );
    (server, base, repo)
}

async fn get_json(base: &str, path: &str) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .get(format!("{base}{path}"))
        .send()
        .await
        .expect("GET request");
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

#[tokio::test]
#[serial]
async fn unversioned_config_resolves_active_not_highest() {
    let (server, base, repo) = boot("cfg_active", &["1", "2"], "1").await;

    // The deliberate deviation: version 2 is the highest-numbered, but the
    // active pointer sits on 1, so the unversioned route reports version 1.
    let (status, body) = get_json(&base, "/v2/models/cfg_active/config").await;
    assert_eq!(status, 200, "unversioned config: {body}");
    assert_eq!(body["model"], "cfg_active");
    assert_eq!(
        body["version"], "1",
        "the active version wins over the highest-numbered one: {body}"
    );
    assert_eq!(body["config"]["max_batch_size"], 1);

    // Byte-identical to the versioned GET for the active version — same
    // wrapper, same etag discipline.
    let (status, versioned) = get_json(&base, "/v2/models/cfg_active/versions/1/config").await;
    assert_eq!(status, 200);
    assert_eq!(body, versioned, "unversioned must equal the versioned GET");
    assert_eq!(body["etag"].as_str().unwrap().len(), 16);

    // The other version keeps its own config behind the versioned route.
    let (status, v2) = get_json(&base, "/v2/models/cfg_active/versions/2/config").await;
    assert_eq!(status, 200);
    assert_eq!(v2["config"]["max_batch_size"], 2);
    assert_ne!(v2["etag"], body["etag"]);

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn unversioned_config_rejects_patch_and_unknown_model() {
    let (server, base, repo) = boot("cfg_guard", &["1"], "1").await;
    let client = reqwest::Client::new();

    // No unversioned write: PATCH is the router's standard 405.
    let resp = client
        .patch(format!("{base}/v2/models/cfg_guard/config"))
        .json(&serde_json::json!({"patch": {"max_batch_size": 4}}))
        .send()
        .await
        .expect("PATCH request");
    assert_eq!(
        resp.status(),
        405,
        "unversioned PATCH must be 405: {:?}",
        resp.text().await
    );

    // Unknown model: the standard 404 error body, not an empty envelope.
    let (status, body) = get_json(&base, "/v2/models/cfg_ghost/config").await;
    assert_eq!(status, 404, "unknown model must 404: {body}");
    assert!(body["error"].is_object(), "standard error body: {body}");

    drop(server);
    assert_no_repo_processes(&repo).await;
}
