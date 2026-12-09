// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end repository index readiness over a real server.
//!
//! Boots `lite-server-core` with one loaded (READY) version, one disk-only
//! version, and a same-named `.lma` artifact, then drives
//! `POST /v2/repository/index`: the `{"models":[...]}` wrapper and every
//! legacy field survive, `state`/`reason` report the joined lifecycle, the
//! optional `{"ready": bool}` body filters, invalid bodies are 400, and the
//! `/v2` extensions list does not claim `model_repository`.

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
/// backend. Locate it next to the core binary (same pattern as the triton
/// config suite).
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

/// Port block 21600-21699 (triton_config_e2e owns 21500-21599,
/// audit_resleak_streaming owns 23100-23199).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(21600);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(
        p < 21700,
        "triton repository index port range 21600-21699 exhausted"
    );
    p
}

/// Repository with a loadable rust-backend v1 and a disk-only v2. Both
/// version dirs carry a `model.py` so the repository index lists them (the
/// index scan keys on `model.py`/ensemble configs); the rust backend loads
/// from `bin/<model>` and ignores it.
fn unique_repo(model: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo = std::env::temp_dir().join(format!(
        "lite-server-triton-repository-{}-{nanos}",
        std::process::id()
    ));
    let v1 = repo.join(model).join("1");
    std::fs::create_dir_all(v1.join("bin")).unwrap();
    std::fs::write(
        v1.join("config.yaml"),
        "backend: rust\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: false\n",
    )
    .unwrap();
    std::fs::write(v1.join("model.py"), "# index marker\n").unwrap();
    let destination = v1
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

    let v2 = repo.join(model).join("2");
    std::fs::create_dir_all(&v2).unwrap();
    std::fs::write(v2.join("model.py"), "# disk only\n").unwrap();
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

/// Boot the core, load v1 (v2 stays disk-only), and drop a same-named
/// `.lma` artifact into the repository AFTER startup so the boot-time
/// unpack never touches it.
async fn boot(model: &str) -> (TestServer, String, PathBuf) {
    let port = next_test_port();
    let repo = unique_repo(model);
    let server = start_server(port, &repo);
    wait_for_server(port).await;
    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::new();
    let resp = client
        .post(format!(
            "{base}/v2/repository/models/{model}/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    wait_version_ready(&base, model, "1").await;

    std::fs::write(repo.join(format!("{model}.lma")), b"fake artifact").unwrap();
    (server, base, repo)
}

async fn post_index(base: &str, body: Option<&[u8]>) -> (u16, Value) {
    let client = reqwest::Client::new();
    let mut request = client.post(format!("{base}/v2/repository/index"));
    if let Some(body) = body {
        request = request
            .header("content-type", "application/json")
            .body(body.to_vec());
    }
    let resp = request.send().await.expect("index request");
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

fn row<'a>(models: &'a [Value], name: &str, version: Value) -> &'a Value {
    models
        .iter()
        .find(|m| m["name"] == name && m["version"] == version)
        .unwrap_or_else(|| panic!("row {name}/{version} must be listed: {models:?}"))
}

#[tokio::test]
#[serial]
async fn repository_index_reports_readiness_and_filters() {
    let (server, base, repo) = boot("idx_twin").await;

    // Empty body: the historical call shape. Wrapper and legacy fields
    // survive; state/reason join the registry lifecycle.
    let (status, body) = post_index(&base, None).await;
    assert_eq!(status, 200, "empty-body index: {body}");
    let models = body["models"].as_array().expect("wrapped models array");
    assert_eq!(models.len(), 3, "v1 + v2 + artifact: {body}");

    let v1 = row(models, "idx_twin", Value::String("1".into()));
    assert!(v1["path"].is_string(), "legacy path field: {v1}");
    assert_eq!(v1["has_config"], true);
    assert_eq!(v1["type"], "litapi");
    assert_eq!(v1["state"], "READY", "the loaded version serves: {v1}");
    assert_eq!(v1["reason"], "");

    let v2 = row(models, "idx_twin", Value::String("2".into()));
    assert_eq!(v2["has_config"], false);
    assert_eq!(v2["type"], "litapi");
    assert_eq!(v2["state"], "UNAVAILABLE");
    assert_eq!(v2["reason"], "not loaded");

    // The artifact shares the model's name and sits next to an active,
    // serving version — it must still report UNAVAILABLE/not loaded.
    let artifact = row(models, "idx_twin", Value::Null);
    assert_eq!(artifact["type"], "artifact");
    assert!(artifact["artifact_source"].is_string());
    assert_eq!(
        artifact["state"], "UNAVAILABLE",
        "the artifact must not inherit READY from the same-named active version: {artifact}"
    );
    assert_eq!(artifact["reason"], "not loaded");

    // Filters: ready=true keeps only the serving row; ready=false, an
    // absent key, a whitespace body, and an empty object return everything.
    let (status, filtered) = post_index(&base, Some(b"{\"ready\": true}")).await;
    assert_eq!(status, 200);
    let kept = filtered["models"].as_array().unwrap();
    assert_eq!(kept.len(), 1, "only READY rows survive: {filtered}");
    assert_eq!(kept[0]["version"], "1");
    assert_eq!(kept[0]["state"], "READY");

    for body in [
        b"{\"ready\": false}".as_slice(),
        b"{}".as_slice(),
        b"  ".as_slice(),
    ] {
        let (status, unfiltered) = post_index(&base, Some(body)).await;
        assert_eq!(status, 200, "body {body:?}");
        assert_eq!(
            unfiltered["models"].as_array().unwrap().len(),
            3,
            "body {body:?} must return the full index: {unfiltered}"
        );
    }

    // The wrapped shape is not Triton's bare-array repository extension.
    let resp = reqwest::Client::new()
        .get(format!("{base}/v2"))
        .send()
        .await
        .expect("metadata request");
    let metadata: Value = resp.json().await.unwrap();
    let extensions = metadata["extensions"].as_array().expect("extensions list");
    assert!(
        !extensions.iter().any(|e| e == "model_repository"),
        "extensions must not claim model_repository: {metadata}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn repository_index_rejects_invalid_bodies() {
    let (server, base, repo) = boot("idx_guard").await;

    for body in [
        b"null".as_slice(),
        b"\"text\"",
        b"42",
        b"[true]",
        b"{\"ready\": null}",
        b"{\"ready\": \"yes\"}",
        b"{\"ready\": 1}",
        b"{\"unknown\": true}",
        b"{\"ready\": tru",
    ] {
        let (status, body_json) = post_index(&base, Some(body)).await;
        assert_eq!(
            status, 400,
            "body {body:?} must be rejected with 400: {body_json}"
        );
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}
