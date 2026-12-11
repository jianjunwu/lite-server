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

use common::process_guard::assert_no_repo_processes;
use common::server_harness::{
    executable_path, project_root, target_dir, RunningServer, ServerConfig, TestDir,
};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::time::sleep;

/// Locate the reference backend, building it on demand for package-scoped
/// runs (`cargo test -p lite-server`, cargo-mutants). Memoized per process;
/// Cargo's target lock serializes concurrent builds across test binaries.
fn echo_worker_bin() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let candidate = target_dir()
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
        executable_path("echo-worker")
    })
    .clone()
}

/// Repository with a loadable rust-backend v1 and a disk-only v2. Both
/// version dirs carry a `model.py` so the repository index lists them (the
/// index scan keys on `model.py`/ensemble configs); the rust backend loads
/// from `bin/<model>` and ignores it.
fn unique_repo(dir: &Path, model: &str) -> PathBuf {
    let repo = dir.join("repo");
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

/// Boot the core, load v1 (v2 stays disk-only), and drop a same-named
/// `.lma` artifact into the repository AFTER startup so the boot-time
/// unpack never touches it.
async fn boot(model: &str) -> (RunningServer, String, PathBuf) {
    let dir = TestDir::new();
    let repo = unique_repo(dir.path(), model);
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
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
