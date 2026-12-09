// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end Triton model statistics over a real server.
//!
//! Boots `lite-server-core` around the reference echo-worker backend and
//! checks the HTTP `/stats` surface against traffic the test itself drives:
//! zero-traffic zeros, the success/fail split after one successful and one
//! rejected inference, `last_inference`, the unversioned (all versions) and
//! versioned (one version) paths, and the standard 404 for unknown
//! model/version. Each test uses its own server process and unique model
//! names, so the process-global metric series cannot cross-pollinate.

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

/// Port block 21100-21199 (id_validation_e2e owns 21000-21099,
/// rust_worker_smoke_e2e owns 21200-21299).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(21100);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 21200, "triton stats port range 21100-21199 exhausted");
    p
}

/// Repository with one `backend: rust` echo model per requested version.
fn unique_repo(model: &str, versions: &[&str]) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo = std::env::temp_dir().join(format!(
        "lite-server-triton-stats-{}-{nanos}",
        std::process::id()
    ));
    for version in versions {
        let version_dir = repo.join(model).join(version);
        std::fs::create_dir_all(version_dir.join("bin")).unwrap();
        std::fs::write(
            version_dir.join("config.yaml"),
            "backend: rust\n\
             accelerator: cpu\n\
             devices: 1\n\
             workers_per_device: 1\n\
             max_batch_size: 1\n\
             batch_timeout: 0.0\n\
             stream: false\n",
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

/// Boot the core on a fresh repository, load every requested version, and
/// wait for readiness.
async fn boot(model: &str, versions: &[&str]) -> (TestServer, String, PathBuf) {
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

/// The zero shape every stats block must carry when nothing was observed.
fn assert_zero_block(row: &Value, block: &str) {
    assert_eq!(
        row["inference_stats"][block],
        json!({"count": 0, "ns": 0}),
        "block {block} must be zero before any traffic"
    );
}

#[tokio::test]
#[serial]
async fn stats_zero_traffic_and_multi_version_paths() {
    let (server, base, repo) = boot("stats_idle", &["1", "2"]).await;

    let (status, body) = get_json(&base, "/v2/models/stats_idle/stats").await;
    assert_eq!(status, 200, "unversioned stats: {body}");
    let rows = body["model_stats"].as_array().expect("model_stats array");
    assert_eq!(rows.len(), 2, "every loaded version gets a row: {body}");
    let mut versions: Vec<&str> = rows
        .iter()
        .map(|r| r["version"].as_str().unwrap())
        .collect();
    versions.sort_unstable();
    assert_eq!(versions, ["1", "2"]);
    for row in rows {
        assert_eq!(row["name"], "stats_idle");
        assert_eq!(row["last_inference"], 0, "never inferred renders 0");
        assert_eq!(row["inference_count"], 0);
        assert_eq!(row["execution_count"], 0);
        for block in [
            "success",
            "fail",
            "queue",
            "compute_infer",
            "compute_input",
            "compute_output",
            "cache_hit",
            "cache_miss",
        ] {
            assert_zero_block(row, block);
        }
        assert_eq!(row["response_stats"], json!({}));
        assert_eq!(row["batch_stats"], json!([]));
        assert_eq!(row["memory_usage"], json!([]));
    }

    // The versioned path returns exactly the requested version's row.
    let (status, body) = get_json(&base, "/v2/models/stats_idle/versions/2/stats").await;
    assert_eq!(status, 200, "versioned stats: {body}");
    let rows = body["model_stats"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["version"], "2");

    // Capability discovery advertises the statistics extension.
    let (status, body) = get_json(&base, "/v2").await;
    assert_eq!(status, 200);
    let extensions = body["extensions"].as_array().expect("extensions array");
    assert!(
        extensions.iter().any(|e| e == "statistics"),
        "extensions must include statistics: {body}"
    );
    assert!(
        extensions.iter().any(|e| e == "binary_tensor_data"),
        "existing extensions must be preserved: {body}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn stats_counts_success_and_failure_after_traffic() {
    let (server, base, repo) = boot("stats_traffic", &["1"]).await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{base}/v2/models/stats_traffic/infer"))
        .json(&json!({"input": 21}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(resp.status(), 200, "success infer: {:?}", resp.text().await);

    // A worker-side typed rejection: the request reaches the model and ends
    // as a 4xx, so the fail outcome is measured, not synthesized.
    let resp = client
        .post(format!("{base}/v2/models/stats_traffic/infer"))
        .json(&json!({"error": "bad_request"}))
        .send()
        .await
        .expect("rejecting infer request");
    assert_eq!(resp.status(), 400, "worker rejection must map to 400");

    let (status, body) = get_json(&base, "/v2/models/stats_traffic/stats").await;
    assert_eq!(status, 200, "stats after traffic: {body}");
    let rows = body["model_stats"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row["inference_count"], 2, "one success + one failure");
    let stats = &row["inference_stats"];
    assert_eq!(stats["success"]["count"], 1, "{body}");
    assert_eq!(stats["fail"]["count"], 1, "{body}");
    assert!(
        stats["success"]["ns"].as_u64().unwrap() > 0,
        "success duration must be a real measurement: {body}"
    );
    assert!(
        stats["fail"]["ns"].as_u64().unwrap() > 0,
        "fail duration must be a real measurement: {body}"
    );
    assert_eq!(stats["queue"]["count"], 2, "both requests queued: {body}");
    assert_eq!(
        stats["compute_infer"]["count"], 2,
        "both requests reached the worker: {body}"
    );
    assert!(
        row["execution_count"].as_u64().unwrap() >= 1,
        "at least one batch executed: {body}"
    );
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let last = row["last_inference"].as_u64().unwrap();
    assert!(
        last > 0 && last <= now_ms && now_ms - last < 300_000,
        "last_inference must be a recent epoch-ms timestamp, got {last}"
    );

    // The versioned path reports the same single row.
    let (status, body) = get_json(&base, "/v2/models/stats_traffic/versions/1/stats").await;
    assert_eq!(status, 200);
    let vrows = body["model_stats"].as_array().unwrap();
    assert_eq!(vrows.len(), 1);
    assert_eq!(vrows[0]["inference_count"], 2);

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn stats_unknown_model_and_version_return_404() {
    let (server, base, repo) = boot("stats_known", &["1"]).await;

    // Unknown model, unversioned: the facts layer yields an empty list and
    // the handler must map it to 404, not a successful empty envelope.
    let (status, body) = get_json(&base, "/v2/models/stats_ghost/stats").await;
    assert_eq!(status, 404, "unknown model must 404: {body}");
    assert!(body["error"].is_object(), "standard error body: {body}");

    // Known model, unknown version.
    let (status, body) = get_json(&base, "/v2/models/stats_known/versions/9/stats").await;
    assert_eq!(status, 404, "unknown version must 404: {body}");
    assert!(body["error"].is_object(), "standard error body: {body}");

    // Unknown model, versioned form.
    let (status, body) = get_json(&base, "/v2/models/stats_ghost/versions/1/stats").await;
    assert_eq!(status, 404, "unknown model (versioned) must 404: {body}");

    drop(server);
    assert_no_repo_processes(&repo).await;
}
