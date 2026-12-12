// Test code may use unwrap/expect freely; SIGKILL is Unix-only.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Real-server crash-respawn end-to-end test.
//!
//! Boots the core against the reference Rust echo worker with default
//! supervision settings, kills the worker process with SIGKILL (no shutdown
//! signal), and asserts the full recovery contract:
//!
//! 1. readiness flips away from Ready promptly (the crash handler reconciles
//!    status immediately instead of waiting for the periodic coordinator);
//! 2. the default crash-restart policy spawns a replacement automatically;
//! 3. the version returns Ready and a fresh inference succeeds, served by a
//!    different process id than the one that was killed.
//!
//! Isolation follows the shared e2e harness: OS-assigned ports via
//! `LITESERVER_BOUND_FILE`, a UUID temp repository, and cleanup by spawned
//! pid/repository rather than fixed ports or process-name kills.

#![cfg(unix)]

mod common;

use common::process_guard::assert_no_repo_processes;
use common::server_harness::{
    executable_path, project_root, target_dir, RunningServer, ServerConfig, TestDir,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// `cargo test` builds the workspace default members, including the reference
/// backend. Locate it next to the core binary, building it on demand for
/// package-scoped runs. Memoized per process; Cargo's target lock serializes
/// concurrent builds across test binaries.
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

/// Minimal repository using the default crash-restart configuration. Nothing
/// here tunes supervision: the test proves the shipped defaults recover.
fn unique_repo(dir: &Path, model: &str) -> PathBuf {
    let repo = dir.join("repo");
    let version_dir = repo.join(model).join("1");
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
    let destination = version_dir.join("bin").join(model);
    std::fs::copy(echo_worker_bin(), &destination).unwrap();
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
    repo.canonicalize().unwrap_or(repo)
}

/// Boot the core on a fresh repository, load the model, and wait for Ready.
async fn boot(model: &str) -> (RunningServer, String, PathBuf) {
    let dir = TestDir::new();
    let repo = unique_repo(dir.path(), model);
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();

    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/v2/repository/models/{model}/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    server.wait_model_ready(model).await;
    (server, base, repo)
}

/// The echo worker's process identity. A short client timeout keeps the
/// Degraded window (503) from stalling the poll.
async fn try_worker_pid(client: &reqwest::Client, base: &str, model: &str) -> Option<u32> {
    let response = client
        .get(format!("{base}/v2/models/{model}/echo/predicts"))
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let body: Value = response.json().await.ok()?;
    body["pid"].as_u64().and_then(|pid| u32::try_from(pid).ok())
}

async fn worker_pid(client: &reqwest::Client, base: &str, model: &str) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(pid) = try_worker_pid(client, base, model).await {
            return pid;
        }
        assert!(
            Instant::now() < deadline,
            "worker pid route never became available"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

async fn infer(client: &reqwest::Client, base: &str, model: &str, input: i64) -> Value {
    let response = client
        .post(format!("{base}/v2/models/{model}/infer"))
        .json(&json!({"input": input}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(response.status(), 200, "infer failed");
    response.json().await.unwrap()
}

#[tokio::test]
async fn crashed_worker_is_replaced_and_serves_again() {
    const MODEL: &str = "crash_respawn";
    let (server, base, repo) = boot(MODEL).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    // The model serves before the kill, and the worker reports its pid.
    assert_eq!(
        infer(&client, &base, MODEL, 21).await,
        json!({"output": 42})
    );
    let killed_pid = worker_pid(&client, &base, MODEL).await;

    // Crash the worker: SIGKILL, no shutdown signal, no supervisor teardown.
    let rc = unsafe { libc::kill(killed_pid as i32, libc::SIGKILL) };
    assert_eq!(rc, 0, "failed to SIGKILL worker pid {killed_pid}");

    // 1. Readiness must flip promptly. Crash detection marks the slot dead
    //    and reconciles the version status immediately, before the delayed
    //    restart window opens.
    let readyz_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let resp = client
            .get(format!("{base}/readyz"))
            .send()
            .await
            .expect("readyz request");
        if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            break;
        }
        assert!(
            Instant::now() < readyz_deadline,
            "readyz stayed ready after the worker was killed (status {})",
            resp.status()
        );
        sleep(Duration::from_millis(25)).await;
    }

    // 2. The default crash-restart policy spawns a replacement without any
    //    operator action. Wait for the version to become Ready again.
    assert!(
        server
            .wait_model_ready_timeout(MODEL, Duration::from_secs(60))
            .await,
        "model did not recover to Ready after the crash\n--- log tail ---\n{}",
        server.log_tail(80)
    );

    // 3. A new process is serving and inference works end to end.
    let replacement_pid = worker_pid(&client, &base, MODEL).await;
    assert_ne!(
        replacement_pid, killed_pid,
        "the killed worker must be replaced by a different process"
    );
    assert_eq!(
        infer(&client, &base, MODEL, 5).await,
        json!({"output": 10}),
        "the replacement worker must serve inference"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}
