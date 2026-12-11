// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Cross-platform smoke e2e for the real core plus the real Rust worker.
//!
//! Unlike the Unix-only `rust_worker_e2e` suite, this target compiles and
//! runs on every desktop platform: on Windows the core binds the worker IPC
//! as an OS-assigned localhost TCP endpoint (there is no ipc transport), so
//! no worker port is fixed or reserved by the test. The flow is deliberately
//! minimal: build a `backend: rust` model repository around the echo-worker
//! reference binary, boot `lite-server-core`, wait for readiness, run one
//! unary inference, then exercise graceful stop — and, in a second case, a
//! core crash to prove the worker's parent-death supervision reaps it.

mod common;

use common::process_guard::{assert_no_repo_processes, repo_processes};
use common::server_harness::{
    executable_path, project_root, target_dir, RunningServer, ServerConfig, TestDir,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::time::sleep;

/// `cargo test` builds the workspace default members, including the reference
/// backend. Locate it next to the core binary, building it on demand for
/// package-scoped runs (`cargo test -p lite-server`, cargo-mutants). Memoized
/// per process; Cargo's target lock serializes concurrent builds across
/// test binaries.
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

/// Default worker executable name derived from the model directory.
fn worker_exe_name(model: &str) -> String {
    format!("{model}{}", std::env::consts::EXE_SUFFIX)
}

/// Minimal unique repository using only `backend: rust` and the default path.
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
    let destination = version_dir.join("bin").join(worker_exe_name(model));
    std::fs::copy(echo_worker_bin(), &destination).unwrap();
    // Windows has no execute bit; PATHEXT/extension is the runnable gate.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&destination, permissions).unwrap();
    }
    repo.canonicalize().unwrap_or(repo)
}

/// Boot the core on a fresh repository, load the model, and wait for
/// readiness.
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

/// Worker processes carry --model-name; the core only carries --model-repo.
fn worker_processes(repo: &Path) -> Vec<String> {
    repo_processes(repo)
        .into_iter()
        .filter(|line| line.contains("--model-name"))
        .collect()
}

#[tokio::test]
async fn rust_worker_smoke_unary_infer_then_graceful_stop() {
    let (server, base, repo) = boot("smoke_echo").await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{base}/v2/models/smoke_echo/infer"))
        .json(&json!({"input": 21}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, json!({"output": 42}));

    // Graceful stop over HTTP: unload asks the supervisor to stop the worker
    // (ZMQ stop → backend teardown → reap), on every platform and regardless
    // of how the worker IPC transport is bound.
    let resp = client
        .post(format!(
            "{base}/v2/repository/models/smoke_echo/versions/1/unload"
        ))
        .send()
        .await
        .expect("unload request");
    assert_eq!(resp.status(), 200, "unload failed: {:?}", resp.text().await);

    // The worker process must exit as a result of the unload, not of any
    // later core teardown.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let survivors = worker_processes(&repo);
        if survivors.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker survived graceful unload: {survivors:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // Dropping the guard stops the core (SIGTERM with a forced fallback on
    // Unix, TerminateProcess on Windows); nothing may reference the repo.
    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn rust_worker_smoke_core_kill_reaps_worker_via_parent_watchpoint() {
    let (mut server, base, repo) = boot("smoke_crash").await;
    let client = reqwest::Client::new();

    // Confirm the worker is serving before the crash.
    let resp = client
        .post(format!("{base}/v2/models/smoke_crash/infer"))
        .json(&json!({"input": 5}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.json::<Value>().await.unwrap(), json!({"output": 10}));
    assert!(
        !worker_processes(&repo).is_empty(),
        "worker process must be observable before the kill"
    );

    // Crash the core: no shutdown signal, no supervisor teardown. The
    // worker's parent-death watchpoint (ppid poll on Unix, a waitable parent
    // handle plus the kill-on-close Job Object on Windows) is then the only
    // reaper.
    server.guard_mut().force_kill();

    // The assertion is the worker's disappearance, polled to a deadline —
    // not a fixed sleep.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let survivors = repo_processes(&repo);
        if survivors.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker outlived the killed core: {survivors:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }

    drop(server);
}
