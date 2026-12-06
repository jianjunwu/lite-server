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

use common::process_guard::{assert_no_repo_processes, repo_processes, TestServer};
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
/// backend. Locate it next to the core binary.
fn echo_worker_bin() -> PathBuf {
    let candidate = cargo_target_dir()
        .join("debug")
        .join(format!("echo-worker{}", std::env::consts::EXE_SUFFIX));
    if !candidate.is_file() {
        // Package-scoped runs build only this package's targets, so the
        // sibling reference backend is missing; build it on demand. Nested
        // cargo is safe here: the outer cargo is executing tests, not holding
        // the target lock (same pattern as trybuild).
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

/// Port block 21200-21299 (rust_worker_e2e owns 20300-20399,
/// id_validation_e2e owns 21000-21099).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(21200);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(
        p < 21300,
        "rust worker smoke port range 21200-21299 exhausted"
    );
    p
}

/// The worker executable file name as declared in `backend_executable`:
/// Windows resolves the path verbatim (no PATHEXT lookup on an explicit
/// relative path), so the config must spell the `.exe` suffix.
fn worker_exe_name() -> String {
    format!("echo-worker{}", std::env::consts::EXE_SUFFIX)
}

/// Minimal unique repository: one `backend: rust` model version whose
/// executable is a copy of the echo-worker reference binary.
fn unique_repo(model: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo = std::env::temp_dir().join(format!(
        "lite-server-rust-worker-smoke-{}-{nanos}",
        std::process::id()
    ));
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(version_dir.join("bin")).unwrap();
    std::fs::write(version_dir.join("worker.toml"), "name = \"echo\"\n").unwrap();
    let config = format!(
        "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/{}\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: false\n",
        worker_exe_name()
    );
    std::fs::write(version_dir.join("config.yaml"), config).unwrap();
    let destination = version_dir.join("bin").join(worker_exe_name());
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
    // Keep the core in its own group so the forced-teardown fallback cannot
    // signal the test runner. Normal teardown still goes through the
    // supervisor. Windows has no process groups to detach from.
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

async fn wait_model_ready(base: &str, model: &str) {
    let client = reqwest::Client::new();
    let url = format!("{base}/v2/models/{model}/ready");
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
    panic!("model {model} did not become ready");
}

/// Boot the core on a fresh repository, load the model, and wait for
/// readiness.
async fn boot(model: &str) -> (TestServer, String, PathBuf) {
    let port = next_test_port();
    let repo = unique_repo(model);
    let server = start_server(port, &repo);
    wait_for_server(port).await;
    let base = format!("http://127.0.0.1:{port}");

    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/v2/repository/models/{model}/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    wait_model_ready(&base, model).await;
    (server, base, repo)
}

/// Worker processes are the repo-referencing processes whose command line
/// names the worker binary; the core itself only carries `--model-repo`.
fn worker_processes(repo: &Path) -> Vec<String> {
    repo_processes(repo)
        .into_iter()
        .filter(|line| line.contains("echo-worker"))
        .collect()
}

#[tokio::test]
#[serial]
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
#[serial]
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
    server.force_kill();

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
