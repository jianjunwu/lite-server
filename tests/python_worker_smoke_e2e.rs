// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Cross-platform smoke e2e for the real core plus a real Python worker.
//!
//! The Rust-worker smoke suite already proves that a killed core reaps its
//! worker. This target covers the Python path: a worker process must not
//! outlive a forcefully killed core. On Unix the Python worker's OS-thread
//! parent watchpoint (`os.getppid()` poll) is the reaper; on Windows the core
//! assigns each worker to a kill-on-close Job Object, so the same outcome is
//! enforced by the OS when the core's handles close.

mod common;

use common::process_guard::{assert_no_repo_processes, repo_processes};
use common::server_harness::{RunningServer, ServerConfig, TestDir};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::sleep;

const MODEL: &str = "py_smoke";

/// Minimal Python model repository under a per-test UUID directory.
fn unique_repo(dir: &Path) -> PathBuf {
    let repo = dir.join("repo");
    let version = repo.join(MODEL).join("1");
    std::fs::create_dir_all(&version).unwrap();
    std::fs::write(
        version.join("model.py"),
        r#"from lite_server import LitAPI


class SmokeAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x + 1}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        version.join("config.yaml"),
        "max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: false\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n",
    )
    .unwrap();
    repo.canonicalize().unwrap_or(repo)
}

/// Boot the core, load the model, and wait until it accepts traffic.
async fn boot() -> (RunningServer, String, PathBuf) {
    let dir = TestDir::new();
    let repo = unique_repo(dir.path());
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();

    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/v2/repository/models/{MODEL}/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    server.wait_model_ready(MODEL).await;
    (server, base, repo)
}

/// Worker processes carry `--worker-id`; the core only carries `--config`.
fn worker_processes(repo: &Path) -> Vec<String> {
    repo_processes(repo)
        .into_iter()
        .filter(|line| line.contains("--worker-id"))
        .collect()
}

#[tokio::test]
async fn python_worker_smoke_core_kill_reaps_worker_via_parent_watchpoint() {
    let (mut server, base, repo) = boot().await;
    let client = reqwest::Client::new();

    // The worker must be live and serving before the crash.
    let resp = client
        .post(format!("{base}/v2/models/{MODEL}/infer"))
        .json(&json!({"input": 41}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.json::<Value>().await.unwrap(), json!({"output": 42}));

    let workers = worker_processes(&repo);
    assert!(
        !workers.is_empty(),
        "python worker must be observable before the kill: {:?}",
        repo_processes(&repo)
    );

    // Kill only the core process: no stop frame, no supervisor teardown. The
    // worker's own parent-death supervision is then the only reaper (on
    // Unix; on Windows the Job Object's kill-on-close covers it).
    server.guard_mut().force_kill();

    // The assertion is the worker's disappearance, polled to a deadline —
    // never a fixed sleep. The watchpoint ticks at 1 Hz.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let survivors = repo_processes(&repo);
        if survivors.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "python worker outlived the killed core: {survivors:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}
