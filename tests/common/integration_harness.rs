//! Server and worker-lifecycle helpers for `tests/integration_test.rs`.
//! Every boot uses an OS-assigned HTTP port (plus port-0 or disabled gRPC and
//! metrics listeners) and a UUID repository, so callers never share mutable
//! registry or worker state.

// Each integration test target compiles this module separately and uses only
// the subset of the harness API it needs.
#![allow(dead_code)]

use crate::common::server_harness::{RunningServer, ServerConfig, TestDir};
use crate::integration_models::{write_core_models, write_stream_models};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::sleep;

/// Boot a dedicated server with the full core fixture set written into its
/// own UUID repository and `models` preloaded during startup.
pub async fn boot_core_server(models: &[&str]) -> RunningServer {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    boot_repo_server(dir, models).await
}

/// Boot a dedicated server over an already-populated `dir/repo`, waiting for
/// the announced listeners, health, and each requested model.
pub async fn boot_repo_server(dir: TestDir, models: &[&str]) -> RunningServer {
    let repo = dir.join("repo");
    let server = ServerConfig::new(&repo)
        .threads(2)
        .load_models(models)
        .start_in(dir)
        .await;
    server.wait_models_ready(models).await;
    server
}

/// Boot a dedicated metrics-enabled server with the streaming/recycle
/// fixtures and `models` preloaded.
pub async fn boot_stream_server(models: &[&str]) -> RunningServer {
    let dir = TestDir::with_label("stream");
    let repo = dir.join("repo");
    write_stream_models(&repo);
    let server = ServerConfig::new(&repo)
        .metrics(true)
        .threads(2)
        .load_models(models)
        .start_in(dir)
        .await;
    server.wait_models_ready(models).await;
    server
}

/// Shared empty-repository server for callers that only read static server
/// metadata, health/error envelopes, or compare zero-model probes. The core
/// self-terminates through `LITESERVER_DIE_WITH_PARENT` if the test process
/// exits before the static cell drops.
pub async fn shared_readonly_server() -> &'static RunningServer {
    static SHARED: OnceCell<RunningServer> = OnceCell::const_new();
    SHARED
        .get_or_init(|| async {
            let dir = TestDir::with_label("shared");
            let repo = dir.join("repo");
            std::fs::create_dir(&repo).unwrap();
            ServerConfig::new(&repo)
                .threads(2)
                .health_timeout(Duration::from_secs(90))
                .start_in(dir)
                .await
        })
        .await
}

/// Short per-test Unix socket path inside `dir`, staying well under the
/// platform `sun_path` limit.
pub fn unique_uds_path(dir: &TestDir, label: &str) -> PathBuf {
    let short: String = label
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .take(12)
        .collect();
    dir.join(format!("{short}.sock"))
}

/// Find a live Python worker for `model` belonging to `repo`. Matching both
/// the repository path and `--model-name` never touches a sibling test's
/// worker that happens to use the same model name.
#[cfg(unix)]
pub fn repo_worker_pid(repo: &Path, model: &str) -> Option<i32> {
    let repo = repo.to_string_lossy();
    let model_flag = format!("--model-name {model}");
    let output = std::process::Command::new("ps")
        .args(["-ww", "-axo", "pid=,args="])
        .output()
        .expect("list processes");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let line = line.trim_start();
            let (pid, args) = line.split_once(char::is_whitespace)?;
            (args.contains(repo.as_ref()) && args.contains(&model_flag))
                .then(|| pid.parse::<i32>().ok())
                .flatten()
        })
        .next()
}

/// Poll until `repo`'s worker for `model` appears.
#[cfg(unix)]
pub async fn wait_for_repo_worker_pid(repo: &Path, model: &str, timeout: Duration) -> Option<i32> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(pid) = repo_worker_pid(repo, model) {
            return Some(pid);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// SIGKILL only `repo`'s worker for `model`, returning its pid.
#[cfg(unix)]
pub fn kill_repo_worker(repo: &Path, model: &str) -> i32 {
    let pid = repo_worker_pid(repo, model)
        .unwrap_or_else(|| panic!("worker {model} for {} not found", repo.display()));
    let killed = unsafe { libc::kill(pid, libc::SIGKILL) } == 0;
    assert!(killed, "must SIGKILL worker {model} (pid {pid})");
    pid
}

#[cfg(unix)]
pub fn send_signal(server: &RunningServer, signal: libc::c_int) {
    let rc = unsafe { libc::kill(server.pid() as i32, signal) };
    assert_eq!(rc, 0, "failed to send signal {signal} to {}", server.pid());
}

#[cfg(unix)]
pub async fn wait_for_pid_gone(pid: i32, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if unsafe { libc::kill(pid, 0) } != 0 {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// POST an SSE request over a Unix socket via curl (reqwest has no UDS
/// client). Returns a task collecting the full body plus a receiver that
/// fires when the first `data:` chunk arrives.
#[cfg(unix)]
pub fn uds_sse_post(
    sock: &Path,
    uri: &str,
    body: &str,
) -> (
    tokio::task::JoinHandle<String>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let mut child = tokio::process::Command::new("curl")
        .args([
            "--unix-socket",
            &sock.to_string_lossy(),
            "-N",
            "-s",
            "-X",
            "POST",
            "-H",
            "content-type: application/json",
            "-d",
            body,
            &format!("http://localhost{uri}"),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("curl must spawn");
    let stdout = child.stdout.take().unwrap();
    let (first_tx, first_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut out = String::new();
        let mut lines = BufReader::new(stdout).lines();
        let mut first_tx = Some(first_tx);
        while let Ok(Some(line)) = lines.next_line().await {
            out.push_str(&line);
            out.push('\n');
            if line.starts_with("data:") {
                if let Some(tx) = first_tx.take() {
                    let _ = tx.send(());
                }
            }
        }
        let _ = child.wait().await;
        out
    });
    (handle, first_rx)
}
