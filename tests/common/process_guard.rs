//! Server process guard shared by the worker e2e targets: graceful core
//! shutdown on drop with a forced process-group fallback, plus repo-scoped
//! cleanup for workers that detached from the core's process group.

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::Duration;
use tokio::time::sleep;

/// Owns the spawned core process and the unique per-test model repository.
/// Dropping the guard stops the core and force-kills any surviving process
/// that still references the repository.
pub struct TestServer {
    child: Option<Child>,
    repo: PathBuf,
}

impl TestServer {
    pub fn new(child: Child, repo: PathBuf) -> Self {
        Self {
            child: Some(child),
            repo,
        }
    }

    /// Bounded wait for the core to exit on its own, for startup-failure
    /// tests. Returns `None` when the process is still running at the
    /// deadline; repository-scoped cleanup runs on Drop either way. Used only
    /// by the dynamic-ports target, so sibling targets compiling this shared
    /// module see it as dead code.
    #[allow(dead_code)]
    pub async fn wait_for_exit(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        let child = self.child.as_mut()?;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    // Do not let Drop signal the reaped PID: the OS may
                    // already have recycled it for an unrelated process.
                    self.child.take();
                    return Some(status);
                }
                Ok(None) if tokio::time::Instant::now() < deadline => {
                    sleep(Duration::from_millis(50)).await;
                }
                _ => return None,
            }
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            stop_server(child, &self.repo);
        } else {
            // A startup-failure test may already have reaped the core. Its
            // detached workers still need repository-scoped cleanup.
            kill_repo_processes(&self.repo);
        }
    }
}

fn stop_server(mut child: Child, repo: &Path) {
    let pid = child.id() as i32;
    // Give the supervisor a bounded window to stop workers that may have
    // detached from the core's process group before forcing core teardown;
    // killing the core group alone cannot reach them.
    let _ = unsafe { libc::kill(pid, libc::SIGTERM) };
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => {
                let _ = unsafe { libc::kill(-pid, libc::SIGKILL) };
                let _ = child.wait();
                break;
            }
        }
    }
    // Detached workers survive the core group; the unique per-test repository
    // is the final ownership key for cleaning up any survivors.
    kill_repo_processes(repo);
}

fn kill_repo_processes(repo: &Path) {
    let repo = repo.to_string_lossy();
    let output = Command::new("ps")
        .args(["-axo", "pid=,args="])
        .output()
        .expect("list processes");
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        if !line.contains(repo.as_ref()) {
            continue;
        }
        if let Some(pid) = line
            .split_whitespace()
            .next()
            .and_then(|pid| pid.parse::<i32>().ok())
        {
            let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
}

fn repo_processes(repo: &Path) -> Vec<String> {
    let repo = repo.to_string_lossy();
    let output = Command::new("ps")
        .args(["-axo", "args="])
        .output()
        .expect("list processes");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|line| line.contains(repo.as_ref()))
        .map(str::to_owned)
        .collect()
}

/// Poll until no process references `repo`, panicking with the survivors as
/// diagnostics after a bounded wait.
pub async fn assert_no_repo_processes(repo: &Path) {
    for _ in 0..100 {
        if repo_processes(repo).is_empty() {
            return;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "server processes still reference {}: {:?}",
        repo.display(),
        repo_processes(repo)
    );
}
