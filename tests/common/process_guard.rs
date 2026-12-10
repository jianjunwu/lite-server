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

    /// Non-blocking check for child exit. Reaps the process on exit so Drop
    /// never signals a recycled PID.
    #[allow(dead_code)]
    pub fn try_wait(&mut self) -> Option<std::process::ExitStatus> {
        match self.child.as_mut()?.try_wait() {
            Ok(Some(status)) => {
                self.child.take();
                Some(status)
            }
            _ => None,
        }
    }

    /// Bounded wait for the core to exit on its own, for startup-failure
    /// tests. Returns `None` when the process is still running at the
    /// deadline; repository-scoped cleanup runs on Drop either way.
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

    /// Forcibly terminate the core (SIGKILL on Unix, TerminateProcess on
    /// Windows) and reap it, simulating a crash: no shutdown signal, no
    /// supervisor teardown. The workers' own parent-death supervision is then
    /// the only thing that can reap them — which is exactly what a crash test
    /// asserts. Drop will not signal the reaped pid afterwards; its
    /// repository-scoped sweep stays as the backstop cleanup. Used only by
    /// the smoke target, so sibling targets compiling this shared module see
    /// it as dead code.
    #[allow(dead_code)]
    pub fn force_kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Stop the core and sweep repo-scoped workers now instead of waiting
    /// for Drop, so a restart test can reuse the same repository.
    #[allow(dead_code)]
    pub fn stop(&mut self) {
        if let Some(child) = self.child.take() {
            stop_server(child, &self.repo);
        } else {
            // A startup-failure test may already have reaped the core. Its
            // detached workers still need repository-scoped cleanup.
            kill_repo_processes(&self.repo);
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(unix)]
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

/// Windows has no SIGTERM deliverable to a console-less child, so the
/// graceful window the Unix path gives the supervisor does not exist here:
/// termination is TerminateProcess via `Child::kill`. Tests that need
/// graceful worker teardown exercise it over HTTP (model unload) before the
/// guard drops; the repository sweep below remains the backstop.
#[cfg(windows)]
fn stop_server(mut child: Child, repo: &Path) {
    let _ = child.kill();
    let _ = child.wait();
    kill_repo_processes(repo);
}

#[cfg(unix)]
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

#[cfg(windows)]
fn kill_repo_processes(repo: &Path) {
    for line in repo_processes(repo) {
        if let Some(pid) = line.split_whitespace().next() {
            // /T reaches worker descendants, /F forces the kill.
            let _ = Command::new("taskkill")
                .args(["/PID", pid, "/T", "/F"])
                .output();
        }
    }
}

/// Command lines of live processes that reference `repo`, one entry per
/// process. The unique per-test repository path is the ownership key: only
/// the core (via `--model-repo`) and its workers (via executable and config
/// paths inside the repo) can match.
#[cfg(unix)]
#[allow(dead_code)]
pub fn repo_processes(repo: &Path) -> Vec<String> {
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

/// Windows equivalent of the `ps` scan: Win32_Process command lines. The
/// querying PowerShell's own command line contains the repo string, so it
/// excludes itself by pid.
#[cfg(windows)]
#[allow(dead_code)]
pub fn repo_processes(repo: &Path) -> Vec<String> {
    let repo = repo.to_string_lossy();
    let repo = repo.strip_prefix(r"\\?\").unwrap_or(&repo);
    let repo_literal = repo.replace('\'', "''");
    let script = format!(
        "Get-CimInstance Win32_Process | \
         Where-Object {{ $_.CommandLine -and $_.CommandLine.Replace('\\?\', '').Contains('{repo_literal}') \
         -and $_.ProcessId -ne $PID }} | \
         ForEach-Object {{ \"$($_.ProcessId) $($_.CommandLine)\" }}"
    );
    let output = Command::new("powershell")
        .args(["-NoProfile", "-Command", &script])
        .output()
        .expect("list processes");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Poll until no process references `repo`, panicking with the survivors as
/// diagnostics after a bounded wait.
#[allow(dead_code)]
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
