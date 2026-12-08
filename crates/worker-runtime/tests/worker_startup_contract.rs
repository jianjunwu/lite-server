// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Worker startup/lifecycle contract: real echo-worker subprocesses.
//!
//! Covers the three startup behaviors that must hold before the ready
//! handshake is trustworthy: a structured error handshake on setup failure,
//! fd-1 protection during setup, and the parent-death watchpoint. Each test
//! spawns the real binary and drives it through pipes and signals — no
//! sleep-only assertions; every wait is bounded and event-driven.
//!
//! Endpoints are ipc sockets on Unix and OS-assigned localhost TCP ports on
//! Windows (libzmq has no ipc transport there); see `tests/common`. The
//! parent-death tests run the worker under a launcher — a re-invoked copy of
//! this test binary — so the worker's parent can be killed on any platform
//! without killing the test runner.

mod common;

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use common::{bind_pair, remove_ipc, temp_file, worker_binary};

fn base_command(endpoint: &str) -> Command {
    let mut command = Command::new(worker_binary());
    command.args([
        "--model-name",
        "echo",
        "--version",
        "1",
        "--worker-id",
        "0",
        "--endpoint",
        endpoint,
        "--log-level",
        "debug",
    ]);
    command
}

trait WaitTimeout {
    fn wait_timeout(&mut self, timeout: Duration) -> std::io::Result<std::process::ExitStatus>;
}

impl WaitTimeout for Child {
    fn wait_timeout(&mut self, timeout: Duration) -> std::io::Result<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "worker did not exit",
                ));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Read the first stdout line of a child with a bounded wait.
fn first_line(stdout: ChildStdout, timeout: Duration) -> String {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let read = BufReader::new(stdout).read_line(&mut line);
        let _ = tx.send(read.map(|_| line));
    });
    rx.recv_timeout(timeout)
        .expect("worker stdout line must arrive")
        .expect("read worker stdout line")
}

// ===== setup failure: structured error handshake =====

#[test]
fn setup_failure_emits_structured_error_handshake() {
    let context = zmq::Context::new();
    let pair = bind_pair(&context, "startup");

    let mut child = base_command(&pair.endpoint)
        .env("ECHO_SETUP_FAIL", "model weights missing")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn echo-worker");
    let stdout = child.stdout.take().expect("worker stdout");

    let line = first_line(stdout, Duration::from_secs(15));
    let handshake: serde_json::Value =
        serde_json::from_str(line.trim()).expect("error handshake is one JSON line");
    assert_eq!(handshake["protocol_version"], 2);
    assert_eq!(handshake["backend_kind"], "rust");
    assert_eq!(handshake["status"], "error");
    assert_eq!(handshake["worker_id"], 0);
    let message = handshake["message"]
        .as_str()
        .expect("error handshake carries a message");
    assert!(
        message.contains("model weights missing"),
        "message must name the setup cause, got: {message}"
    );

    let status = child
        .wait_timeout(Duration::from_secs(10))
        .expect("worker must exit after a setup failure");
    assert!(
        !status.success(),
        "a setup failure must exit nonzero, got {status:?}"
    );

    remove_ipc(pair.ipc_path);
}

// ===== setup stdout protection =====

#[test]
fn setup_fd1_writes_do_not_corrupt_ready_handshake() {
    let context = zmq::Context::new();
    let pair = bind_pair(&context, "startup");

    let noise = "CANN runtime init log line";
    let mut child = base_command(&pair.endpoint)
        .env("ECHO_SETUP_FD1_NOISE", noise)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn echo-worker");
    let stdout = child.stdout.take().expect("worker stdout");
    let stderr = child.stderr.take().expect("worker stderr");

    // Drain stderr concurrently so the pipe never fills while we assert.
    let (stderr_tx, stderr_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = String::new();
        let _ = BufReader::new(stderr).read_to_string(&mut buf);
        let _ = stderr_tx.send(buf);
    });

    // The first stdout line must be the clean ready handshake, not the noise.
    let line = first_line(stdout, Duration::from_secs(15));
    let handshake: serde_json::Value = serde_json::from_str(line.trim())
        .expect("fd-1 noise during setup must not corrupt the ready handshake");
    assert_eq!(handshake["status"], "ready");
    assert_eq!(handshake["backend_kind"], "rust");

    // Stop the worker and confirm the noise was redirected to stderr (not lost).
    send_stop(&pair.socket);
    let status = child
        .wait_timeout(Duration::from_secs(10))
        .expect("worker must stop cleanly");
    assert!(status.success(), "worker must stop cleanly, got {status:?}");
    let stderr = stderr_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("stderr drain");
    assert!(
        stderr.contains(noise),
        "fd-1 setup noise must be redirected to stderr, stderr was: {stderr:?}"
    );

    remove_ipc(pair.ipc_path);
}

fn send_stop(socket: &zmq::Socket) {
    use prost::Message;
    let request = worker_runtime::pb::liteserver::Request {
        uid: "stop".to_string(),
        meta: None,
        payload: Some(worker_runtime::pb::liteserver::request::Payload::Stop(
            worker_runtime::pb::liteserver::StopRequest {},
        )),
    };
    socket
        .send(request.encode_to_vec(), 0)
        .expect("send stop frame");
}

// ===== model config loading: structured error handshake =====

/// Spawn the worker with `--config` and assert the launch fails with one
/// structured error handshake naming `expect_in_message`, then exits nonzero.
fn assert_config_launch_fails(config_path: &Path, expect_in_message: &str) {
    let context = zmq::Context::new();
    let pair = bind_pair(&context, "startup");

    let mut child = base_command(&pair.endpoint)
        .args(["--config", &config_path.to_string_lossy()])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn echo-worker");
    let stdout = child.stdout.take().expect("worker stdout");

    let line = first_line(stdout, Duration::from_secs(15));
    let handshake: serde_json::Value =
        serde_json::from_str(line.trim()).expect("error handshake is one JSON line");
    assert_eq!(handshake["protocol_version"], 2);
    assert_eq!(handshake["status"], "error");
    let message = handshake["message"]
        .as_str()
        .expect("error handshake carries a message");
    assert!(
        message.contains(expect_in_message),
        "message must name the config cause ({expect_in_message}), got: {message}"
    );

    let status = child
        .wait_timeout(Duration::from_secs(10))
        .expect("worker must exit after a config failure");
    assert!(
        !status.success(),
        "a config failure must exit nonzero, got {status:?}"
    );
    remove_ipc(pair.ipc_path);
}

#[test]
fn missing_config_file_fails_with_structured_error_handshake() {
    let path = temp_file("missing-config.yaml");
    let _ = std::fs::remove_file(&path);
    assert_config_launch_fails(&path, "read model config");
}

#[test]
fn invalid_config_yaml_fails_with_structured_error_handshake() {
    let path = temp_file("invalid-config.yaml");
    std::fs::write(&path, "custom: [unclosed\n  : : :\n").expect("write invalid config");
    assert_config_launch_fails(&path, "parse model config");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn non_mapping_config_fails_with_structured_error_handshake() {
    let path = temp_file("sequence-config.yaml");
    std::fs::write(&path, "- a\n- b\n").expect("write sequence config");
    assert_config_launch_fails(&path, "must be a YAML mapping");
    let _ = std::fs::remove_file(&path);
}

// ===== parent-death watchpoint =====

/// Env vars consumed by `launcher_harness_entry` when the test binary is
/// re-invoked as the worker's launcher.
const LAUNCHER_FLAG: &str = "WORKER_STARTUP_LAUNCHER";
const LAUNCHER_ENDPOINT: &str = "WORKER_STARTUP_LAUNCHER_ENDPOINT";
const LAUNCHER_PIDFILE: &str = "WORKER_STARTUP_LAUNCHER_PIDFILE";

/// Message from the pipe-reader thread that owns a launched worker's stdout.
#[derive(Debug)]
enum ReaderMsg {
    /// One stdout line: a worker handshake or launcher harness chatter.
    Line(String),
    /// stdout reached EOF: the launcher and the worker both exited.
    Eof,
}

/// Parse a worker handshake line. The launcher is a re-invoked test binary
/// and prints its own progress lines, so handshake consumers must skip
/// anything that is not a JSON object with a `status` field.
fn parse_handshake(line: &str) -> Option<serde_json::Value> {
    let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
    value.get("status").is_some().then_some(value)
}

/// A worker spawned under a launcher process so the test can kill the
/// worker's parent without killing the test process. Drop reaps both.
struct LaunchedWorker {
    launcher: Child,
    stdout_rx: mpsc::Receiver<ReaderMsg>,
    worker_pid: Option<i32>,
    pidfile: PathBuf,
    ipc_path: Option<PathBuf>,
}

impl LaunchedWorker {
    fn spawn(endpoint: &str, ipc_path: Option<&Path>, envs: &[(&str, &str)]) -> Self {
        let pidfile = temp_file("pid");
        let _ = std::fs::remove_file(&pidfile);
        // The launcher (a re-invoked copy of this test binary running only
        // `launcher_harness_entry`) spawns the worker, records its pid, and
        // waits. Killing it orphans the worker: on Unix the worker is
        // reparented (ppid mismatch), on Windows the parent's process handle
        // is signaled — the two parent identities the watchpoint detects.
        // Echo-hook env vars (e.g. ECHO_SETUP_BLOCK_FILE) propagate through
        // the launcher's environment to the worker.
        let mut command = Command::new(std::env::current_exe().expect("test binary path"));
        command
            .args(["--exact", "launcher_harness_entry"])
            .env(LAUNCHER_FLAG, "1")
            .env(LAUNCHER_ENDPOINT, endpoint)
            .env(LAUNCHER_PIDFILE, &pidfile)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        for (key, value) in envs {
            command.env(key, value);
        }
        let mut launcher = command.spawn().expect("spawn launcher process");
        let stdout = launcher.stdout.take().expect("launcher stdout");

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => {
                        let _ = tx.send(ReaderMsg::Eof);
                        break;
                    }
                    Ok(_) => {
                        if tx.send(ReaderMsg::Line(line.clone())).is_err() {
                            return;
                        }
                    }
                }
            }
        });

        Self {
            launcher,
            stdout_rx: rx,
            worker_pid: None,
            pidfile,
            ipc_path: ipc_path.map(Path::to_path_buf),
        }
    }

    /// First stdout line that is a worker handshake, skipping launcher
    /// harness chatter.
    fn handshake_line(&self, timeout: Duration) -> serde_json::Value {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "worker handshake must arrive");
            match self.stdout_rx.recv_timeout(remaining) {
                Ok(ReaderMsg::Line(line)) => {
                    if let Some(handshake) = parse_handshake(&line) {
                        return handshake;
                    }
                }
                Ok(ReaderMsg::Eof) => panic!("worker exited before printing a handshake"),
                Err(_) => panic!("worker handshake must arrive"),
            }
        }
    }

    fn read_worker_pid(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(contents) = std::fs::read_to_string(&self.pidfile) {
                if let Ok(pid) = contents.trim().parse::<i32>() {
                    self.worker_pid = Some(pid);
                    return;
                }
            }
            assert!(
                Instant::now() < deadline,
                "launcher never wrote the pidfile"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Kill the worker's parent (the launcher), orphaning the worker.
    fn kill_parent(&mut self) {
        self.launcher.kill().expect("kill launcher process");
        // `kill` only starts termination; the process object whose signaled
        // state the worker's setup-time check polls becomes signaled when the
        // launcher has actually finished exiting. Reap it so the parent is
        // observably dead before the test releases setup.
        let _ = self.launcher.wait();
    }

    /// Wait until stdout reaches EOF — i.e. the worker (and the launcher
    /// waiting on it) exited. Returns whether a ready handshake was seen
    /// before EOF; None on timeout.
    fn wait_worker_exit(&self, timeout: Duration) -> Option<bool> {
        let deadline = Instant::now() + timeout;
        let mut saw_handshake = false;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match self.stdout_rx.recv_timeout(remaining) {
                Ok(ReaderMsg::Eof) => return Some(saw_handshake),
                Ok(ReaderMsg::Line(line)) => {
                    saw_handshake |= parse_handshake(&line).is_some();
                }
                Err(_) => return None,
            }
        }
    }
}

impl Drop for LaunchedWorker {
    fn drop(&mut self) {
        if let Some(pid) = self.worker_pid {
            kill_pid(pid);
        }
        let _ = self.launcher.kill();
        let _ = self.launcher.wait();
        let _ = std::fs::remove_file(&self.pidfile);
        remove_ipc(self.ipc_path.take());
    }
}

/// Launcher entry point, not a real test: when `LaunchedWorker::spawn`
/// re-invokes this test binary with `WORKER_STARTUP_LAUNCHER` set, this
/// process becomes the worker's parent so the parent-death tests can kill
/// it without killing the test runner. A normal `cargo test` run leaves
/// the variable unset and this returns immediately.
#[test]
fn launcher_harness_entry() {
    if std::env::var_os(LAUNCHER_FLAG).is_none() {
        return;
    }
    let endpoint = std::env::var(LAUNCHER_ENDPOINT).expect("launcher endpoint");
    let pidfile = std::env::var(LAUNCHER_PIDFILE).expect("launcher pidfile");
    // stdout/stderr are inherited so the worker's handshake line reaches the
    // pipe the parent test reads.
    let mut worker = base_command(&endpoint)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("launcher spawns echo-worker");
    std::fs::write(&pidfile, worker.id().to_string()).expect("write worker pidfile");
    let _ = worker.wait();
}

#[cfg(unix)]
fn kill_pid(pid: i32) {
    // SAFETY: SIGKILL on a pid this test spawned; errors (already reaped) are
    // ignored.
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
}

#[cfg(windows)]
fn kill_pid(pid: i32) {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{OpenProcess, TerminateProcess, PROCESS_TERMINATE};
    // SAFETY: the handle is opened for a pid this test spawned and closed
    // exactly once; a null handle (already exited) is ignored.
    unsafe {
        let handle = OpenProcess(PROCESS_TERMINATE, 0, pid as u32);
        if !handle.is_null() {
            let _ = TerminateProcess(handle, 1);
            CloseHandle(handle);
        }
    }
}

#[test]
fn worker_exits_when_parent_dies_after_ready() {
    let context = zmq::Context::new();
    let pair = bind_pair(&context, "startup");

    let mut worker = LaunchedWorker::spawn(&pair.endpoint, pair.ipc_path.as_deref(), &[]);
    let handshake = worker.handshake_line(Duration::from_secs(15));
    assert_eq!(handshake["status"], "ready");
    worker.read_worker_pid();

    // Orphan the worker: its parent (the launcher) dies, so the watchpoint
    // must self-terminate it.
    worker.kill_parent();
    assert!(
        worker.wait_worker_exit(Duration::from_secs(15)).is_some(),
        "worker must exit after its parent dies"
    );
    remove_ipc(pair.ipc_path);
}

#[test]
fn worker_detects_parent_death_during_setup() {
    let context = zmq::Context::new();
    let pair = bind_pair(&context, "startup");

    // Setup blocks on a release file; the ".entered" marker proves setup is in
    // flight (so the parent identity has been captured) before we kill the
    // parent.
    let release = temp_file("release");
    let entered = PathBuf::from(format!("{}.entered", release.display()));
    let _ = std::fs::remove_file(&release);
    let _ = std::fs::remove_file(&entered);
    let release_str = release.display().to_string();

    let mut worker = LaunchedWorker::spawn(
        &pair.endpoint,
        pair.ipc_path.as_deref(),
        &[("ECHO_SETUP_BLOCK_FILE", release_str.as_str())],
    );

    // Wait until setup is in flight, then orphan the worker mid-setup.
    let deadline = Instant::now() + Duration::from_secs(15);
    while !entered.exists() {
        assert!(
            Instant::now() < deadline,
            "worker never entered setup (no .entered marker)"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    worker.read_worker_pid();
    worker.kill_parent();

    // Let setup return; the watchpoint must notice the parent died during
    // setup and exit WITHOUT printing a ready handshake.
    std::fs::write(&release, b"go").expect("write release file");
    let saw_handshake = worker
        .wait_worker_exit(Duration::from_secs(15))
        .expect("worker must exit when the parent died during setup");
    assert!(
        !saw_handshake,
        "an orphaned worker must not print a ready handshake"
    );

    let _ = std::fs::remove_file(&release);
    let _ = std::fs::remove_file(&entered);
    remove_ipc(pair.ipc_path);
}

#[test]
fn worker_survives_while_parent_alive() {
    let context = zmq::Context::new();
    let pair = bind_pair(&context, "startup");
    pair.socket.set_rcvtimeo(10_000).expect("rcv timeout");

    let mut worker = LaunchedWorker::spawn(&pair.endpoint, pair.ipc_path.as_deref(), &[]);
    let handshake = worker.handshake_line(Duration::from_secs(15));
    assert_eq!(handshake["status"], "ready");
    worker.read_worker_pid();

    // Cross several watchpoint ticks with the parent alive: the worker must
    // not self-terminate (no false positive, including when the parent pid
    // would otherwise look like init).
    std::thread::sleep(Duration::from_millis(2500));
    let pid = worker.worker_pid.expect("worker pid");
    assert!(
        pid_alive(pid),
        "worker must keep serving while its parent is alive"
    );

    // Graceful stop still works with the watchpoint installed.
    send_stop(&pair.socket);
    assert!(
        worker.wait_worker_exit(Duration::from_secs(10)).is_some(),
        "worker must stop cleanly on a stop frame"
    );
    remove_ipc(pair.ipc_path);
}

#[cfg(unix)]
fn pid_alive(pid: i32) -> bool {
    // SAFETY: signal 0 probes existence without delivering a signal.
    unsafe { libc::kill(pid, 0) == 0 }
}

#[cfg(windows)]
fn pid_alive(pid: i32) -> bool {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{
        OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE,
    };
    // SAFETY: the handle is opened for a pid this test spawned and closed
    // exactly once; a null handle means the process is already gone. A zero
    // timeout polls: WAIT_OBJECT_0 (0) means the process exited.
    unsafe {
        let handle = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid as u32);
        if handle.is_null() {
            return false;
        }
        let status = WaitForSingleObject(handle, 0);
        CloseHandle(handle);
        status != 0
    }
}
