// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Worker startup/lifecycle contract: real echo-worker subprocesses.
//!
//! Covers the three startup behaviors that must hold before the ready
//! handshake is trustworthy: a structured error handshake on setup failure,
//! fd-1 protection during setup, and the parent-death watchpoint. Each test
//! spawns the real binary and drives it through pipes and signals — no
//! sleep-only assertions; every wait is bounded and event-driven.

#![cfg(unix)]

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn worker_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_echo-worker"))
}

fn endpoint() -> (String, PathBuf) {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "lite-server-startup-{}-{seq}.sock",
        std::process::id()
    ));
    (format!("ipc://{}", path.display()), path)
}

fn temp_file(tag: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "lite-server-startup-{tag}-{}-{seq}",
        std::process::id()
    ))
}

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
        "warn",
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
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");

    let mut child = base_command(&endpoint)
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

    let _ = std::fs::remove_file(socket_path);
}

// ===== setup stdout protection =====

#[test]
fn setup_fd1_writes_do_not_corrupt_ready_handshake() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");

    let noise = "CANN runtime init log line";
    let mut child = base_command(&endpoint)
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
    send_stop(&socket);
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

    let _ = std::fs::remove_file(socket_path);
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
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");

    let mut child = base_command(&endpoint)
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
    let _ = std::fs::remove_file(socket_path);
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

/// Message from the pipe-reader thread that owns a launched worker's stdout.
#[derive(Debug)]
enum ReaderMsg {
    /// The first stdout line (empty if the worker exited before printing).
    FirstLine(String),
    /// stdout reached EOF: the worker process exited.
    Eof,
}

/// A worker spawned under an intermediate shell so the test can kill the
/// worker's parent without killing the test process. Drop reaps both.
struct LaunchedWorker {
    shell: Child,
    stdout_rx: mpsc::Receiver<ReaderMsg>,
    worker_pid: Option<i32>,
    pidfile: PathBuf,
    socket_path: PathBuf,
}

impl LaunchedWorker {
    fn spawn(endpoint: &str, socket_path: &Path, envs: &[(&str, &str)]) -> Self {
        let pidfile = temp_file("pid");
        let _ = std::fs::remove_file(&pidfile);
        // The shell forks the worker into the background, records its pid, and
        // waits. Killing the shell (SIGKILL) orphans the worker, which is then
        // reparented — the signal the watchpoint detects.
        let script = format!(
            "'{}' \"$@\" & echo $! > '{}'; wait",
            worker_binary().display(),
            pidfile.display()
        );
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(&script)
            .arg("sh") // $0
            .args([
                "--model-name",
                "echo",
                "--version",
                "1",
                "--worker-id",
                "0",
                "--endpoint",
                endpoint,
                "--log-level",
                "warn",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        for (key, value) in envs {
            command.env(key, value);
        }
        let mut shell = command.spawn().expect("spawn launcher shell");
        let stdout = shell.stdout.take().expect("launcher stdout");

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(_) => {
                    if tx.send(ReaderMsg::FirstLine(line)).is_err() {
                        return;
                    }
                }
                Err(_) => return,
            }
            let mut buf = [0u8; 256];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => {
                        let _ = tx.send(ReaderMsg::Eof);
                        break;
                    }
                    Ok(_) => {}
                }
            }
        });

        Self {
            shell,
            stdout_rx: rx,
            worker_pid: None,
            pidfile,
            socket_path: socket_path.to_path_buf(),
        }
    }

    fn first_line(&self, timeout: Duration) -> String {
        match self.stdout_rx.recv_timeout(timeout) {
            Ok(ReaderMsg::FirstLine(line)) => line,
            other => panic!("expected the worker handshake line, got {other:?}"),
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

    /// Kill the worker's parent (the shell) with SIGKILL, orphaning the worker.
    fn kill_parent(&mut self) {
        self.shell.kill().expect("kill launcher shell");
    }

    /// Wait until the worker's stdout reaches EOF — i.e. the worker exited.
    /// Drains a pending first-line message (the during-setup path exits before
    /// printing, so an empty first line arrives ahead of EOF).
    fn wait_worker_exit(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match self.stdout_rx.recv_timeout(remaining) {
                Ok(ReaderMsg::Eof) => return true,
                Ok(ReaderMsg::FirstLine(_)) => continue,
                Err(_) => return false,
            }
        }
    }
}

impl Drop for LaunchedWorker {
    fn drop(&mut self) {
        if let Some(pid) = self.worker_pid {
            kill_pid(pid);
        }
        let _ = self.shell.kill();
        let _ = self.shell.wait();
        let _ = std::fs::remove_file(&self.pidfile);
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

fn kill_pid(pid: i32) {
    // SAFETY: SIGKILL on a pid this test spawned; errors (already reaped) are
    // ignored.
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
}

#[test]
fn worker_exits_when_parent_dies_after_ready() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");

    let mut worker = LaunchedWorker::spawn(&endpoint, &socket_path, &[]);
    let line = worker.first_line(Duration::from_secs(15));
    let handshake: serde_json::Value =
        serde_json::from_str(line.trim()).expect("ready handshake is JSON");
    assert_eq!(handshake["status"], "ready");
    worker.read_worker_pid();

    // Orphan the worker: its parent (the shell) dies, so it is reparented and
    // the watchpoint must self-terminate it.
    worker.kill_parent();
    assert!(
        worker.wait_worker_exit(Duration::from_secs(15)),
        "worker must exit after its parent dies"
    );
}

#[test]
fn worker_detects_parent_death_during_setup() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");

    // Setup blocks on a release file; the ".entered" marker proves setup is in
    // flight (so the parent pid has been captured) before we kill the parent.
    let release = temp_file("release");
    let entered = PathBuf::from(format!("{}.entered", release.display()));
    let _ = std::fs::remove_file(&release);
    let _ = std::fs::remove_file(&entered);
    let release_str = release.display().to_string();

    let mut worker = LaunchedWorker::spawn(
        &endpoint,
        &socket_path,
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
    let line = worker.first_line(Duration::from_secs(15));
    assert!(
        line.trim().is_empty(),
        "an orphaned worker must not print a ready handshake, got: {line:?}"
    );
    assert!(
        worker.wait_worker_exit(Duration::from_secs(15)),
        "worker must exit when the parent died during setup"
    );

    let _ = std::fs::remove_file(&release);
    let _ = std::fs::remove_file(&entered);
}

#[test]
fn worker_survives_while_parent_alive() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");

    let mut worker = LaunchedWorker::spawn(&endpoint, &socket_path, &[]);
    let line = worker.first_line(Duration::from_secs(15));
    let handshake: serde_json::Value =
        serde_json::from_str(line.trim()).expect("ready handshake is JSON");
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
    send_stop(&socket);
    assert!(
        worker.wait_worker_exit(Duration::from_secs(10)),
        "worker must stop cleanly on a stop frame"
    );
}

fn pid_alive(pid: i32) -> bool {
    // SAFETY: signal 0 probes existence without delivering a signal.
    unsafe { libc::kill(pid, 0) == 0 }
}
