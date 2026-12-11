//! Shared harness for real-binary e2e tests: OS-assigned (port 0) or
//! explicitly disabled listeners, per-test UUID directories, endpoint
//! discovery through `LITESERVER_BOUND_FILE`, bounded spawn-to-ready
//! concurrency, and server-log diagnostics on startup failure.

// Each integration test target compiles this module separately and uses only
// the subset of the harness API it needs.
#![allow(dead_code)]

use super::process_guard::TestServer;
use serde::Deserialize;
use serde_json::Value;
use std::ffi::OsString;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

#[cfg(unix)]
use std::os::unix::process::CommandExt;
#[cfg(unix)]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::UnixStream;

const BOUND_FILE_ENV: &str = "LITESERVER_BOUND_FILE";
const STARTUP_PERMITS_ENV: &str = "LITESERVER_E2E_STARTUP_PERMITS";
const DEFAULT_ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_HEALTH_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_MODEL_READY_TIMEOUT: Duration = Duration::from_secs(45);
const LOG_TAIL_LINES: usize = 50;

pub fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

pub fn target_dir() -> PathBuf {
    match std::env::var_os("CARGO_TARGET_DIR") {
        Some(dir) => {
            let dir = PathBuf::from(dir);
            if dir.is_absolute() {
                dir
            } else {
                project_root().join(dir)
            }
        }
        None => project_root().join("target"),
    }
}

/// Resolve a binary built by Cargo, honoring `CARGO_TARGET_DIR` (relative to
/// the workspace root) and the platform executable suffix.
pub fn executable_path(name: &str) -> PathBuf {
    let path = target_dir()
        .join("debug")
        .join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    assert!(
        path.is_file(),
        "missing {}; run cargo build",
        path.display()
    );
    path
}

pub fn lite_server_bin() -> PathBuf {
    executable_path("lite-server-core")
}

fn python_interpreter() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("LITESERVER_PYTHON") {
        return Some(path.into());
    }
    let candidate = project_root().join(".venv").join("bin").join("python");
    if candidate.is_file() {
        return Some(candidate);
    }
    #[cfg(windows)]
    {
        let candidate = project_root()
            .join(".venv")
            .join("Scripts")
            .join("python.exe");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Absolute interpreter for CLI fixture helpers (`init` / `pack` / `unpack`),
/// matching the one passed to worker subprocesses. Resolve PATH-relative names
/// before callers install a restricted PATH for their subprocesses.
#[allow(dead_code)]
pub fn python_bin() -> PathBuf {
    let python = python_interpreter().unwrap_or_else(|| PathBuf::from("python"));
    if python.is_absolute() {
        return python;
    }
    let output = Command::new(python)
        .args(["-c", "import sys; print(sys.executable)"])
        .output()
        .expect("resolve the host Python executable");
    assert!(
        output.status.success(),
        "host Python must resolve its executable: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    PathBuf::from(String::from_utf8(output.stdout).unwrap().trim())
}

/// Write source while preserving its modification time. Python's bytecode
/// cache validates source by whole-second mtime and size, so rapid same-length
/// edits must keep both stable to exercise that cache boundary.
#[allow(dead_code)]
pub fn write_preserving_mtime(path: &Path, contents: &str) {
    let modified = std::fs::metadata(path)
        .expect("read source metadata")
        .modified()
        .expect("read source modification time");
    std::fs::write(path, contents).expect("write source");
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open source to restore modification time")
        .set_modified(modified)
        .expect("restore source modification time");
}

/// Bounds only the spawn-to-ready window so libtest's default thread pool
/// cannot launch dozens of core + Python worker trees simultaneously. The
/// permit is released before the test body runs, so streaming, cancellation,
/// and concurrency scenarios execute fully in parallel.
async fn startup_permit() -> tokio::sync::SemaphorePermit<'static> {
    static SEMAPHORE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    let semaphore = SEMAPHORE.get_or_init(|| {
        let permits = std::env::var(STARTUP_PERMITS_ENV)
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|count| *count > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|count| count.get().clamp(2, 4))
                    .unwrap_or(2)
            });
        tokio::sync::Semaphore::new(permits)
    });
    semaphore
        .acquire()
        .await
        .expect("startup semaphore is never closed")
}

/// Per-test temporary directory backed by a short UUID suffix, removed on
/// drop (success and panic). Random suffixes keep concurrent test binaries,
/// nextest processes, and reused PIDs from sharing config, repo, log, or
/// socket paths; names stay short for the ~104-byte Unix `sun_path` limit.
#[derive(Debug)]
pub struct TestDir {
    path: PathBuf,
}

impl TestDir {
    pub fn new() -> Self {
        Self::with_label("e2e")
    }

    pub fn with_label(label: &str) -> Self {
        let label = sanitize_label(label);
        let random = Uuid::new_v4().simple().to_string();
        let path = std::env::temp_dir().join(format!("ls-{label}-{}", &random[..16]));
        std::fs::create_dir(&path).expect("create per-test temp dir");
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn join(&self, rel: impl AsRef<Path>) -> PathBuf {
        self.path.join(rel)
    }
}

impl Default for TestDir {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn sanitize_label(label: &str) -> String {
    let cleaned: String = label
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
        .take(12)
        .collect();
    if cleaned.is_empty() {
        "e2e".to_string()
    } else {
        cleaned
    }
}

/// Mirror of the `LITESERVER_BOUND_FILE` contract. Each listener value is
/// null when the listener is disabled, `unix:<absolute path>` for a UDS
/// listener, and `host:port` for a TCP listener.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct BoundEndpoints {
    pub pid: u32,
    pub http: Option<String>,
    pub grpc: Option<String>,
    pub metrics: Option<String>,
}

impl BoundEndpoints {
    pub fn http_addr(&self) -> SocketAddr {
        parse_tcp(self.http.as_deref(), "http")
    }

    pub fn http_url(&self) -> String {
        format!("http://{}", self.http_addr())
    }

    pub fn grpc_addr(&self) -> Option<SocketAddr> {
        self.grpc
            .as_deref()
            .map(|value| parse_tcp(Some(value), "grpc"))
    }

    pub fn grpc_url(&self) -> String {
        let addr = self
            .grpc_addr()
            .expect("gRPC listener is disabled in this config");
        format!("http://{addr}")
    }

    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics
            .as_deref()
            .map(|value| parse_tcp(Some(value), "metrics"))
    }

    pub fn metrics_url(&self) -> Option<String> {
        self.metrics_addr().map(|addr| format!("http://{addr}"))
    }

    #[cfg(unix)]
    pub fn http_uds_path(&self) -> Option<&Path> {
        self.http
            .as_deref()
            .and_then(|value| value.strip_prefix("unix:"))
            .map(Path::new)
    }

    /// Plaintext WebSocket URL; TLS-aware callers use [`RunningServer::ws_url`].
    pub fn ws_url(&self, path: &str) -> String {
        format!("ws://{}{}", self.http_addr(), path)
    }
}

/// Resolve an announced TCP address for client connections. The announced
/// port must be nonzero; a wildcard bind is dialed through loopback.
fn parse_tcp(value: Option<&str>, listener: &str) -> SocketAddr {
    let value = value.unwrap_or_else(|| panic!("{listener} listener missing from announcement"));
    let addr: SocketAddr = value
        .parse()
        .unwrap_or_else(|err| panic!("{listener} announcement {value:?} is not TCP: {err}"));
    assert!(
        addr.ip().is_loopback() || addr.ip().is_unspecified(),
        "{listener} announcement {value:?} is neither loopback nor wildcard"
    );
    assert_ne!(
        addr.port(),
        0,
        "{listener} announcement {value:?} kept the configured port 0"
    );
    let ip = match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(ip, addr.port())
}

#[derive(Debug, Clone)]
struct TlsPaths {
    cert: PathBuf,
    key: PathBuf,
    ca: Option<PathBuf>,
}

/// Builder for an explicit `server.yaml`: every enabled listener binds port 0
/// by default (or an explicit port for conflict tests) and every disabled
/// listener is turned off in YAML so no default port 8001/8002 is claimed.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    repo: PathBuf,
    host: String,
    http_port: u16,
    grpc_enabled: bool,
    grpc_port: u16,
    grpc_admin_bind: Option<String>,
    metrics_enabled: bool,
    metrics_port: u16,
    timeout_secs: f64,
    threads: Option<usize>,
    log_level: String,
    tls: Option<TlsPaths>,
    health_client: Option<reqwest::Client>,
    extra_server_yaml: String,
    extra_grpc_yaml: String,
    control_mode: String,
    orchestration_models: Vec<String>,
    orchestration_extra: String,
    extra_yaml: String,
    config_file: Option<PathBuf>,
    working_dir: Option<PathBuf>,
    args: Vec<OsString>,
    env: Vec<(OsString, OsString)>,
    announce_timeout: Duration,
    health_timeout: Duration,
    die_with_parent: bool,
}

impl ServerConfig {
    pub fn new(repo: impl Into<PathBuf>) -> Self {
        Self {
            repo: repo.into(),
            host: "127.0.0.1".to_string(),
            http_port: 0,
            grpc_enabled: false,
            grpc_port: 0,
            grpc_admin_bind: None,
            metrics_enabled: false,
            metrics_port: 0,
            timeout_secs: 30.0,
            threads: None,
            log_level: "warn".to_string(),
            tls: None,
            health_client: None,
            extra_server_yaml: String::new(),
            extra_grpc_yaml: String::new(),
            control_mode: "explicit".to_string(),
            orchestration_models: Vec::new(),
            orchestration_extra: String::new(),
            extra_yaml: String::new(),
            config_file: None,
            working_dir: None,
            args: Vec::new(),
            env: Vec::new(),
            announce_timeout: DEFAULT_ANNOUNCE_TIMEOUT,
            health_timeout: DEFAULT_HEALTH_TIMEOUT,
            die_with_parent: true,
        }
    }

    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Fixed nonzero HTTP port, intended only for deliberate bind-conflict
    /// tests against a listener the test itself keeps open.
    pub fn http_port(mut self, port: u16) -> Self {
        self.http_port = port;
        self
    }

    pub fn grpc(mut self, enabled: bool) -> Self {
        self.grpc_enabled = enabled;
        self
    }

    pub fn grpc_port(mut self, port: u16) -> Self {
        self.grpc_port = port;
        self.grpc_enabled = true;
        self
    }

    pub fn grpc_admin_bind(mut self, bind: impl Into<String>) -> Self {
        self.grpc_admin_bind = Some(bind.into());
        self
    }

    pub fn metrics(mut self, enabled: bool) -> Self {
        self.metrics_enabled = enabled;
        self
    }

    pub fn metrics_port(mut self, port: u16) -> Self {
        self.metrics_port = port;
        self.metrics_enabled = true;
        self
    }

    pub fn timeout(mut self, secs: f64) -> Self {
        self.timeout_secs = secs;
        self
    }

    pub fn threads(mut self, threads: usize) -> Self {
        self.threads = Some(threads);
        self
    }

    pub fn log_level(mut self, level: impl Into<String>) -> Self {
        self.log_level = level.into();
        self
    }

    pub fn tls(mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        self.tls = Some(TlsPaths {
            cert: cert.into(),
            key: key.into(),
            ca: None,
        });
        self
    }

    pub fn mtls_ca(mut self, ca: impl Into<PathBuf>) -> Self {
        self.tls
            .as_mut()
            .expect("mtls_ca requires tls(cert, key) first")
            .ca = Some(ca.into());
        self
    }

    /// Client used for `/health` and model-ready polling; TLS/mTLS servers
    /// pass a client that trusts their CA (and holds a client cert for mTLS)
    /// so certificate verification stays enabled.
    pub fn health_client(mut self, client: reqwest::Client) -> Self {
        self.health_client = Some(client);
        self
    }

    /// Pre-indented YAML keys inserted under the `server:` block.
    pub fn extra_server_yaml(mut self, yaml: impl Into<String>) -> Self {
        self.extra_server_yaml = yaml.into();
        self
    }

    /// Pre-indented YAML keys inserted under the `grpc:` block (for example
    /// UDS hosting, socket permissions, or HTTP/2 keepalive settings).
    pub fn extra_grpc_yaml(mut self, yaml: impl Into<String>) -> Self {
        self.extra_grpc_yaml = yaml.into();
        self
    }

    /// Orchestration `control_mode` (`explicit`, `auto`, or `all`).
    pub fn control_mode(mut self, mode: impl Into<String>) -> Self {
        self.control_mode = mode.into();
        self
    }

    /// Initial-load orchestration: spawn workers for `models` during startup.
    pub fn load_models(mut self, models: &[&str]) -> Self {
        self.orchestration_models = models.iter().map(|m| (*m).to_string()).collect();
        self
    }

    /// Pre-indented YAML keys inserted under the `orchestration:` block.
    pub fn orchestration_extra(mut self, yaml: impl Into<String>) -> Self {
        self.orchestration_extra = yaml.into();
        self
    }

    /// Additional top-level YAML appended after the generated blocks.
    pub fn extra_yaml(mut self, yaml: impl Into<String>) -> Self {
        self.extra_yaml = yaml.into();
        self
    }

    /// Boot from an existing YAML file (for example a patched `lite-server
    /// init` project config) instead of generating `server.yaml`.
    pub fn config_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.config_file = Some(path.into());
        self
    }

    /// Override the core's working directory (defaults to the project root).
    pub fn working_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.working_dir = Some(dir.into());
        self
    }

    pub fn arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Extra child-scoped environment variable; never mutates the test
    /// runner's own environment.
    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    pub fn announce_timeout(mut self, timeout: Duration) -> Self {
        self.announce_timeout = timeout;
        self
    }

    pub fn health_timeout(mut self, timeout: Duration) -> Self {
        self.health_timeout = timeout;
        self
    }

    #[cfg(unix)]
    pub fn uds_http(self, socket: impl AsRef<Path>) -> Self {
        self.host(format!("unix:{}", socket.as_ref().display()))
    }

    /// Set `LITESERVER_DIE_WITH_PARENT=1` on the child (default true). Pass
    /// `false` for production-condition parent-death watchdog tests.
    pub fn die_with_parent(mut self, enabled: bool) -> Self {
        self.die_with_parent = enabled;
        self
    }

    /// Boot a server in a fresh `TestDir`, waiting for the bound-address
    /// announcement and health readiness.
    pub async fn start(self) -> RunningServer {
        self.start_in(TestDir::new()).await
    }

    /// Boot a server inside a caller-prepared `TestDir` (for example when
    /// model fixtures or a UDS socket path must exist before spawn).
    pub async fn start_in(self, dir: TestDir) -> RunningServer {
        let _permit = startup_permit().await;
        let mut server = self.spawn_inner(dir);
        server.wait_announced().await;
        server.wait_healthy().await;
        server
    }

    /// Spawn a server without waiting for announcement or health, for
    /// startup-failure tests that expect the core to exit on its own.
    pub async fn spawn_in(self, dir: TestDir) -> RunningServer {
        let _permit = startup_permit().await;
        self.spawn_inner(dir)
    }

    fn spawn_inner(self, dir: TestDir) -> RunningServer {
        let config_path = match &self.config_file {
            Some(path) => path.clone(),
            None => self.write_yaml(&dir),
        };
        let bound_path = dir.join("bound.json");
        // A restart reuses the directory; clear the previous boot's
        // announcement so readiness never polls the dead server's port.
        if bound_path.exists() {
            std::fs::remove_file(&bound_path).expect("clear stale bound announcement");
        }
        let log_path = dir.join("server.log");
        let log = std::fs::File::create(&log_path).expect("create server log");
        let cwd = self.working_dir.clone().unwrap_or_else(project_root);
        let mut cmd = Command::new(lite_server_bin());
        cmd.arg("serve")
            .arg("--config")
            .arg(&config_path)
            .current_dir(cwd)
            .stdout(Stdio::null())
            .stderr(Stdio::from(log))
            .env(BOUND_FILE_ENV, &bound_path)
            .env_remove("LITESERVER_DIE_WITH_PARENT");
        if self.die_with_parent {
            cmd.env("LITESERVER_DIE_WITH_PARENT", "1");
        }
        if let Some(python) = python_interpreter() {
            cmd.env("LITESERVER_PYTHON", python);
        }
        for (key, value) in &self.env {
            cmd.env(key, value);
        }
        for arg in &self.args {
            cmd.arg(arg);
        }
        // Keep the core in its own process group so forced teardown cannot
        // signal the test runner.
        #[cfg(unix)]
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let child = cmd.spawn().expect("start server");
        let pid = child.id();
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        RunningServer {
            guard: TestServer::new(child, self.repo.clone()),
            endpoints: None,
            scheme,
            repo: self.repo,
            log_path,
            bound_path,
            dir: Some(dir),
            health_client: self.health_client,
            announce_timeout: self.announce_timeout,
            health_timeout: self.health_timeout,
            child_pid: pid,
        }
    }

    /// Write the generated `server.yaml` into `dir` and return its path.
    pub fn write_yaml(&self, dir: &TestDir) -> PathBuf {
        let path = dir.join("server.yaml");
        let mut yaml = String::from("server:\n");
        yaml.push_str(&format!(
            "  host: {}\n  http_port: {}\n",
            self.host, self.http_port
        ));
        if self.grpc_enabled {
            yaml.push_str(&format!("  grpc_port: {}\n", self.grpc_port));
        }
        if self.metrics_enabled {
            yaml.push_str(&format!("  metrics_port: {}\n", self.metrics_port));
        }
        yaml.push_str(&format!(
            "  timeout: {}\n  log_level: {}\n",
            self.timeout_secs, self.log_level
        ));
        if let Some(threads) = self.threads {
            yaml.push_str(&format!("  threads: {threads}\n"));
        }
        if let Some(tls) = &self.tls {
            push_tls_yaml(&mut yaml, tls);
        }
        push_block(&mut yaml, &self.extra_server_yaml);

        yaml.push_str(&format!("\ngrpc:\n  enabled: {}\n", self.grpc_enabled));
        push_block(&mut yaml, &self.extra_grpc_yaml);
        if let Some(bind) = &self.grpc_admin_bind {
            yaml.push_str(&format!("  admin_bind: {bind}\n"));
        }
        if let Some(tls) = &self.tls {
            push_tls_yaml(&mut yaml, tls);
        }

        yaml.push_str(&format!(
            "\nmetrics:\n  enabled: {}\n  host: 127.0.0.1\n",
            self.metrics_enabled
        ));
        yaml.push_str(&format!(
            "\nmodel_repository:\n  path: {}\n",
            self.repo.display()
        ));

        if self.control_mode != "explicit"
            || !self.orchestration_models.is_empty()
            || !self.orchestration_extra.trim().is_empty()
        {
            yaml.push_str("\norchestration:\n");
            push_block(&mut yaml, &self.orchestration_extra);
            yaml.push_str(&format!("  control_mode: {}\n", self.control_mode));
            if !self.orchestration_models.is_empty() {
                yaml.push_str("  load_models:\n");
                for model in &self.orchestration_models {
                    yaml.push_str(&format!("    - {model}\n"));
                }
            }
        }

        if !self.extra_yaml.trim().is_empty() {
            yaml.push('\n');
            yaml.push_str(self.extra_yaml.trim_matches('\n'));
            yaml.push('\n');
        }

        std::fs::write(&path, yaml).expect("write server config");
        path
    }
}

fn push_tls_yaml(out: &mut String, tls: &TlsPaths) {
    out.push_str(&format!(
        "  tls_cert_path: {}\n  tls_key_path: {}\n",
        tls.cert.display(),
        tls.key.display()
    ));
    if let Some(ca) = &tls.ca {
        out.push_str(&format!("  mtls_ca_path: {}\n", ca.display()));
    }
}

fn push_block(out: &mut String, block: &str) {
    let trimmed = block.trim_matches('\n');
    if trimmed.trim().is_empty() {
        return;
    }
    for line in trimmed.lines() {
        if line.trim().is_empty() {
            out.push('\n');
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
}

/// Owns the spawned core process guard and its unique temporary directory.
/// Field order is drop order: the core and any detached repo-scoped workers
/// stop before the directory holding their configs and sockets is removed.
pub struct RunningServer {
    guard: TestServer,
    endpoints: Option<BoundEndpoints>,
    scheme: &'static str,
    repo: PathBuf,
    log_path: PathBuf,
    bound_path: PathBuf,
    dir: Option<TestDir>,
    health_client: Option<reqwest::Client>,
    announce_timeout: Duration,
    health_timeout: Duration,
    child_pid: u32,
}

impl RunningServer {
    pub fn pid(&self) -> u32 {
        self.child_pid
    }

    pub fn endpoints(&self) -> &BoundEndpoints {
        self.endpoints
            .as_ref()
            .expect("server has not announced bound endpoints")
    }

    pub fn http_addr(&self) -> SocketAddr {
        self.endpoints().http_addr()
    }

    pub fn http_url(&self) -> String {
        format!("{}://{}", self.scheme, self.http_addr())
    }

    pub fn grpc_addr(&self) -> SocketAddr {
        self.endpoints()
            .grpc_addr()
            .expect("gRPC listener is disabled in this config")
    }

    pub fn grpc_url(&self) -> String {
        format!("{}://{}", self.scheme, self.grpc_addr())
    }

    pub fn metrics_url(&self) -> Option<String> {
        self.endpoints()
            .metrics_addr()
            .map(|addr| format!("{}://{addr}", self.scheme))
    }

    pub fn ws_url(&self, path: &str) -> String {
        let scheme = if self.scheme == "https" { "wss" } else { "ws" };
        format!("{scheme}://{}{}", self.http_addr(), path)
    }

    pub fn dir(&self) -> &Path {
        self.dir.as_ref().expect("server dir present").path()
    }

    /// Stop the server and hand back its `TestDir`, for restart tests that
    /// mutate the same repository between boots.
    #[allow(dead_code)]
    pub fn into_dir(mut self) -> TestDir {
        self.guard.stop();
        self.dir.take().expect("server dir present")
    }

    pub fn repo(&self) -> &Path {
        &self.repo
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    pub fn guard_mut(&mut self) -> &mut TestServer {
        &mut self.guard
    }

    /// Drop the stored health client and its connection pool, for tests that
    /// need the server to observe zero open TCP connections.
    #[allow(dead_code)]
    pub fn clear_health_client(&mut self) {
        self.health_client = None;
    }

    /// Last `lines` lines of the core's stderr log for failure diagnostics.
    pub fn log_tail(&self, lines: usize) -> String {
        std::fs::read_to_string(&self.log_path)
            .map(|text| {
                text.lines()
                    .rev()
                    .take(lines)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_else(|err| format!("<log unreadable: {err}>"))
    }

    async fn wait_announced(&mut self) {
        let deadline = tokio::time::Instant::now() + self.announce_timeout;
        let mut last_error = String::from("file not created");
        while tokio::time::Instant::now() < deadline {
            if let Some(status) = self.guard.try_wait() {
                panic!(
                    "core exited before announcing bound endpoints ({status})\n--- server log tail ({}) ---\n{}",
                    self.log_path.display(),
                    self.log_tail(LOG_TAIL_LINES)
                );
            }
            match std::fs::read(&self.bound_path) {
                Ok(bytes) => match serde_json::from_slice::<BoundEndpoints>(&bytes) {
                    Ok(endpoints) => {
                        self.endpoints = Some(endpoints);
                        return;
                    }
                    Err(err) => {
                        last_error =
                            format!("invalid JSON: {err}: {}", String::from_utf8_lossy(&bytes));
                    }
                },
                Err(err) => last_error = err.to_string(),
            }
            sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "bound announcement {} never became readable: {last_error}\n--- server log tail ({}) ---\n{}",
            self.bound_path.display(),
            self.log_path.display(),
            self.log_tail(LOG_TAIL_LINES)
        );
    }

    pub async fn wait_healthy(&self) {
        #[cfg(unix)]
        if let Some(socket) = self.endpoints().http_uds_path() {
            let deadline = tokio::time::Instant::now() + self.health_timeout;
            while tokio::time::Instant::now() < deadline {
                if let Ok((200, _)) = uds_request(socket, "GET", "/health").await {
                    return;
                }
                sleep(Duration::from_millis(100)).await;
            }
            panic!(
                "server did not become healthy on {}\n--- server log tail ({}) ---\n{}",
                socket.display(),
                self.log_path.display(),
                self.log_tail(LOG_TAIL_LINES)
            );
        }
        let client = self.health_client.clone().unwrap_or_default();
        let url = format!("{}/health", self.http_url());
        let deadline = tokio::time::Instant::now() + self.health_timeout;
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
        panic!(
            "server did not become healthy at {url}\n--- server log tail ({}) ---\n{}",
            self.log_path.display(),
            self.log_tail(LOG_TAIL_LINES)
        );
    }

    pub async fn wait_model_ready(&self, model: &str) {
        assert!(
            self.wait_model_ready_timeout(model, DEFAULT_MODEL_READY_TIMEOUT)
                .await,
            "model {model} did not become ready\n--- server log tail ({}) ---\n{}",
            self.log_path.display(),
            self.log_tail(LOG_TAIL_LINES)
        );
    }

    pub async fn wait_models_ready(&self, models: &[&str]) {
        for model in models {
            self.wait_model_ready(model).await;
        }
    }

    /// Returns `false` on timeout instead of panicking, for negative tests
    /// that expect a model to be rejected at load time.
    pub async fn wait_model_ready_timeout(&self, model: &str, timeout: Duration) -> bool {
        #[cfg(unix)]
        if let Some(socket) = self.endpoints().http_uds_path() {
            let path = format!("/v2/models/{model}/ready");
            let deadline = tokio::time::Instant::now() + timeout;
            while tokio::time::Instant::now() < deadline {
                if let Ok((200, body)) = uds_request(socket, "GET", &path).await {
                    if serde_json::from_str::<Value>(&body)
                        .ok()
                        .as_ref()
                        .and_then(|value| value["ready"].as_bool())
                        == Some(true)
                    {
                        return true;
                    }
                }
                sleep(Duration::from_millis(100)).await;
            }
            return false;
        }
        let client = self.health_client.clone().unwrap_or_default();
        let url = format!("{}/v2/models/{model}/ready", self.http_url());
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if let Ok(resp) = client
                .get(&url)
                .timeout(Duration::from_secs(1))
                .send()
                .await
            {
                if let Ok(body) = resp.json::<Value>().await {
                    if body["ready"].as_bool() == Some(true) {
                        return true;
                    }
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
        false
    }
}

pub fn write_python_model(repo: &Path, model: &str, model_py: &str) {
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(version_dir.join("model.py"), model_py).unwrap();
    std::fs::write(
        version_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// One HTTP/1.1 request over a raw Unix socket with `Connection: close`, so
/// the response ends at EOF and fixed-length JSON bodies need no chunked
/// decoding.
#[cfg(unix)]
pub async fn uds_request(
    socket: &Path,
    method: &str,
    path: &str,
) -> std::io::Result<(u16, String)> {
    let mut stream = UnixStream::connect(socket).await?;
    let request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await?;
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text
        .split_once("\r\n\r\n")
        .map(|(head, body)| (head.to_string(), body.to_string()))
        .unwrap_or((text, String::new()));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|token| token.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((status, body))
}
