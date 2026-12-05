// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end coverage for OS-assigned (port 0) listeners.
//!
//! Boots the real core with every listener on port 0 (or a UDS path) and
//! discovers the actual bound addresses through the opt-in
//! `LITESERVER_BOUND_FILE` announcement: a JSON file written atomically with
//! mode 0600 after all main listeners bind and before model loading. The
//! design rationale lives in
//! `.agents/notes/implemented/testing/2026-12-04-os-assigned-e2e-ports.md`.
//!
//! Unix-only because the UDS coverage requires a Unix socket. No fixed
//! numeric ports appear in this file: every configured port is 0 and every
//! asserted address comes from the announcement.

#![cfg(unix)]

mod common;

use common::process_guard::{assert_no_repo_processes, TestServer};
use serde::Deserialize;
use serde_json::{json, Value};
use serial_test::serial;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::sleep;

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn lite_server_bin() -> PathBuf {
    project_root()
        .join("target")
        .join("debug")
        .join("lite-server-core")
}

fn python_interpreter() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("LITESERVER_PYTHON") {
        return Some(path.into());
    }
    let candidate = project_root().join(".venv").join("bin").join("python");
    candidate.is_file().then_some(candidate)
}

/// Per-test unique temporary directory, removed on drop (success and panic).
/// The name carries the pid plus a per-process sequence so concurrently
/// running test binaries never share a socket or config path; names stay
/// short because UDS sun_path is ~104 bytes.
struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(label: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("lsdp-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir(&path).expect("create per-test temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Mirror of the LITESERVER_BOUND_FILE contract. Each listener value is null
/// when the listener is disabled, "unix:<absolute path>" for a UDS listener,
/// and "host:port" for a TCP listener.
#[derive(Debug, Deserialize)]
struct BoundAnnouncement {
    pid: u32,
    http: Option<String>,
    grpc: Option<String>,
    metrics: Option<String>,
}

/// Poll for the announcement file until it parses. The file appears before
/// model loading, so readiness is polled separately afterwards.
async fn wait_for_announcement(path: &Path) -> BoundAnnouncement {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut last_error = String::from("file not created");
    while tokio::time::Instant::now() < deadline {
        match std::fs::read(path) {
            Ok(bytes) => match serde_json::from_slice(&bytes) {
                Ok(announcement) => return announcement,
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
        "bound announcement {} never became readable: {last_error}",
        path.display()
    );
}

/// Parse an announced TCP listener value and require a resolved loopback
/// address: the announced port must never be the configured 0.
fn parse_tcp(value: Option<&str>, listener: &str) -> SocketAddr {
    let value = value.unwrap_or_else(|| panic!("{listener} listener missing from announcement"));
    let addr: SocketAddr = value
        .parse()
        .unwrap_or_else(|err| panic!("{listener} announcement {value:?} is not TCP: {err}"));
    assert!(
        addr.ip().is_loopback(),
        "{listener} announcement {value:?} is not loopback"
    );
    assert_ne!(
        addr.port(),
        0,
        "{listener} announcement {value:?} kept the configured port 0"
    );
    addr
}

/// Spawn the core with the announcement contract enabled. Returns the cleanup
/// guard and the child pid for the announcement cross-check.
fn spawn_core(config: &Path, repo: &Path, bound_file: &Path) -> (TestServer, u32) {
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .arg("--config")
        .arg(config)
        .current_dir(project_root())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        .env("LITESERVER_BOUND_FILE", bound_file);
    if let Some(python) = python_interpreter() {
        cmd.env("LITESERVER_PYTHON", python);
    }
    // Keep the core in its own group so forced teardown cannot signal the
    // test runner.
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = cmd.spawn().expect("start server");
    let pid = child.id();
    (TestServer::new(child, repo.to_path_buf()), pid)
}

fn write_python_model(repo: &Path, model: &str, model_py: &str) {
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(version_dir.join("model.py"), model_py).unwrap();
    std::fs::write(
        version_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// Server config with HTTP, gRPC, and the dedicated metrics listener all on
/// port 0. gRPC and metrics are always configured explicitly: an unconfigured
/// listener would claim its default port.
fn tcp_config(dir: &Path, repo: &Path, extra: &str) -> PathBuf {
    let path = dir.join("server.yaml");
    std::fs::write(
        &path,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: 0\n  grpc_port: 0\n  metrics_port: 0\n  threads: 2\n  log_level: warn\ngrpc:\n  enabled: true\nmetrics:\n  enabled: true\n  host: 127.0.0.1\nmodel_repository:\n  path: {}\n{extra}",
            repo.display()
        ),
    )
    .unwrap();
    path
}

/// Initial-load orchestration: the named models spawn their workers during
/// startup, before any admin API is reachable.
fn orchestration_block(model: &str) -> String {
    format!(
        "orchestration:\n  control_mode: explicit\n  load_models: [{model}]\n  models:\n    - name: {model}\n      load_policy: all\n"
    )
}

async fn wait_for_health(base: &str) {
    let client = reqwest::Client::new();
    let url = format!("{base}/health");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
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
    panic!("server did not become healthy at {base}");
}

async fn wait_model_ready(base: &str, model: &str) {
    let client = reqwest::Client::new();
    let url = format!("{base}/v2/models/{model}/ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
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

/// One HTTP/1.1 request over a raw Unix socket with `Connection: close`, so
/// the response ends at EOF and no chunked decoding is needed for the
/// fixed-length JSON bodies these endpoints return.
async fn uds_request(socket: &Path, method: &str, path: &str) -> std::io::Result<(u16, String)> {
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

async fn wait_uds_health(socket: &Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        if let Ok((200, _)) = uds_request(socket, "GET", "/health").await {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("server did not become healthy on {}", socket.display());
}

async fn wait_model_ready_uds(socket: &Path, model: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while tokio::time::Instant::now() < deadline {
        let path = format!("/v2/models/{model}/ready");
        if let Ok((200, body)) = uds_request(socket, "GET", &path).await {
            if let Ok(value) = serde_json::from_str::<Value>(&body) {
                if value["ready"].as_bool() == Some(true) {
                    return;
                }
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("model {model} did not become ready on {}", socket.display());
}

const ROUTE_MODEL_PY: &str = r#"from lite_server import LitAPI, route


class DynAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return {"output": x.get("input", 0)}

    @route.get("/models")
    def models(self, ctx):
        # ctx.server reaches the hosting server over the worker loopback URL;
        # with HTTP on port 0 that URL must carry the resolved port.
        return {"loaded": ctx.server.registry.list_loaded()}
"#;

const UDS_MODEL_PY: &str = r#"from lite_server import LitAPI, route


class UdsAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return {"output": x.get("input", 0)}

    @route.get("/loopback")
    def loopback(self, ctx):
        # UDS hosting has no loopback HTTP, so ctx.server stays unset.
        return {"loopback_available": ctx.server is not None}
"#;

/// Names of the models the given model's /models route reports as loaded.
async fn route_loaded_models(base: &str, model: &str) -> Vec<String> {
    let resp = reqwest::Client::new()
        .get(format!("{base}/v2/models/{model}/models"))
        .send()
        .await
        .expect("custom route request");
    let status = resp.status();
    let body: Value = resp.json().await.expect("custom route JSON");
    assert_eq!(status, 200, "route must succeed: {body}");
    body["loaded"]
        .as_array()
        .unwrap_or_else(|| panic!("loaded must be an array: {body}"))
        .iter()
        .filter_map(|entry| entry["name"].as_str().map(str::to_owned))
        .collect()
}

#[tokio::test]
#[serial]
async fn port_zero_announces_distinct_listeners_and_serves_them() {
    let dir = TestDir::new("tcp");
    let repo = dir.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    let bound = dir.path().join("bound.json");
    let config = tcp_config(dir.path(), &repo, "");
    let (server, pid) = spawn_core(&config, &repo, &bound);
    let announcement = wait_for_announcement(&bound).await;

    assert_eq!(
        announcement.pid, pid,
        "announcement must carry the core pid"
    );
    let http = parse_tcp(announcement.http.as_deref(), "http");
    let grpc = parse_tcp(announcement.grpc.as_deref(), "grpc");
    let metrics = parse_tcp(announcement.metrics.as_deref(), "metrics");
    let ports = [http.port(), grpc.port(), metrics.port()];
    let distinct: std::collections::HashSet<u16> = ports.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        3,
        "the three listeners must bind distinct OS-assigned ports: {ports:?}"
    );

    let mode = std::fs::metadata(&bound).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "bound file must be owner-only, got {mode:o}");

    let base = format!("http://{http}");
    wait_for_health(&base).await;

    // The dedicated metrics listener serves on its own announced port.
    let resp = reqwest::Client::new()
        .get(format!("http://{metrics}/metrics"))
        .send()
        .await
        .expect("metrics request");
    assert_eq!(resp.status(), 200, "dedicated metrics must serve");

    // The announced gRPC address answers the standard health-check service.
    // No models are loaded, so the overall status is NOT_SERVING; the RPC
    // completing is what proves the announced address.
    let channel = tonic::transport::Endpoint::new(format!("http://{grpc}"))
        .expect("valid gRPC address")
        .connect()
        .await
        .expect("health channel must connect");
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    let resp = health
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check rpc")
        .into_inner();
    assert_eq!(
        resp.status(),
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    );

    // The config endpoint keeps reporting the configured values, not the
    // resolved ports.
    let body: Value = reqwest::Client::new()
        .get(format!("{base}/v2/server/config"))
        .send()
        .await
        .expect("server config request")
        .json()
        .await
        .expect("server config JSON");
    assert_eq!(body["config"]["server"]["http_port"], json!(0));
    assert_eq!(body["config"]["server"]["grpc_port"], json!(0));
    assert_eq!(body["config"]["server"]["metrics_port"], json!(0));

    drop(server);
}

#[tokio::test]
#[serial]
async fn port_zero_workers_receive_the_resolved_loopback_url() {
    let dir = TestDir::new("loop");
    let repo = dir.path().join("repo");
    write_python_model(&repo, "dyn_a", ROUTE_MODEL_PY);
    let bound = dir.path().join("bound.json");
    // The initial load spawns dyn_a's worker during startup, when only the
    // resolved listener addresses can back its ctx.server URL.
    let config = tcp_config(dir.path(), &repo, &orchestration_block("dyn_a"));
    let (server, _pid) = spawn_core(&config, &repo, &bound);
    let announcement = wait_for_announcement(&bound).await;
    let http = parse_tcp(announcement.http.as_deref(), "http");
    let base = format!("http://{http}");
    wait_for_health(&base).await;
    wait_model_ready(&base, "dyn_a").await;

    let loaded = route_loaded_models(&base, "dyn_a").await;
    assert!(
        loaded.iter().any(|name| name == "dyn_a"),
        "startup worker must reach the registry through the resolved URL: {loaded:?}"
    );

    // A model loaded after startup spawns its worker later; it must receive
    // the same resolved loopback URL.
    write_python_model(&repo, "dyn_b", ROUTE_MODEL_PY);
    let resp = reqwest::Client::new()
        .post(format!("{base}/v2/repository/models/dyn_b/versions/1/load"))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    wait_model_ready(&base, "dyn_b").await;

    let loaded = route_loaded_models(&base, "dyn_b").await;
    for model in ["dyn_a", "dyn_b"] {
        assert!(
            loaded.iter().any(|name| name == model),
            "post-startup worker must see {model}: {loaded:?}"
        );
    }
    // The startup worker sees the same live registry through its own route.
    let loaded = route_loaded_models(&base, "dyn_a").await;
    for model in ["dyn_a", "dyn_b"] {
        assert!(
            loaded.iter().any(|name| name == model),
            "startup worker must see {model} after the second load: {loaded:?}"
        );
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn uds_announces_socket_path_and_disables_worker_loopback() {
    let dir = TestDir::new("uds");
    let repo = dir.path().join("repo");
    write_python_model(&repo, "uds_model", UDS_MODEL_PY);
    let socket = dir.path().join("s.sock");
    let bound = dir.path().join("bound.json");
    let config_path = dir.path().join("server.yaml");
    std::fs::write(
        &config_path,
        format!(
            "server:\n  host: unix:{}\n  metrics_port: 0\n  threads: 2\n  log_level: warn\ngrpc:\n  enabled: false\nmetrics:\n  enabled: true\n  host: 127.0.0.1\nmodel_repository:\n  path: {}\n{}",
            socket.display(),
            repo.display(),
            orchestration_block("uds_model")
        ),
    )
    .unwrap();
    let (server, _pid) = spawn_core(&config_path, &repo, &bound);
    let announcement = wait_for_announcement(&bound).await;

    assert_eq!(
        announcement.http.as_deref(),
        Some(format!("unix:{}", socket.display()).as_str()),
        "UDS hosting must announce the socket path"
    );
    assert_eq!(announcement.grpc, None, "gRPC is disabled");
    let metrics = parse_tcp(announcement.metrics.as_deref(), "metrics");

    wait_uds_health(&socket).await;
    wait_model_ready_uds(&socket, "uds_model").await;

    // UDS hosting has no loopback HTTP, so the worker's ctx.server is unset.
    let (status, body) = uds_request(&socket, "GET", "/v2/models/uds_model/loopback")
        .await
        .expect("route request over UDS");
    assert_eq!(status, 200, "route must succeed: {body}");
    let body: Value = serde_json::from_str(&body).expect("route JSON");
    assert_eq!(
        body["loopback_available"],
        json!(false),
        "loopback HTTP must stay disabled under UDS: {body}"
    );

    // The dedicated metrics listener is independent TCP and discoverable.
    let resp = reqwest::Client::new()
        .get(format!("http://{metrics}/metrics"))
        .send()
        .await
        .expect("metrics request");
    assert_eq!(resp.status(), 200, "dedicated metrics must serve");

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn fixed_port_conflict_exits_nonzero_without_announcement() {
    let dir = TestDir::new("conflict");
    let repo = dir.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    // Hold a real listener so the configured fixed gRPC port cannot bind;
    // HTTP and metrics stay on port 0, so the failure is a partial one.
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold conflict port");
    let grpc_port = held.local_addr().unwrap().port();
    let bound = dir.path().join("bound.json");
    let config_path = dir.path().join("server.yaml");
    std::fs::write(
        &config_path,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: 0\n  grpc_port: {grpc_port}\n  metrics_port: 0\n  threads: 2\n  log_level: warn\ngrpc:\n  enabled: true\nmetrics:\n  enabled: true\n  host: 127.0.0.1\nmodel_repository:\n  path: {}\n",
            repo.display()
        ),
    )
    .unwrap();
    let (mut server, _pid) = spawn_core(&config_path, &repo, &bound);

    let status = server
        .wait_for_exit(Duration::from_secs(30))
        .await
        .expect("core must exit on its own after the gRPC bind conflict");
    assert!(
        !status.success(),
        "bind conflict must exit nonzero, got {status:?}"
    );
    assert!(
        !bound.exists(),
        "a partial bind failure must not announce: {}",
        bound.display()
    );

    drop(server);
}
