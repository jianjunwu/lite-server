// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end coverage for the Rust worker backend.
//!
//! Boots the real core with `backend: rust`, loads the `echo-worker` reference
//! backend built from `crates/worker-runtime`, and exercises the same HTTP
//! surface a Python worker serves.

#![cfg(unix)]

use serde_json::{json, Value};
use serial_test::serial;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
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

/// `cargo test` builds the workspace default members, including the reference
/// backend. Locate it next to the core binary.
fn echo_worker_bin() -> PathBuf {
    let candidate = project_root()
        .join("target")
        .join("debug")
        .join("echo-worker");
    if !candidate.is_file() {
        // Package-scoped runs (`cargo test -p lite-server`, cargo-mutants'
        // baseline) build only this package's targets, so the sibling
        // reference backend is missing; build it on demand. Nested cargo is
        // safe here: the outer cargo is executing tests, not holding the
        // target lock (same pattern as trybuild).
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

/// Port block 20300-20399 (integration_test owns 19000-19999,
/// audit_ensemble_grpc owns 20400-20499).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(20300);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 20400, "rust worker port range 20300-20399 exhausted");
    p
}

fn unique_repo(model: &str, extra_config: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo = std::env::temp_dir().join(format!(
        "lite-server-rust-worker-{}-{nanos}",
        std::process::id()
    ));
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(version_dir.join("bin")).unwrap();
    std::fs::create_dir_all(version_dir.join("warmup")).unwrap();
    std::fs::write(version_dir.join("warmup/input.json"), "{\"input\": 1}\n").unwrap();
    std::fs::write(version_dir.join("worker.toml"), "name = \"echo\"\n").unwrap();
    // Only emit a default when the caller did not override it: duplicate
    // YAML keys are a parse error.
    let mut config = String::from(
        "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/echo-worker\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n",
    );
    for (key, default) in [
        ("max_batch_size", "1"),
        ("batch_timeout", "0.0"),
        ("stream", "false"),
    ] {
        let overridden = extra_config
            .lines()
            .any(|line| line.trim_start().starts_with(&format!("{key}:")));
        if !overridden {
            config.push_str(&format!("{key}: {default}\n"));
        }
    }
    config.push_str(extra_config);
    config.push('\n');
    std::fs::write(version_dir.join("config.yaml"), config).unwrap();
    let destination = version_dir.join("bin/echo-worker");
    std::fs::copy(echo_worker_bin(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
    repo
}

/// Add a second Rust model to an existing repository (cross-model `ctx.server`
/// inference needs a target other than the route's own model/version).
fn add_rust_model(repo: &std::path::Path, model: &str) {
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(version_dir.join("bin")).unwrap();
    let config = "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/echo-worker\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: false\n";
    std::fs::write(version_dir.join("config.yaml"), config).unwrap();
    std::fs::write(version_dir.join("worker.toml"), "name = \"echo\"\n").unwrap();
    let destination = version_dir.join("bin/echo-worker");
    std::fs::copy(echo_worker_bin(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
}

struct ServerGuard {
    child: Option<Child>,
    repo: PathBuf,
}

impl ServerGuard {
    fn start(args: &[&str]) -> Self {
        let repo = args
            .windows(2)
            .find(|pair| pair[0] == "--model-repo")
            .map(|pair| PathBuf::from(pair[1]))
            .expect("server model repository");
        let mut cmd = Command::new(lite_server_bin());
        cmd.arg("serve")
            .current_dir(project_root())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .env("LITESERVER_DIE_WITH_PARENT", "1");
        for arg in args {
            cmd.arg(arg);
        }
        if !args.contains(&"--threads") {
            cmd.args(["--threads", "2"]);
        }
        // Keep the core in its own group so forced teardown cannot signal the
        // test runner. Normal teardown still goes through the supervisor.
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        Self {
            child: Some(cmd.spawn().expect("start server")),
            repo,
        }
    }
}

fn kill_repo_processes(repo: &std::path::Path) {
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

fn stop_server(mut child: Child, repo: &std::path::Path) {
    let pid = child.id() as i32;
    // Rust workers can own separate process groups. A graceful core shutdown
    // lets the supervisor terminate them; killing the core group cannot.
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
    // Detached workers survive the core group. The unique test repository is
    // a precise final ownership boundary for forced cleanup.
    kill_repo_processes(repo);
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            stop_server(child, &self.repo);
        }
    }
}

fn repo_processes(repo: &std::path::Path) -> Vec<String> {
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

async fn assert_no_repo_processes(repo: &std::path::Path) {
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

async fn wait_for_server(port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/health");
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
    panic!("server did not start");
}

async fn wait_model_ready(base: &str, model: &str) {
    let client = reqwest::Client::new();
    let url = format!("{base}/v2/models/{model}/ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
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

async fn boot_with(model: &str, extra_config: &str) -> (ServerGuard, String, PathBuf) {
    let port = next_test_port();
    let repo = unique_repo(model, extra_config);
    let server = ServerGuard::start(&[
        "--port",
        &port.to_string(),
        "--model-repo",
        &repo.to_string_lossy(),
        "--no-metrics",
        "--no-grpc",
        "--log-level",
        "warn",
    ]);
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

async fn boot(model: &str) -> (ServerGuard, String) {
    let (server, base, _repo) = boot_with(model, "").await;
    (server, base)
}

async fn boot_with_grpc(model: &str, extra_config: &str) -> (ServerGuard, String, u16) {
    let port = next_test_port();
    let grpc_port = next_test_port();
    let repo = unique_repo(model, extra_config);
    let server = ServerGuard::start(&[
        "--port",
        &port.to_string(),
        "--grpc-port",
        &grpc_port.to_string(),
        "--model-repo",
        &repo.to_string_lossy(),
        "--no-metrics",
        "--log-level",
        "warn",
    ]);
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
    (server, base, grpc_port)
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_unary_and_reports_ready() {
    let (server, base, repo) = boot_with("rust_echo", "").await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{base}/v2/models/rust_echo/infer"))
        .json(&json!({"input": 21}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, json!({"output": 42}));

    // A malformed JSON body is a client error from the worker pipeline, not a
    // sanitized worker crash.
    let resp = client
        .post(format!("{base}/v2/models/rust_echo/infer"))
        .header("content-type", "application/json")
        .body("{oops")
        .send()
        .await
        .expect("invalid json request");
    assert_eq!(resp.status(), 400);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid JSON"),
        "{body}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn rust_worker_tensor_metadata_surfaces_on_model_endpoints() {
    let (server, base) = boot("rust_meta").await;
    let client = reqwest::Client::new();

    // The echo-worker declares its tensors at handshake; the KServe
    // model-metadata endpoints must project them (bare and versioned).
    let expected_inputs = json!([{"name": "input", "datatype": "INT64", "shape": [-1]}]);
    let expected_outputs = json!([{"name": "output", "datatype": "INT64", "shape": [-1]}]);

    let body: Value = client
        .get(format!("{base}/v2/models/rust_meta"))
        .send()
        .await
        .expect("model metadata request")
        .json()
        .await
        .expect("model metadata JSON");
    assert_eq!(body["inputs"], expected_inputs);
    assert_eq!(body["outputs"], expected_outputs);

    let body: Value = client
        .get(format!("{base}/v2/models/rust_meta/versions/1"))
        .send()
        .await
        .expect("versioned model metadata request")
        .json()
        .await
        .expect("versioned model metadata JSON");
    assert_eq!(body["inputs"], expected_inputs);
    assert_eq!(body["outputs"], expected_outputs);

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_aggregated_batch() {
    let (server, base, _repo) =
        boot_with("rust_batch", "max_batch_size: 2\nbatch_timeout: 0.2\n").await;
    let client = reqwest::Client::new();

    // Fire both requests before the first is dispatched so the queue forms a
    // two-item batch.
    let first = client
        .post(format!("{base}/v2/models/rust_batch/infer"))
        .json(&json!({"input": 21}))
        .send();
    let second = client
        .post(format!("{base}/v2/models/rust_batch/infer"))
        .json(&json!({"input": 5}))
        .send();
    let (first, second) = tokio::join!(first, second);

    let first = first.expect("first request");
    let second = second.expect("second request");
    assert_eq!(first.status(), 200);
    assert_eq!(second.status(), 200);

    let mut bodies = vec![
        first.json::<Value>().await.unwrap(),
        second.json::<Value>().await.unwrap(),
    ];
    bodies.sort_by_key(|body| body["output"].as_i64().unwrap_or_default());
    assert_eq!(bodies[0]["output"], json!(10));
    assert_eq!(bodies[1]["output"], json!(42));
    for body in &bodies {
        assert_eq!(
            body["batch_size"],
            json!(2),
            "both items must reach one predict_batch call: {body}"
        );
    }

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_streams_sse_chunks_then_done() {
    let (server, base, _repo) = boot_with("rust_stream", "stream: true\n").await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{base}/v2/models/rust_stream/events"))
        .json(&json!({"chunks": 3}))
        .send()
        .await
        .expect("stream request");
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(
        content_type.contains("text/event-stream"),
        "expected SSE content-type, got {content_type}"
    );

    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE body did not close")
        .unwrap();
    let data_lines: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("data: "))
        .collect();
    assert_eq!(
        data_lines.len(),
        4,
        "expected 3 chunks + [DONE]; body: {body}"
    );
    for (index, line) in data_lines.iter().take(3).enumerate() {
        let chunk: Value =
            serde_json::from_str(line.strip_prefix("data: ").unwrap()).expect("chunk JSON");
        assert_eq!(chunk["chunk"], json!(index));
    }
    assert_eq!(data_lines[3], "data: [DONE]");

    drop(server);
}

async fn infer_json(base: &str, model: &str, body: Value) -> (reqwest::StatusCode, Value) {
    let resp = reqwest::Client::new()
        .post(format!("{base}/v2/models/{model}/infer"))
        .json(&body)
        .send()
        .await
        .expect("infer request");
    let status = resp.status();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_continuous_batching() {
    let (server, base, _repo) = boot_with("rust_cb", "continuous_batching: true\n").await;
    let client = reqwest::Client::new();

    let first = client
        .post(format!("{base}/v2/models/rust_cb/infer"))
        .json(&json!({"max_tokens": 4}))
        .send();
    let second = client
        .post(format!("{base}/v2/models/rust_cb/infer"))
        .json(&json!({"max_tokens": 2}))
        .send();
    let (first, second) = tokio::join!(first, second);
    let first = first.expect("first cb request");
    let second = second.expect("second cb request");
    assert_eq!(first.status(), 200);
    assert_eq!(second.status(), 200);
    let first: Value = first.json().await.unwrap();
    let second: Value = second.json().await.unwrap();

    let mut counts = vec![
        first["count"].as_u64().unwrap(),
        second["count"].as_u64().unwrap(),
    ];
    counts.sort_unstable();
    assert_eq!(counts, vec![2, 4], "{first} {second}");
    assert_eq!(
        first["tokens"].as_array().unwrap().len() as u64,
        first["count"].as_u64().unwrap()
    );

    // A streaming open on a CB worker is rejected instead of hanging.
    let resp = client
        .post(format!("{base}/v2/models/rust_cb/events"))
        .json(&json!({"max_tokens": 2}))
        .send()
        .await
        .expect("cb stream request");
    let status = resp.status();
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("cb stream error did not close")
        .unwrap();
    assert!(
        status.is_client_error()
            || status.is_server_error()
            || body.contains("continuous-batching")
            || body.contains("not implemented"),
        "CB workers reject streams: {status} {body}"
    );

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_pushes_decoupled_chunks_then_done() {
    let (server, base) = boot("rust_decoupled").await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{base}/v2/models/rust_decoupled/decoupled"))
        .json(&json!({"decoupled": 3}))
        .send()
        .await
        .expect("decoupled request");
    assert_eq!(resp.status(), 200);
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("decoupled stream did not close")
        .unwrap();
    let chunks: Vec<Value> = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|data| serde_json::from_str::<Value>(data).ok())
        .collect();
    assert_eq!(chunks.len(), 3, "3 pushed chunks; body: {body}");
    for (index, chunk) in chunks.iter().enumerate() {
        assert_eq!(chunk["chunk"], json!(index));
    }

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_bidi_sessions_over_grpc() {
    use lite_server::proto::liteserver as pb;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use tokio_stream::wrappers::ReceiverStream;

    let (server, _base, grpc_port) = boot_with_grpc("rust_bidi", "").await;
    let mut client = LiteServerClient::connect(format!("http://127.0.0.1:{grpc_port}"))
        .await
        .expect("grpc connect");

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let stream_id = "rust-bidi-1".to_string();
    tx.send(pb::BidiChunk {
        stream_id: stream_id.clone(),
        payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
            model_name: "rust_bidi".to_string(),
            version: "1".to_string(),
            initial_data: bytes::Bytes::from_static(br#"{"hello":1}"#),
            sequence_id: None,
            headers: Default::default(),
        })),
    })
    .await
    .unwrap();
    tx.send(pb::BidiChunk {
        stream_id: stream_id.clone(),
        payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
            data: bytes::Bytes::from_static(b"hi"),
        })),
    })
    .await
    .unwrap();
    tx.send(pb::BidiChunk {
        stream_id: stream_id.clone(),
        payload: Some(pb::bidi_chunk::Payload::Close(pb::BidiClose {})),
    })
    .await
    .unwrap();
    drop(tx);

    let response = client
        .bidi_stream(ReceiverStream::new(rx))
        .await
        .expect("bidi stream");
    let mut response = response.into_inner();
    let mut data = Vec::new();
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(15), response.message())
        .await
        .expect("bidi frame timeout")
        .expect("bidi stream error")
    {
        match frame.payload {
            Some(pb::bidi_chunk::Payload::Data(chunk)) => {
                data.push(serde_json::from_slice::<Value>(&chunk.data).unwrap())
            }
            Some(pb::bidi_chunk::Payload::Close(_)) | None => break,
            _ => {}
        }
    }

    assert_eq!(
        data.len(),
        3,
        "open echo, chunk echo, close marker: {data:?}"
    );
    assert_eq!(data[0]["open"]["hello"], json!(1));
    assert_eq!(data[1]["chunk"], json!("hi"));
    assert_eq!(data[2]["closed"], json!(true));

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_custom_routes_and_ctx_server() {
    let (server, base, repo) = boot_with("rust_routes", "").await;
    add_rust_model(&repo, "rust_routes_target");
    let client = reqwest::Client::new();

    // Load the proxy target through the same repository.
    let resp = client
        .post(format!(
            "{base}/v2/repository/models/rust_routes_target/versions/1/load"
        ))
        .send()
        .await
        .expect("load proxy target");
    assert_eq!(resp.status(), 200, "{:?}", resp.text().await);
    wait_model_ready(&base, "rust_routes_target").await;

    // Unary custom route.
    let resp = client
        .get(format!("{base}/v2/models/rust_routes/echo/status"))
        .send()
        .await
        .expect("custom route");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, json!({"status": "ok"}));

    // Streaming custom route: start + chunks + done.
    let resp = client
        .get(format!("{base}/v2/models/rust_routes/echo/stream"))
        .send()
        .await
        .expect("streaming custom route");
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(
        content_type.contains("text/event-stream"),
        "expected SSE, got {content_type}"
    );
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("route stream did not close")
        .unwrap();
    let chunks: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("data: "))
        .collect();
    assert_eq!(chunks.len(), 3, "3 route chunks; body: {body}");
    for (index, line) in chunks.iter().enumerate() {
        let chunk: Value =
            serde_json::from_str(line.strip_prefix("data: ").unwrap()).expect("chunk JSON");
        assert_eq!(chunk["chunk"], json!(index));
    }

    // `ctx.server` cross-model inference.
    let resp = client
        .post(format!("{base}/v2/models/rust_routes/echo/proxy"))
        .json(&json!({
            "model": "rust_routes_target",
            "input": {"input": 21}
        }))
        .send()
        .await
        .expect("proxy route");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, json!({"output": 42}), "{body}");

    // Self-inference is rejected instead of deadlocking the single worker.
    let resp = client
        .post(format!("{base}/v2/models/rust_routes/echo/proxy"))
        .json(&json!({
            "model": "rust_routes",
            "input": {"input": 1}
        }))
        .send()
        .await
        .expect("self proxy route");
    assert_eq!(resp.status(), 400, "self-inference is a client error");
    let body: Value = resp.json().await.unwrap();
    let message = body["error"]["message"]
        .as_str()
        .or_else(|| body["error"].as_str())
        .unwrap_or_default();
    assert!(message.contains("must not infer its own model"), "{body}");

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_health_reports_a_healthy_worker() {
    let (server, base) = boot("rust_health").await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{base}/v2/models/rust_health/health"))
        .send()
        .await
        .expect("health request");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["healthy_workers"], json!(1), "{body}");
    assert_eq!(body["total_workers"], json!(1), "{body}");
    assert_eq!(body["workers"][0]["healthy"], json!(true), "{body}");

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_runs_warmup_before_ready() {
    let (server, base, _repo) = boot_with(
        "rust_warmup",
        "policies:\n\
           warmup:\n\
             enabled: true\n\
             samples:\n\
               - input_ref: warmup/input.json\n\
                 iterations: 1\n",
    )
    .await;

    // Readiness is published only after warmup finishes, so a successful
    // inference here proves the warmup request ran through the Rust worker.
    let (status, body) = infer_json(&base, "rust_warmup", json!({"input": 3})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["output"], json!(6));

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_hot_swaps_weights_without_restart() {
    // The default pattern is `*.py` (Python source); a Rust backend declares
    // the weight/config files it can hot-swap.
    let (server, base, repo) = boot_with(
        "rust_hot",
        "hot_reload: true\nhot_reload_patterns: [worker.toml]\n",
    )
    .await;

    let (status, body) = infer_json(
        &base,
        "rust_hot",
        json!({"input": 1, "include_generation": true}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["generation"], json!(0));

    std::fs::write(
        repo.join("rust_hot/1/worker.toml"),
        "name = \"echo\"\nweights_version = \"2\"\n",
    )
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut generation = 0;
    while tokio::time::Instant::now() < deadline {
        let (status, body) = infer_json(
            &base,
            "rust_hot",
            json!({"input": 1, "include_generation": true}),
        )
        .await;
        if status == 200 {
            generation = body["generation"].as_u64().unwrap_or_default();
            if generation >= 1 {
                break;
            }
        }
        sleep(Duration::from_millis(250)).await;
    }
    assert!(
        generation >= 1,
        "on_file_changed must refresh the backend in place; generation stayed {generation}"
    );

    // Still serving: the reload did not restart the worker.
    let (status, _) = infer_json(&base, "rust_hot", json!({"input": 2})).await;
    assert_eq!(status, 200);

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_contains_backend_panics_per_request() {
    let (server, base) = boot("rust_panic").await;

    let (status, body) = infer_json(&base, "rust_panic", json!({"panic": true})).await;
    assert_eq!(status, 500, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("backend panicked"),
        "a contained panic must surface as a backend error: {body}"
    );

    // The panic did not take the worker down.
    let (status, body) = infer_json(&base, "rust_panic", json!({"input": 4})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["output"], json!(8));

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_survives_max_requests_recycle() {
    let (server, base, _repo) =
        boot_with("rust_recycle", "max_requests: 1\nmax_requests_jitter: 0\n").await;

    let (status, body) = infer_json(&base, "rust_recycle", json!({"input": 1})).await;
    assert_eq!(status, 200, "{body}");

    // The worker is recycled after the first request; give the stop+spawn
    // window time to complete, then the replacement must serve without a
    // manual reload.
    sleep(Duration::from_secs(2)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let (status, body) = infer_json(&base, "rust_recycle", json!({"input": 2})).await;
        if status == 200 {
            assert_eq!(body["output"], json!(4));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "recycled worker never served; last status {status}: {body}"
        );
        sleep(Duration::from_millis(250)).await;
    }

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_the_typed_openai_surface() {
    let (server, base) = boot("rust_openai").await;
    let client = reqwest::Client::new();

    let response = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "rust_openai",
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .expect("chat request");
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.expect("chat response JSON");
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["model"], "rust_openai");
    assert_eq!(body["choices"][0]["message"]["content"], "echo:hi");
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert_eq!(body["usage"]["total_tokens"], 2);

    let stream = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "rust_openai",
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .expect("stream request")
        .text()
        .await
        .expect("stream body");
    assert!(stream.contains("\"role\":\"assistant\""), "{stream}");
    assert!(stream.contains("\"content\":\"a\""), "{stream}");
    assert!(stream.contains("\"finish_reason\":\"stop\""), "{stream}");
    assert!(stream.contains("\"usage\""), "{stream}");
    assert!(stream.contains("data: [DONE]"), "{stream}");

    let completion: Value = client
        .post(format!("{base}/v1/completions"))
        .json(&json!({"model": "rust_openai", "prompt": "hi"}))
        .send()
        .await
        .expect("completion request")
        .json()
        .await
        .expect("completion JSON");
    assert_eq!(completion["object"], "text_completion");
    assert_eq!(completion["choices"][0]["text"], "echo:hi");

    let embedding: Value = client
        .post(format!("{base}/v1/embeddings"))
        .json(&json!({"model": "rust_openai", "input": ["a"]}))
        .send()
        .await
        .expect("embedding request")
        .json()
        .await
        .expect("embedding JSON");
    assert_eq!(embedding["object"], "list");
    assert_eq!(embedding["data"][0]["embedding"], json!([0.1, 0.2]));

    drop(server);
}
