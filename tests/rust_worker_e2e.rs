//! End-to-end coverage for the Rust worker backend (W7/W8/W9).
//!
//! Boots the real core with `backend: rust`, loads the `echo-worker` reference
//! backend built from `crates/lite-server-worker`, and exercises the same HTTP
//! surface a Python worker serves.

#![cfg(unix)]

use serde_json::{json, Value};
use serial_test::serial;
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
    assert!(
        candidate.is_file(),
        "missing {} — build it with `cargo build -p lite-server-worker --bin echo-worker`",
        candidate.display()
    );
    candidate
}

fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(19500);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn unique_repo(model: &str, max_batch_size: u32, batch_timeout: f32, stream: bool) -> PathBuf {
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
    std::fs::write(version_dir.join("worker.toml"), "name = \"echo\"\n").unwrap();
    std::fs::write(
        version_dir.join("config.yaml"),
        format!(
            "backend: rust\n\
             backend_manifest: worker.toml\n\
             backend_executable: bin/echo-worker\n\
             max_batch_size: {max_batch_size}\n\
             batch_timeout: {batch_timeout}\n\
             stream: {stream}\n\
             accelerator: cpu\n\
             devices: 1\n\
             workers_per_device: 1\n"
        ),
    )
    .unwrap();
    let destination = version_dir.join("bin/echo-worker");
    std::fs::copy(echo_worker_bin(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
    repo
}

struct ServerGuard(Option<Child>);

impl ServerGuard {
    fn start(args: &[&str]) -> Self {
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
        Self(Some(cmd.spawn().expect("start server")))
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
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

async fn boot_with(
    model: &str,
    max_batch_size: u32,
    batch_timeout: f32,
    stream: bool,
) -> (ServerGuard, String) {
    let port = next_test_port();
    let repo = unique_repo(model, max_batch_size, batch_timeout, stream);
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
    (server, base)
}

async fn boot(model: &str) -> (ServerGuard, String) {
    boot_with(model, 1, 0.0, false).await
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_unary_and_reports_ready() {
    let (server, base) = boot("rust_echo").await;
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
}

#[tokio::test]
#[serial]
async fn rust_worker_serves_aggregated_batch() {
    let (server, base) = boot_with("rust_batch", 2, 0.2, false).await;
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
    let (server, base) = boot_with("rust_stream", 1, 0.0, true).await;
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
