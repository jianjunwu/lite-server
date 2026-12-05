// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Batch/stream fallback parity: a predict-only Python model and a
//! unary-only Rust backend must serve the same batch and streaming wire.
//!
//! The Rust side runs the `echo-worker` reference backend with
//! `ECHO_UNARY_ONLY=1`, which declares only unary inference; the runtime's
//! fallbacks (per-item predict for batch, predict-once for streaming) and
//! the fallback-upgraded capability advertisement are what these tests
//! exercise end to end against a real core.

#![cfg(unix)]

mod common;

use common::process_guard::{assert_no_repo_processes, TestServer};
use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
use lite_server::proto::liteserver::{BatchInferRequest, InferResponse};
use serde_json::{json, Value};
use serial_test::serial;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::time::sleep;

const MODEL_PLAIN_PY: &str = r#"
from lite_server import LitAPI
from lite_server.exceptions import HTTPException


class Model(LitAPI):
    def predict(self, x):
        if x.get("reject"):
            raise HTTPException(400, "rejected", error_type="invalid_request_error")
        return {"output": x["input"] * 2}
"#;

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn core_binary() -> PathBuf {
    let path = project_root().join("target/debug/lite-server-core");
    assert!(
        path.is_file(),
        "missing {}; run cargo build",
        path.display()
    );
    path
}

fn echo_worker_binary() -> PathBuf {
    let path = project_root().join("target/debug/echo-worker");
    assert!(
        path.is_file(),
        "missing {}; run cargo build",
        path.display()
    );
    path
}

fn python_interpreter() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("LITESERVER_PYTHON") {
        return Some(path.into());
    }
    let candidate = project_root().join(".venv").join("bin").join("python");
    candidate.is_file().then_some(candidate)
}

/// Port block 20900-20999 (integration_orchestration owns 20800-20899,
/// id_validation_e2e owns 21000-21099).
fn next_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(20900);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(
        p < 21000,
        "fallback parity port range 20900-20999 exhausted"
    );
    p
}

fn write_rust_model(repo: &std::path::Path, model: &str, extra_config: &str) {
    let version = repo.join(model).join("1");
    std::fs::create_dir_all(version.join("bin")).unwrap();
    std::fs::write(version.join("worker.toml"), "name = \"echo\"\n").unwrap();
    std::fs::write(
        version.join("config.yaml"),
        format!(
            "backend: rust\n\
             backend_manifest: worker.toml\n\
             backend_executable: bin/echo-worker\n\
             accelerator: cpu\n\
             devices: 1\n\
             workers_per_device: 1\n\
             {extra_config}"
        ),
    )
    .unwrap();
    let destination = version.join("bin/echo-worker");
    std::fs::copy(echo_worker_binary(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
}

fn unique_repo() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "lite-server-fallback-{}-{nanos}",
        std::process::id()
    ))
}

async fn wait_ready(base: &str, model: &str) {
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

/// Boot a core with `ECHO_UNARY_ONLY=1` in the environment (inherited by
/// every spawned echo-worker) and the given models loaded.
async fn boot(repo: PathBuf, models: &[&str]) -> (TestServer, String, u16) {
    let port = next_port();
    let grpc_port = next_port();
    let mut command = Command::new(core_binary());
    command
        .arg("serve")
        .args(["--port", &port.to_string()])
        .args(["--grpc-port", &grpc_port.to_string()])
        .args(["--model-repo", &repo.to_string_lossy()])
        .args(["--no-metrics", "--log-level", "warn"])
        .current_dir(project_root())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        // Workers inherit the core's environment: every echo-worker spawned
        // for this server runs the unary-only variant.
        .env("ECHO_UNARY_ONLY", "1");
    if let Some(python) = python_interpreter() {
        command.env("LITESERVER_PYTHON", python);
    }
    unsafe {
        command.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = command.spawn().expect("start core");

    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(resp) = client
            .get(format!("{base}/health"))
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if resp.status() == 200 {
                break;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "core did not start");
        sleep(Duration::from_millis(100)).await;
    }
    for model in models {
        let resp = client
            .post(format!(
                "{base}/v2/repository/models/{model}/versions/1/load"
            ))
            .send()
            .await
            .expect("load request");
        assert_eq!(
            resp.status(),
            200,
            "load {model} failed: {:?}",
            resp.text().await
        );
        wait_ready(&base, model).await;
    }
    (TestServer::new(child, repo), base, grpc_port)
}

async fn grpc_client(port: u16) -> LiteServerClient<tonic::transport::Channel> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match LiteServerClient::connect(format!("http://127.0.0.1:{port}")).await {
            Ok(client) => return client,
            Err(error) if tokio::time::Instant::now() < deadline => {
                let _ = error;
                sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("connect gRPC: {error}"),
        }
    }
}

async fn grpc_batch(port: u16, model: &str, items: Vec<&'static [u8]>) -> Vec<InferResponse> {
    let mut client = grpc_client(port).await;
    let request = tonic::Request::new(BatchInferRequest {
        model_name: model.to_string(),
        version: "1".to_string(),
        items: items.into_iter().map(bytes::Bytes::from_static).collect(),
        headers: Default::default(),
    });
    client
        .batch_infer(request)
        .await
        .expect("batch infer")
        .into_inner()
        .items
}

/// SSE frames of one streaming request, `[DONE]` excluded.
async fn sse(client: &reqwest::Client, base: &str, model: &str, body: Value) -> Vec<Value> {
    let response = client
        .post(format!("{base}/v2/models/{model}/events"))
        .json(&body)
        .send()
        .await
        .expect("stream request");
    let status = response.status();
    let text = response.text().await.expect("stream body");
    assert_eq!(status, 200, "{model}: {status}: {text}");
    assert!(
        text.lines().any(|line| line == "data: [DONE]"),
        "{model}: the stream must terminate with [DONE]: {text}"
    );
    text.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
        .map(|data| serde_json::from_str(data).expect("SSE JSON frame"))
        .collect()
}

#[tokio::test]
#[serial]
async fn unary_only_backend_serves_the_python_batch_and_stream_fallbacks() {
    let repo = unique_repo();
    let python_version = repo.join("py_plain").join("1");
    std::fs::create_dir_all(&python_version).unwrap();
    std::fs::write(python_version.join("model.py"), MODEL_PLAIN_PY).unwrap();
    write_rust_model(
        &repo,
        "rust_plain",
        "max_batch_size: 1\nbatch_timeout: 0.0\n",
    );
    let (server, base, grpc_port) = boot(repo.clone(), &["py_plain", "rust_plain"]).await;
    let client = reqwest::Client::new();

    // Streaming: a model without stream_predict produces one chunk + Done.
    let python = sse(&client, &base, "py_plain", json!({"input": 21})).await;
    let rust = sse(&client, &base, "rust_plain", json!({"input": 21})).await;
    assert_eq!(python, rust, "stream fallback wire diverged");
    assert_eq!(python, vec![json!({"output": 42})]);

    // Batch: one gRPC batch, per-item typed results in request order. Plain
    // success items keep Python's unset (zero) status on both runtimes.
    let items: Vec<&'static [u8]> = vec![br#"{"input":1}"#, br#"{"input":2}"#, br#"{"input":3}"#];
    let python = grpc_batch(grpc_port, "py_plain", items.clone()).await;
    let rust = grpc_batch(grpc_port, "rust_plain", items).await;
    assert_eq!(python.len(), 3);
    assert_eq!(rust.len(), 3);
    for (index, (python_item, rust_item)) in python.iter().zip(rust.iter()).enumerate() {
        let python_body: Value = serde_json::from_slice(&python_item.data).expect("python item");
        let rust_body: Value = serde_json::from_slice(&rust_item.data).expect("rust item");
        assert_eq!(python_body, rust_body, "batch item {index} diverged");
        assert_eq!(python_item.status_code, rust_item.status_code);
        assert_eq!(rust_item.status_code, 0);
    }
    let bodies: Vec<Value> = rust
        .iter()
        .map(|item| serde_json::from_slice(&item.data).unwrap())
        .collect();
    assert_eq!(
        bodies,
        vec![
            json!({"output": 2}),
            json!({"output": 4}),
            json!({"output": 6}),
        ],
        "per-item results keep the request order"
    );

    // A failing item stays an error while the others succeed, identically
    // in both runtimes.
    let items: Vec<&'static [u8]> =
        vec![br#"{"input":1}"#, br#"{"reject":true}"#, br#"{"input":3}"#];
    let python = grpc_batch(grpc_port, "py_plain", items.clone()).await;
    let rust = grpc_batch(grpc_port, "rust_plain", items).await;
    for (index, (python_item, rust_item)) in python.iter().zip(rust.iter()).enumerate() {
        let python_body: Value = serde_json::from_slice(&python_item.data).expect("python item");
        let rust_body: Value = serde_json::from_slice(&rust_item.data).expect("rust item");
        assert_eq!(python_body, rust_body, "mixed batch item {index} diverged");
    }
    assert_eq!(rust[1].status_code, 400, "the rejected item keeps its 400");
    assert_eq!(python[1].status_code, 400);

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn stream_config_loads_against_a_unary_only_backend() {
    let repo = unique_repo();
    // A unary-only backend with `stream: true` must load: the runtime
    // advertises the predict-once fallback as the stream capability, so the
    // load-time matrix and the request gate both pass unchanged.
    write_rust_model(
        &repo,
        "rust_stream_cfg",
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\n",
    );
    let (server, base, _grpc_port) = boot(repo.clone(), &["rust_stream_cfg"]).await;
    let client = reqwest::Client::new();

    let frames = sse(&client, &base, "rust_stream_cfg", json!({"input": 21})).await;
    assert_eq!(frames, vec![json!({"output": 42})]);

    drop(server);
    assert_no_repo_processes(&repo).await;
}
