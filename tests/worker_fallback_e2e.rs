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

use common::process_guard::assert_no_repo_processes;
use common::server_harness::{
    executable_path, project_root, target_dir, RunningServer, ServerConfig, TestDir,
};
use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
use lite_server::proto::liteserver::{BatchInferRequest, InferResponse};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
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

/// Locate the reference backend, building it on demand for package-scoped
/// runs (`cargo test -p lite-server`, cargo-mutants). Memoized per process;
/// Cargo's target lock serializes concurrent builds across test binaries.
fn echo_worker_binary() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let candidate = target_dir()
            .join("debug")
            .join(format!("echo-worker{}", std::env::consts::EXE_SUFFIX));
        if !candidate.is_file() {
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
        executable_path("echo-worker")
    })
    .clone()
}

fn write_rust_model(repo: &Path, model: &str, extra_config: &str) {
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

/// Boot a core with `ECHO_UNARY_ONLY=1` in the environment (inherited by
/// every spawned echo-worker) and the given models loaded.
async fn boot(dir: TestDir, repo: &Path, models: &[&str]) -> (RunningServer, String, u16) {
    let server = ServerConfig::new(repo)
        .grpc(true)
        .env("ECHO_UNARY_ONLY", "1")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    let grpc_port = server.grpc_addr().port();
    let client = reqwest::Client::new();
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
        server.wait_model_ready(model).await;
    }
    (server, base, grpc_port)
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
async fn unary_only_backend_serves_the_python_batch_and_stream_fallbacks() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    let python_version = repo.join("py_plain").join("1");
    std::fs::create_dir_all(&python_version).unwrap();
    std::fs::write(python_version.join("model.py"), MODEL_PLAIN_PY).unwrap();
    write_rust_model(
        &repo,
        "rust_plain",
        "max_batch_size: 1\nbatch_timeout: 0.0\n",
    );
    let (server, base, grpc_port) = boot(dir, &repo, &["py_plain", "rust_plain"]).await;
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
async fn stream_config_loads_against_a_unary_only_backend() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    // A unary-only backend with `stream: true` must load: the runtime
    // advertises the predict-once fallback as the stream capability, so the
    // load-time matrix and the request gate both pass unchanged.
    write_rust_model(
        &repo,
        "rust_stream_cfg",
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\n",
    );
    let (server, base, _grpc_port) = boot(dir, &repo, &["rust_stream_cfg"]).await;
    let client = reqwest::Client::new();

    let frames = sse(&client, &base, "rust_stream_cfg", json!({"input": 21})).await;
    assert_eq!(frames, vec![json!({"output": 42})]);

    drop(server);
    assert_no_repo_processes(&repo).await;
}
