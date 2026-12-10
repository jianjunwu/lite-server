// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Runtime parity: one core, a Python worker and a Rust worker, one wire.
//!
//! Boots both runtimes with the same deterministic OpenAI model and compares
//! the normalized responses for unary and streamed chat, text completions, and
//! embeddings. Non-deterministic fields (`id`, `created`, `model`) are stripped
//! before comparison; everything else must match exactly.

#![cfg(unix)]

mod common;

use common::process_guard::{assert_no_repo_processes, TestServer};
use futures::StreamExt;
use lite_server::proto::liteserver as pb;
use lite_server::proto::liteserver::{
    lite_server_client::LiteServerClient, BatchInferRequest, InferRequest,
};
use lite_server::streaming::lpm;
use serde_json::{json, Value};
use serial_test::serial;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::time::sleep;

// Fixture sources moved to keep this file under the size ratchet.
include!("parity/models.rs");

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn core_binary() -> PathBuf {
    project_root().join("target/debug/lite-server-core")
}

fn echo_worker_binary() -> PathBuf {
    let path = project_root()
        .join("target")
        .join("debug")
        .join("echo-worker");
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

/// Port block 20200-20299 (teardown_marker_test owns 20100-20199).
fn next_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(20200);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 20300, "parity port range 20200-20299 exhausted");
    p
}

/// Write a Rust-backend model version: manifest, config, and the reference
/// worker binary copied in as the declared executable.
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
    let repo =
        std::env::temp_dir().join(format!("lite-server-parity-{}-{nanos}", std::process::id()));

    write_echo_models(&repo);

    // Continuous-batching models are separate: enabling CB changes the whole
    // request pipeline for a version and would hide the unary/OpenAI paths.
    // max_batch_size stays 1 (py_cb's default too): with a larger value the
    // core's scheduler would merge concurrent requests into one Batch frame,
    // which a CB worker serves through the per-item predict fallback instead
    // of the CB add path the cb_sequence_context probe exercises.
    let python_cb = repo.join("py_cb").join("1");
    std::fs::create_dir_all(&python_cb).unwrap();
    std::fs::write(python_cb.join("model.py"), MODEL_CB_PY).unwrap();
    std::fs::write(python_cb.join("config.yaml"), "continuous_batching: true\n").unwrap();
    write_rust_model(
        &repo,
        "rust_cb",
        "max_batch_size: 1\nbatch_timeout: 0.0\ncontinuous_batching: true\n",
    );

    // Custom routes get their own models: the route pipeline validates the
    // callback surface, and a global data callback with decode/predict hooks
    // is not allowed on a model that also declares routes.
    let python_routes = repo.join("py_routes").join("1");
    std::fs::create_dir_all(&python_routes).unwrap();
    std::fs::write(python_routes.join("model.py"), MODEL_ROUTE_PY).unwrap();
    std::fs::write(
        python_routes.join("config.yaml"),
        "hot_reload: true\nhot_reload_patterns:\n  - \"*\"\n",
    )
    .unwrap();
    write_rust_model(
        &repo,
        "rust_routes",
        "max_batch_size: 1\nbatch_timeout: 0.0\nhot_reload: true\nhot_reload_patterns: [\"*\"]\n",
    );

    // Bidi lives on its own models: in the Python worker, a class that
    // implements `bidi_stream` routes every stream open through the bidi
    // session, which would hide the `stream_predict` path on the main model.
    let python_bidi = repo.join("py_bidi").join("1");
    std::fs::create_dir_all(&python_bidi).unwrap();
    std::fs::write(python_bidi.join("model.py"), MODEL_BIDI_PY).unwrap();
    write_rust_model(
        &repo,
        "rust_bidi",
        "max_batch_size: 1\nbatch_timeout: 0.0\n",
    );
    repo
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

async fn boot() -> (TestServer, String, u16, PathBuf) {
    let port = next_port();
    let grpc_port = next_port();
    let repo = unique_repo();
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
        .env("LITESERVER_DIE_WITH_PARENT", "1");
    if let Some(python) = python_interpreter() {
        command.env("LITESERVER_PYTHON", python);
    }
    // Keep the core in its own group for forced teardown; normal shutdown is
    // driven through the supervisor so detached workers are reaped too.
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
    for model in [
        "py_echo",
        "rust_echo",
        "py_cb",
        "rust_cb",
        "py_bidi",
        "rust_bidi",
        "py_routes",
        "rust_routes",
    ] {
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
    (TestServer::new(child, repo.clone()), base, grpc_port, repo)
}

async fn grpc_batch(port: u16, model: &str) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut client = loop {
        match LiteServerClient::connect(format!("http://127.0.0.1:{port}")).await {
            Ok(client) => break client,
            Err(error) if tokio::time::Instant::now() < deadline => {
                let _ = error;
                sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("connect gRPC: {error}"),
        }
    };
    let request = tonic::Request::new(BatchInferRequest {
        model_name: model.to_string(),
        version: "1".to_string(),
        items: vec![
            bytes::Bytes::from_static(br#"{"input":1}"#),
            bytes::Bytes::from_static(br#"{"input":2}"#),
            bytes::Bytes::from_static(br#"{"input":3}"#),
        ],
        headers: Default::default(),
    });
    let response = client
        .batch_infer(request)
        .await
        .expect("batch infer")
        .into_inner();
    response
        .items
        .into_iter()
        .map(|item| serde_json::from_slice(&item.data).expect("batch item JSON"))
        .collect()
}

async fn grpc_metrics(port: u16, model: &str) -> pb::Metrics {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut client = loop {
        match LiteServerClient::connect(format!("http://127.0.0.1:{port}")).await {
            Ok(client) => break client,
            Err(_) if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("connect gRPC: {error}"),
        }
    };
    let request = tonic::Request::new(InferRequest {
        model_name: model.to_string(),
        version: "1".to_string(),
        data: bytes::Bytes::from_static(br#"{"input":1}"#),
        headers: Default::default(),
        sequence_id: None,
    });
    let response = client
        .infer(request)
        .await
        .expect("gRPC infer")
        .into_inner();
    if response.metrics.is_none() {
        eprintln!(
            "grpc {model}: status={:?} data={:?} metrics={:?}",
            response.status, response.data, response.metrics
        );
    }
    response.metrics.expect("response metrics")
}

async fn lifecycle_state(client: &reqwest::Client, base: &str, model: &str) -> Value {
    client
        .get(format!("{base}/v2/models/{model}/echo/lifecycle"))
        .send()
        .await
        .expect("lifecycle request")
        .json()
        .await
        .expect("lifecycle JSON")
}

async fn wait_lifecycle(
    client: &reqwest::Client,
    base: &str,
    model: &str,
    predicate: impl Fn(&Value) -> bool,
    timeout: Duration,
) -> Value {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let state = lifecycle_state(client, base, model).await;
        if predicate(&state) {
            return state;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("{model} lifecycle did not converge: {state}");
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Drive one h2 bidi session and return the JSON worker frames.
async fn h2_bidi(base: &str, model: &str) -> Vec<Value> {
    let client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .expect("h2 client");
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(8);
    let frame = |payload| pb::BidiChunk {
        stream_id: "h2-1".to_string(),
        payload: Some(payload),
    };
    let frames = vec![
        lpm::encode_frame(&frame(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
            model_name: model.to_string(),
            version: "1".to_string(),
            initial_data: bytes::Bytes::from_static(br#"{"hello":"world"}"#),
            ..Default::default()
        }))),
        lpm::encode_frame(&frame(pb::bidi_chunk::Payload::Data(pb::BidiData {
            data: bytes::Bytes::from_static(br#"{"text":"hi"}"#),
        }))),
        lpm::encode_frame(&frame(pb::bidi_chunk::Payload::Close(pb::BidiClose {}))),
    ];
    tokio::spawn(async move {
        for frame in frames {
            if tx.send(Ok(frame)).await.is_err() {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    });

    let response = tokio::time::timeout(
        Duration::from_secs(10),
        client
            .post(format!("{base}/v2/models/{model}/bidi"))
            .header("content-type", "application/x-lite-bidi")
            .body(reqwest::Body::wrap_stream(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
            .send(),
    )
    .await
    .expect("h2 bidi request timed out")
    .expect("h2 bidi request");
    assert_eq!(response.status(), 200);

    let mut stream = response.bytes_stream();
    let mut buffer = bytes::BytesMut::new();
    let mut values = Vec::new();
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("h2 bidi body timed out")
    {
        buffer.extend_from_slice(&chunk.expect("h2 body"));
        while let Some(frame) = lpm::try_decode_frame(&mut buffer).expect("LPM frame") {
            match frame.payload {
                Some(pb::bidi_chunk::Payload::Data(data)) => {
                    values.push(serde_json::from_slice(&data.data).expect("bidi worker frame JSON"))
                }
                Some(pb::bidi_chunk::Payload::Close(_)) => return values,
                Some(pb::bidi_chunk::Payload::Error(error)) => {
                    panic!("bidi error frame: {error:?}")
                }
                _ => {}
            }
        }
    }
    panic!("bidi stream ended without a close frame");
}

/// Strip server-owned, runtime-specific fields before comparison.
fn normalize(mut value: Value) -> Value {
    match &mut value {
        Value::Object(map) => {
            for field in ["id", "created", "model"] {
                map.remove(field);
            }
            for child in map.values_mut() {
                *child = normalize(child.clone());
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                *item = normalize(item.clone());
            }
        }
        _ => {}
    }
    value
}

async fn unary(client: &reqwest::Client, base: &str, path: &str, body: Value) -> Value {
    let response = client
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .expect("unary request");
    assert_eq!(
        response.status(),
        200,
        "{path}: {:?}",
        response.text().await
    );
    response.json().await.expect("JSON body")
}

async fn stream(client: &reqwest::Client, base: &str, path: &str, body: Value) -> Vec<Value> {
    let response = client
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .expect("stream request");
    let status = response.status();
    let text = response.text().await.expect("stream body");
    assert_eq!(status, 200, "{path}: {status}: {text}");
    text.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
        .map(|data| serde_json::from_str(data).expect("SSE JSON frame"))
        .collect()
}

#[tokio::test]
#[serial]
async fn python_and_rust_workers_produce_the_same_openai_wire() {
    let (server, base, grpc_port, repo) = boot().await;
    let client = reqwest::Client::new();

    // Native unary: both runtimes double the input.
    let python = unary(
        &client,
        &base,
        "/v2/models/py_echo/infer",
        json!({"input": 21}),
    )
    .await;
    let rust = unary(
        &client,
        &base,
        "/v2/models/rust_echo/infer",
        json!({"input": 21}),
    )
    .await;
    assert_eq!(python, rust, "native unary wire diverged");
    assert_eq!(python["output"], 42);

    // Parsed model config: both runtimes read the same custom keys from
    // their version config.yaml (Python `self.config`, Rust
    // `WorkerConfig::settings`).
    assert_custom_config_parity(&client, &base).await;

    // Response helpers: identical raw text/html/redirect wire.
    assert_response_helpers_parity(&base).await;

    // Raw tensor responses: identical octet-stream body and dtype/shape headers.
    assert_tensor_raw_parity(&base).await;

    // Built-in JSON Schema validator: identical statuses and stable error
    // fields for valid/invalid input, invalid output, and non-JSON passthrough.
    assert_json_schema_parity(&client, &base).await;
    assert_error_matrix_parity(&client, &base).await;

    // Handshake tensor metadata flows into the KServe model-metadata
    // endpoints for both runtimes (py_echo declares via LitAPI.metadata(),
    // rust_echo via the Backend::metadata fixture declaration).
    let expected_tensors = json!([{"name": "input", "datatype": "INT64", "shape": [-1]}]);
    let expected_outputs = json!([{"name": "output", "datatype": "INT64", "shape": [-1]}]);
    for model in ["py_echo", "rust_echo"] {
        let body: Value = client
            .get(format!("{base}/v2/models/{model}"))
            .send()
            .await
            .expect("model metadata request")
            .json()
            .await
            .expect("model metadata JSON");
        assert_eq!(body["inputs"], expected_tensors, "{model} inputs");
        assert_eq!(body["outputs"], expected_outputs, "{model} outputs");
    }
    let body: Value = client
        .get(format!("{base}/v2/models/py_echo/versions/1"))
        .send()
        .await
        .expect("versioned model metadata request")
        .json()
        .await
        .expect("versioned model metadata JSON");
    assert_eq!(body["inputs"], expected_tensors);
    assert_eq!(body["outputs"], expected_outputs);

    // No declaration → the endpoints keep returning empty arrays.
    let body: Value = client
        .get(format!("{base}/v2/models/py_cb"))
        .send()
        .await
        .expect("undeclared model metadata request")
        .json()
        .await
        .expect("undeclared model metadata JSON");
    assert_eq!(body["inputs"], json!([]));
    assert_eq!(body["outputs"], json!([]));

    // Sequence affinity and trace propagation reach both runtimes.
    let python: Value = client
        .post(format!("{base}/v2/models/py_echo/infer"))
        .header("x-sequence-id", "seq-42")
        .header("x-parity-meta", "shared")
        .json(&json!({"input": 1, "include_meta": true}))
        .send()
        .await
        .expect("python meta request")
        .json()
        .await
        .expect("python meta JSON");
    let rust: Value = client
        .post(format!("{base}/v2/models/rust_echo/infer"))
        .header("x-sequence-id", "seq-42")
        .header("x-parity-meta", "shared")
        .json(&json!({"input": 1, "include_meta": true}))
        .send()
        .await
        .expect("rust meta request")
        .json()
        .await
        .expect("rust meta JSON");
    assert_eq!(python["sequence_id"], "seq-42");
    assert_eq!(rust["sequence_id"], "seq-42");
    assert_eq!(python["header"], "shared");
    assert_eq!(rust["header"], "shared");
    assert_eq!(
        python["sequence_start"],
        Value::Null,
        "a native request carries no lifecycle markers"
    );
    assert_eq!(python, rust, "sequence/meta wire diverged");

    // Triton sequence-lifecycle markers: start/middle/end through the KServe
    // parameters, pinned by the shared fixture on both runtimes.
    assert_sequence_lifecycle_parity(&client, &base).await;

    // Native stream: ordered chunks.
    let python = stream(
        &client,
        &base,
        "/v2/models/py_echo/events",
        json!({"input": 1}),
    )
    .await;
    let rust = stream(
        &client,
        &base,
        "/v2/models/rust_echo/events",
        json!({"input": 1}),
    )
    .await;
    assert_eq!(python, rust, "native stream wire diverged");
    assert_eq!(python.len(), 3);

    // Decoupled push stream.
    let python = stream(
        &client,
        &base,
        "/v2/models/py_echo/decoupled",
        json!({"input": 1}),
    )
    .await;
    let rust = stream(
        &client,
        &base,
        "/v2/models/rust_echo/decoupled",
        json!({"input": 1}),
    )
    .await;
    assert_eq!(python, rust, "decoupled stream wire diverged");
    assert_eq!(python.len(), 3);

    // Unary chat.
    let python = normalize(
        unary(
            &client,
            &base,
            "/v1/chat/completions",
            json!({"model": "py_echo", "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await,
    );
    let rust = normalize(
        unary(
            &client,
            &base,
            "/v1/chat/completions",
            json!({"model": "rust_echo", "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await,
    );
    assert_eq!(python, rust, "unary chat wire diverged");
    assert_eq!(python["choices"][0]["message"]["content"], "echo:hi");

    // Tool calls, structured outputs, and logprobs pass through identically.
    for extra in [
        json!({"tools": [{"type": "function", "function": {"name": "lookup"}}]}),
        json!({"response_format": {"type": "json_object"}}),
        json!({"logprobs": true}),
    ] {
        let mut python_body = json!({
            "model": "py_echo",
            "messages": [{"role": "user", "content": "hi"}],
        });
        let mut rust_body = json!({
            "model": "rust_echo",
            "messages": [{"role": "user", "content": "hi"}],
        });
        for (key, value) in extra.as_object().unwrap() {
            python_body[key] = value.clone();
            rust_body[key] = value.clone();
        }
        let python = normalize(unary(&client, &base, "/v1/chat/completions", python_body).await);
        let rust = normalize(unary(&client, &base, "/v1/chat/completions", rust_body).await);
        assert_eq!(python, rust, "chat extra {extra} diverged");
    }

    // Streamed tool-call deltas.
    let python = stream(
        &client,
        &base,
        "/v1/chat/completions",
        json!({
            "model": "py_echo", "stream": true,
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "lookup"}}],
        }),
    )
    .await
    .into_iter()
    .map(normalize)
    .collect::<Vec<_>>();
    let rust = stream(
        &client,
        &base,
        "/v1/chat/completions",
        json!({
            "model": "rust_echo", "stream": true,
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "lookup"}}],
        }),
    )
    .await
    .into_iter()
    .map(normalize)
    .collect::<Vec<_>>();
    assert_eq!(python, rust, "tool-call stream diverged");

    // Streamed chat, including the usage-only chunk.
    let python = stream(
        &client,
        &base,
        "/v1/chat/completions",
        json!({
            "model": "py_echo", "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hi"}],
        }),
    )
    .await
    .into_iter()
    .map(normalize)
    .collect::<Vec<_>>();
    let rust = stream(
        &client,
        &base,
        "/v1/chat/completions",
        json!({
            "model": "rust_echo", "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hi"}],
        }),
    )
    .await
    .into_iter()
    .map(normalize)
    .collect::<Vec<_>>();
    assert_eq!(python, rust, "chat stream wire diverged");

    // Unary completion.
    let python = normalize(
        unary(
            &client,
            &base,
            "/v1/completions",
            json!({"model": "py_echo", "prompt": "hi"}),
        )
        .await,
    );
    let rust = normalize(
        unary(
            &client,
            &base,
            "/v1/completions",
            json!({"model": "rust_echo", "prompt": "hi"}),
        )
        .await,
    );
    assert_eq!(python, rust, "completion wire diverged");
    assert_eq!(python["choices"][0]["text"], "echo:hi");

    // Streamed completion.
    let python = stream(
        &client,
        &base,
        "/v1/completions",
        json!({"model": "py_echo", "stream": true, "prompt": "hi"}),
    )
    .await
    .into_iter()
    .map(normalize)
    .collect::<Vec<_>>();
    let rust = stream(
        &client,
        &base,
        "/v1/completions",
        json!({"model": "rust_echo", "stream": true, "prompt": "hi"}),
    )
    .await
    .into_iter()
    .map(normalize)
    .collect::<Vec<_>>();
    assert_eq!(python, rust, "completion stream wire diverged");

    // Embeddings.
    let python = normalize(
        unary(
            &client,
            &base,
            "/v1/embeddings",
            json!({"model": "py_echo", "input": ["a"]}),
        )
        .await,
    );
    let rust = normalize(
        unary(
            &client,
            &base,
            "/v1/embeddings",
            json!({"model": "rust_echo", "input": ["a"]}),
        )
        .await,
    );
    assert_eq!(python, rust, "embedding wire diverged");
    assert_eq!(python["data"][0]["embedding"], json!([0.1, 0.2]));

    // Custom route.
    let python: Value = client
        .get(format!("{base}/v2/models/py_routes/echo/status"))
        .send()
        .await
        .expect("python route")
        .json()
        .await
        .expect("python route JSON");
    let rust: Value = client
        .get(format!("{base}/v2/models/rust_routes/echo/status"))
        .send()
        .await
        .expect("rust route")
        .json()
        .await
        .expect("rust route JSON");
    assert_eq!(python, rust, "custom route wire diverged");
    assert_eq!(python["status"], "ok");

    // Typed error mapping.
    let python = client
        .post(format!("{base}/v2/models/py_echo/infer"))
        .json(&json!({"reject": true}))
        .send()
        .await
        .expect("python error request");
    let rust = client
        .post(format!("{base}/v2/models/rust_echo/infer"))
        .json(&json!({"reject": true}))
        .send()
        .await
        .expect("rust error request");
    assert_eq!(python.status(), 400);
    assert_eq!(rust.status(), 400);
    let python: Value = python.json().await.expect("python error JSON");
    let rust: Value = rust.json().await.expect("rust error JSON");
    assert_eq!(
        normalize(python),
        normalize(rust),
        "error envelope mapping diverged"
    );

    // Data-callback order is identical.
    let callback_header = |response: &reqwest::Response| {
        response
            .headers()
            .get("x-callback-events")
            .expect("callback header")
            .to_str()
            .expect("header text")
            .to_string()
    };
    let python = callback_header(
        &client
            .post(format!("{base}/v2/models/py_echo/infer"))
            .json(&json!({"input": 7}))
            .send()
            .await
            .expect("python callback request"),
    );
    let rust = callback_header(
        &client
            .post(format!("{base}/v2/models/rust_echo/infer"))
            .json(&json!({"input": 7}))
            .send()
            .await
            .expect("rust callback request"),
    );
    assert_eq!(python, rust, "callback order diverged");
    assert_eq!(
        python,
        "before_decode_request,after_decode_request,after_predict,after_encode_response"
    );

    // Hook-level early return: both runtimes short-circuit at the same hook
    // for unary, stream, route, and batch shapes.
    assert_early_return_parity(&client, &base, grpc_port).await;

    // ctx.stage / ctx.stream_stats probes: identical tags and totals.
    assert_context_stage_stats_parity(&client, &base, grpc_port).await;

    // Lifecycle: both runtimes completed setup.
    let python = lifecycle_state(&client, &base, "py_routes").await;
    let rust = lifecycle_state(&client, &base, "rust_routes").await;
    assert_eq!(python, rust, "setup state diverged");
    assert_eq!(python["ready"], true);
    assert_eq!(python["generation"], 0);

    // Weight changes hot-swap in place in both runtimes.
    std::fs::write(repo.join("py_routes/1/weights.bin"), b"weights").unwrap();
    std::fs::write(repo.join("rust_routes/1/weights.bin"), b"weights").unwrap();
    let python = wait_lifecycle(
        &client,
        &base,
        "py_routes",
        |state| state["generation"] == 1,
        Duration::from_secs(20),
    )
    .await;
    let rust = wait_lifecycle(
        &client,
        &base,
        "rust_routes",
        |state| state["generation"] == 1,
        Duration::from_secs(20),
    )
    .await;
    assert_eq!(python, rust, "hot-swap state diverged");

    // A source change is restart-only: the Python worker restarts and its
    // setup state resets (the Rust backend has no interpreted source file).
    sleep(Duration::from_millis(3500)).await;
    let model_py = repo.join("py_routes/1/model.py");
    let mut source = std::fs::read_to_string(&model_py).unwrap();
    source.push_str("\n# source change forces a restart\n");
    std::fs::write(&model_py, source).unwrap();
    let python = wait_lifecycle(
        &client,
        &base,
        "py_routes",
        |state| state["generation"] == 0 && state["ready"] == true,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(python["ready"], true, "restarted worker must re-run setup");

    // Continuous batching: same token list and encoded response.
    let python = unary(
        &client,
        &base,
        "/v2/models/py_cb/infer",
        json!({"max_tokens": 3}),
    )
    .await;
    let rust = unary(
        &client,
        &base,
        "/v2/models/rust_cb/infer",
        json!({"max_tokens": 3}),
    )
    .await;
    assert_eq!(python, rust, "continuous-batching wire diverged");
    assert_eq!(python["count"], 3);
    assert_eq!(python["text"], "tok tok tok");

    // CB per-sequence ctx/meta/state/generated attribution (shared fixture).
    assert_cb_sequence_context_parity(&client, &base).await;

    // gRPC batch: one request, per-item typed results.
    let python = grpc_batch(grpc_port, "py_echo").await;
    let rust = grpc_batch(grpc_port, "rust_echo").await;
    assert_eq!(python, rust, "gRPC batch wire diverged");
    assert_eq!(python[0]["output"], 2);
    assert_eq!(python[2]["output"], 6);

    // Custom metric and accelerator reading ride the response metrics.
    let python = grpc_metrics(grpc_port, "py_echo").await;
    let rust = grpc_metrics(grpc_port, "rust_echo").await;
    assert_eq!(python.counters, rust.counters, "custom metric diverged");
    assert_eq!(python.accelerator, rust.accelerator, "accelerator diverged");
    assert_eq!(python.counters[0].value, 1.0);
    assert_eq!(python.accelerator[0].utilization_percent, Some(50.0));
    assert_eq!(python.accelerator[0].memory_total_bytes, Some(2048.0));

    // h2 bidi: open/chunk/close worker frames.
    let python = tokio::time::timeout(Duration::from_secs(15), h2_bidi(&base, "py_bidi"))
        .await
        .expect("python h2 bidi timed out");
    let rust = tokio::time::timeout(Duration::from_secs(15), h2_bidi(&base, "rust_bidi"))
        .await
        .expect("rust h2 bidi timed out");
    assert_eq!(python, rust, "h2 bidi frames diverged");
    assert_eq!(python[0]["open"]["hello"], "world");
    assert_eq!(python[1]["chunk"], "hi");
    assert_eq!(python[2]["closed"], true);

    drop(server);
    assert_no_repo_processes(&repo).await;
}
