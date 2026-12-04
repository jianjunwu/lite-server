// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Runtime parity: one core, a Python worker and a Rust worker, one wire.
//!
//! Boots both runtimes with the same deterministic OpenAI model and compares
//! the normalized responses for unary and streamed chat, text completions, and
//! embeddings. Non-deterministic fields (`id`, `created`, `model`) are stripped
//! before comparison; everything else must match exactly.

#![cfg(unix)]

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
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::time::sleep;

const MODEL_PY: &str = r#"
from lite_server import Callback, ChatAPI, CompletionAPI, EmbeddingAPI, LitAPI
from lite_server.exceptions import HTTPException
from lite_server.chat import (
    ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatResponse,
    ChatUsage, CompletionChoice, CompletionChunk, CompletionResponse,
    EmbeddingObject, EmbeddingResponse, EmbeddingUsage,
)


class Audit(Callback):
    def _mark(self, ctx, name):
        events = ctx.state.setdefault("audit", [])
        events.append(name)
        ctx.response_headers["x-callback-events"] = ",".join(events)

    def before_decode_request(self, ctx):
        self._mark(ctx, "before_decode_request")

    def after_decode_request(self, ctx):
        self._mark(ctx, "after_decode_request")

    def after_predict(self, ctx):
        self._mark(ctx, "after_predict")

    def after_encode_response(self, ctx):
        self._mark(ctx, "after_encode_response")


class Model(ChatAPI, CompletionAPI, EmbeddingAPI, LitAPI):
    callbacks = (Audit(),)
    CHAT_CAPABILITIES = {
        "tools": True,
        "structured_outputs": True,
        "logprobs": True,
    }

    def setup(self, device):
        self._hits = self.register_metric("parity_hits", "counter")

    def metadata(self):
        return {
            "inputs": [{"name": "input", "datatype": "INT64", "shape": [-1]}],
            "outputs": [{"name": "output", "datatype": "INT64", "shape": [-1]}],
        }

    def _report(self):
        self.report_metric(self._hits, 1)
        self.report_accelerator_metrics(
            "cpu:0",
            "cpu",
            utilization_percent=50.0,
            memory_used_bytes=1024,
            memory_total_bytes=2048,
        )

    def predict(self, x, ctx=None):
        self._report()
        if isinstance(x, list):
            return [
                {"output": item["input"] * 2, "batch_size": len(x)}
                for item in x
            ]
        if x.get("reject"):
            raise HTTPException(400, "rejected", error_type="invalid_request_error")
        output = {"output": x["input"] * 2}
        if x.get("include_meta"):
            output["sequence_id"] = ctx.meta.headers.get("x-sequence-id")
            output["header"] = ctx.meta.headers.get("x-parity-meta")
        return output

    def batch(self, inputs):
        return inputs

    def unbatch(self, outputs):
        return outputs

    async def stream_predict(self, x, ctx=None):
        for index in range(3):
            yield {"chunk": index}

    async def predict_decoupled(self, data, sender, ctx=None):
        for index in range(3):
            await sender.send({"chunk": index})
        await sender.close()

    async def chat(self, request, ctx=None):
        text = request.messages[-1].content
        tool_calls = None
        logprobs = None
        if request.extra.get("logprobs"):
            logprobs = {"content": [{"token": "hi", "logprob": -0.1}]}
        if request.extra.get("tools"):
            content = None
            finish = "tool_calls"
            tool_calls = [{
                "id": "call_1",
                "type": "function",
                "function": {"name": "lookup", "arguments": '{"q":"hi"}'},
            }]
        elif (request.extra.get("response_format") or {}).get("type") == "json_object":
            content = '{"answer":"hi"}'
            finish = "stop"
        else:
            content = f"echo:{text}"
            finish = "stop"
        return ChatResponse(
            id="", created=0, model="",
            choices=[ChatChoice(
                index=0,
                message=ChatMessage(
                    role="assistant", content=content, tool_calls=tool_calls
                ),
                finish_reason=finish,
                logprobs=logprobs,
            )],
            usage=ChatUsage.of(1, 1),
        )

    async def chat_stream(self, request, ctx=None):
        logprobs = None
        if request.extra.get("logprobs"):
            logprobs = {"content": [{"token": "hi", "logprob": -0.1}]}
        if request.extra.get("tools"):
            yield ChatChunk(id="", created=0, model="", choices=[ChatChunkChoice(
                index=0,
                delta=ChatDelta(tool_calls=[{
                    "index": 0,
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": ""},
                }]),
                logprobs=logprobs,
            )])
            yield ChatChunk(id="", created=0, model="", choices=[ChatChunkChoice(
                index=0,
                delta=ChatDelta(tool_calls=[{
                    "index": 0,
                    "function": {"arguments": '{"q":"hi"}'},
                }]),
                finish_reason="tool_calls",
                logprobs=logprobs,
            )], usage=ChatUsage.of(1, 2))
            return
        structured = (
            (request.extra.get("response_format") or {}).get("type")
            == "json_object"
        )
        for index, content in enumerate(
            ['{"answer":"hi"}', ""] if structured else ["a", "b"]
        ):
            yield ChatChunk(id="", created=0, model="", choices=[ChatChunkChoice(
                index=0,
                delta=ChatDelta(content=content),
                finish_reason="stop" if index == 1 else None,
                logprobs=logprobs,
            )], usage=ChatUsage.of(1, 2) if index == 1 else None)

    async def completion(self, request, ctx=None):
        return CompletionResponse(
            id="", created=0, model="",
            choices=[CompletionChoice(
                index=0, text=f"echo:{request.prompt}", finish_reason="stop")],
            usage=ChatUsage.of(1, 2),
        )

    async def completion_stream(self, request, ctx=None):
        yield CompletionChunk(id="", created=0, model="", choices=[
            CompletionChoice(index=0, text="echo", finish_reason="stop")],
            usage=ChatUsage.of(1, 1))

    async def embeddings(self, request, ctx=None):
        return EmbeddingResponse(
            model="",
            data=[EmbeddingObject(index=0, embedding=[0.1, 0.2])],
            usage=EmbeddingUsage(prompt_tokens=1, total_tokens=1),
        )
"#;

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

fn unique_repo() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let repo =
        std::env::temp_dir().join(format!("lite-server-parity-{}-{nanos}", std::process::id()));

    let python_version = repo.join("py_echo").join("1");
    std::fs::create_dir_all(&python_version).unwrap();
    std::fs::write(python_version.join("model.py"), MODEL_PY).unwrap();

    let rust_version = repo.join("rust_echo").join("1");
    std::fs::create_dir_all(rust_version.join("bin")).unwrap();
    std::fs::write(rust_version.join("worker.toml"), "name = \"echo\"\n").unwrap();
    std::fs::write(
        rust_version.join("config.yaml"),
        "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/echo-worker\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: true\n",
    )
    .unwrap();
    let destination = rust_version.join("bin/echo-worker");
    std::fs::copy(echo_worker_binary(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();

    // Continuous-batching models are separate: enabling CB changes the whole
    // request pipeline for a version and would hide the unary/OpenAI paths.
    let python_cb = repo.join("py_cb").join("1");
    std::fs::create_dir_all(&python_cb).unwrap();
    std::fs::write(python_cb.join("model.py"), MODEL_CB_PY).unwrap();
    std::fs::write(python_cb.join("config.yaml"), "continuous_batching: true\n").unwrap();

    let rust_cb = repo.join("rust_cb").join("1");
    std::fs::create_dir_all(rust_cb.join("bin")).unwrap();
    std::fs::write(rust_cb.join("worker.toml"), "name = \"echo\"\n").unwrap();
    std::fs::write(
        rust_cb.join("config.yaml"),
        "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/echo-worker\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 2\n\
         batch_timeout: 0.0\n\
         continuous_batching: true\n",
    )
    .unwrap();
    let destination = rust_cb.join("bin/echo-worker");
    std::fs::copy(echo_worker_binary(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();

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

    let rust_routes = repo.join("rust_routes").join("1");
    std::fs::create_dir_all(rust_routes.join("bin")).unwrap();
    std::fs::write(rust_routes.join("worker.toml"), "name = \"echo\"\n").unwrap();
    std::fs::write(
        rust_routes.join("config.yaml"),
        "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/echo-worker\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         hot_reload: true\n\
         hot_reload_patterns: [\"*\"]\n",
    )
    .unwrap();
    let destination = rust_routes.join("bin/echo-worker");
    std::fs::copy(echo_worker_binary(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();

    // Bidi lives on its own models: in the Python worker, a class that
    // implements `bidi_stream` routes every stream open through the bidi
    // session, which would hide the `stream_predict` path on the main model.
    let python_bidi = repo.join("py_bidi").join("1");
    std::fs::create_dir_all(&python_bidi).unwrap();
    std::fs::write(python_bidi.join("model.py"), MODEL_BIDI_PY).unwrap();

    let rust_bidi = repo.join("rust_bidi").join("1");
    std::fs::create_dir_all(rust_bidi.join("bin")).unwrap();
    std::fs::write(rust_bidi.join("worker.toml"), "name = \"echo\"\n").unwrap();
    std::fs::write(
        rust_bidi.join("config.yaml"),
        "backend: rust\n\
         backend_manifest: worker.toml\n\
         backend_executable: bin/echo-worker\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n",
    )
    .unwrap();
    let destination = rust_bidi.join("bin/echo-worker");
    std::fs::copy(echo_worker_binary(), &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
    repo
}

struct Server {
    child: Option<Child>,
    repo: PathBuf,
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
    // Give the supervisor a bounded window to stop workers that may have
    // detached from the core's process group before forcing core teardown.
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
    // Rust workers may be outside the core group; the per-test repository is
    // the final ownership key for cleaning up any detached survivors.
    kill_repo_processes(repo);
}

impl Drop for Server {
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

async fn boot() -> (Server, String, u16, PathBuf) {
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
    (
        Server {
            child: Some(child),
            repo: repo.clone(),
        },
        base,
        grpc_port,
        repo,
    )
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
    assert_eq!(python, rust, "sequence/meta wire diverged");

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
