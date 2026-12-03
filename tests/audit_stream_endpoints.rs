// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Evidence tests — ensemble streaming endpoint integration layer.
//! Coverage:
//! - Semaphore acquired only after open_tail_stream → on 429 the worker stream is already
//!       open with no cancel, leaking an orphan stream (crates/engine/src/ensemble/exec.rs);
//! - WS aggregation idle/deadline timeout close contract (crates/transport-http/src/http/handlers/stream.rs vs the
//!       contractual "close 1011 + {error:{code,message}}");
//! - WS multi-round violation close contract (crates/transport-http/src/http/handlers/stream.rs vs the
//!       contractual "close 1003 + error JSON");
//! - gRPC bidi declarative (envelope) model: multi-round frames only warn instead of
//!       InvalidArgument (crates/transport-grpc/src/grpc/rpc/bidi.rs);
//! - h2 bidi declarative model: multi-round frames are silently dropped, no error frame
//!       (crates/transport-http/src/http/handlers/bidi.rs vs the contractual "h2 same-semantics error frame").
//! - WS pre-open early exits (model missing / not ready / first-frame timeout / invalid
//!       first frame) close silently, with no error JSON and no close code
//!       (crates/transport-http/src/http/handlers/stream.rs vs the close-frame contract: always emit a close
//!       frame (code + error JSON));
//! - WS aggregation-phase Ping/Pong resets the idle budget, so periodic pings prevent
//!       reclamation forever (crates/transport-http/src/http/handlers/stream.rs vs the aggregation-phase idle constraint);
//! - WS aggregation idle/deadline reclamation both collapse their close reason to "timeout"
//!       and are indistinguishable (crates/transport-http/src/http/handlers/stream.rs → crates/engine/src/error.rs vs
//!       reason=idle_timeout/deadline).
//! Real server subprocess + model fixtures (same shape as tests/audit_ensemble_stream.rs);
//! port block 23100-23199.

use serde_json::{json, Value};
use serial_test::serial;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::time::sleep;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

//
// Harness (same shape as tests/audit_ensemble_stream.rs; test targets do not share code)
//

fn project_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn lite_server_bin() -> std::path::PathBuf {
    project_root()
        .join("target")
        .join("debug")
        .join("lite-server-core")
}

/// Port block 23100-23199.
fn next_test_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(23100);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 23200, "audit port range 23100-23199 exhausted");
    p
}

fn start_server(args: &[&str]) -> Child {
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .current_dir(project_root())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .env("LITESERVER_DIE_WITH_PARENT", "1");
    for arg in args {
        cmd.arg(arg);
    }
    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    cmd.spawn().expect("Failed to start server")
}

fn stop_server(mut child: Child) {
    #[cfg(unix)]
    {
        let pid = child.id() as i32;
        let _ = unsafe { libc::kill(-pid, libc::SIGKILL) };
    }
    #[cfg(not(unix))]
    {
        let _ = child.kill();
    }
    let _ = child.wait();
}

struct ServerGuard(Option<Child>);

impl ServerGuard {
    fn start(args: &[&str]) -> Self {
        ServerGuard(Some(start_server(args)))
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.take() {
            stop_server(child);
        }
    }
}

fn kill_stale_on_port(port: u16) {
    let output = Command::new("lsof")
        .args(["-ti", &format!(":{}", port)])
        .output();
    if let Ok(out) = output {
        let pids = String::from_utf8_lossy(&out.stdout);
        for pid_str in pids.lines() {
            if let Ok(pid) = pid_str.trim().parse::<i32>() {
                let ps = Command::new("ps")
                    .args(["-p", &pid.to_string(), "-o", "comm="])
                    .output();
                if let Ok(ps_out) = ps {
                    let comm = String::from_utf8_lossy(&ps_out.stdout);
                    if comm.contains("lite-server") {
                        unsafe {
                            libc::kill(pid, libc::SIGKILL);
                        }
                    }
                }
            }
        }
    }
}

fn http_client() -> reqwest::Client {
    // The macOS system proxy routes loopback through the proxy — disable it explicitly.
    reqwest::Client::builder().no_proxy().build().unwrap()
}

async fn wait_for_server(port: u16, timeout_secs: u64) {
    let client = http_client();
    let url = format!("http://127.0.0.1:{}/health", port);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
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
    panic!("Server did not start within {} seconds", timeout_secs);
}

async fn wait_model_ready(base: &str, model: &str, timeout_secs: u64) -> bool {
    let client = http_client();
    let url = format!("{}/v2/models/{}/ready", base, model);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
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

async fn wait_ready_all(base: &str, models: &[&str]) {
    for m in models {
        assert!(
            wait_model_ready(base, m, 30).await,
            "model {} did not become ready",
            m
        );
    }
}

//
// Fixtures (minimal set, an independent repo per test)
//

fn write_model_py(repo: &std::path::Path, name: &str, py: &str) {
    let dir = repo.join(name).join("1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("model.py"), py).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

fn write_ensemble(repo: &std::path::Path, name: &str, yaml: &str) {
    let dir = repo.join(name).join("1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("config.yaml"), yaml).unwrap();
}

/// Unary pre-layer: {"pre": <text>}.
fn write_pre(repo: &std::path::Path) {
    write_model_py(
        repo,
        "pre",
        r#"from lite_server import LitAPI


class PreAPI(LitAPI):
    def setup(self, device):
        self.device = device

    async def decode_request(self, request, ctx=None):
        return request.get("text", "")

    async def predict(self, x, ctx=None):
        return {"pre": x}

    async def encode_response(self, output, ctx=None):
        return output
"#,
    );
}

/// Fast streaming tail: one chunk per word.
fn write_tail(repo: &std::path::Path) {
    write_model_py(
        repo,
        "tail",
        r#"import time
from lite_server import LitAPI


class TailAPI(LitAPI):
    def setup(self, device):
        self.device = device

    async def decode_request(self, request, ctx=None):
        return request.get("pre", "")

    async def predict(self, x, ctx=None):
        return {"tokens": x.split()}

    def stream_predict(self, request, ctx=None):
        for w in request.split():
            time.sleep(0.02)
            yield {"token": w}

    async def encode_response(self, output, ctx=None):
        return output
"#,
    );
}

/// Slow streaming tail (0.5s/chunk) — keeps the downstream stream open while
/// the test injects protocol violations.
fn write_tail_slow(repo: &std::path::Path) {
    write_model_py(
        repo,
        "tail_slow",
        r#"import time
from lite_server import LitAPI


class TailSlowAPI(LitAPI):
    def setup(self, device):
        self.device = device

    async def decode_request(self, request, ctx=None):
        return request.get("pre", "")

    async def predict(self, x, ctx=None):
        return {"tokens": x.split()}

    def stream_predict(self, request, ctx=None):
        for w in request.split():
            time.sleep(0.5)
            yield {"token": w}

    async def encode_response(self, output, ctx=None):
        return output
"#,
    );
}

/// Slow streaming tail that LOGS every stream invocation (one line per
/// StreamOpen) — the orphan-stream witness.
fn write_tail_mark(repo: &std::path::Path, log_path: &std::path::Path) {
    let py = r#"import time
from lite_server import LitAPI


class TailMarkAPI(LitAPI):
    def setup(self, device):
        self.device = device

    async def decode_request(self, request, ctx=None):
        return request.get("pre", "")

    async def predict(self, x, ctx=None):
        return {"tokens": x.split()}

    def stream_predict(self, request, ctx=None):
        with open("__LOG__", "a") as f:
            f.write("open\n")
        for w in request.split():
            time.sleep(0.4)
            yield {"token": w}

    async def encode_response(self, output, ctx=None):
        return output
"#
    .replace("__LOG__", &log_path.display().to_string());
    write_model_py(repo, "tail_mark", &py);
}

/// Fixture: pre → tail_mark (stream).
const ENS_MARK_YAML: &str = r#"ensemble:
  steps:
    - name: pre
      model: pre
      version: "1"
      inputs:
        text: "$request.text"
    - name: tail
      model: tail_mark
      version: "1"
      stream: true
      inputs:
        pre: "$pre.pre"
"#;

/// Fixture (undeclared inputs → aggregation on WS): pre → tail_slow.
const ENS_WS_SLOW_YAML: &str = r#"ensemble:
  steps:
    - name: pre
      model: pre
      version: "1"
      inputs:
        text: "$request.text"
    - name: tail
      model: tail_slow
      version: "1"
      stream: true
      inputs:
        pre: "$pre.pre"
"#;

/// Fixture (declared inputs → envelope trigger): pre → tail_slow.
const ENS_MIMO_SLOW_YAML: &str = r#"ensemble:
  inputs:
    text:
      type: json
  steps:
    - name: pre
      model: pre
      version: "1"
      inputs:
        text: "$inputs.text"
    - name: tail
      model: tail_slow
      version: "1"
      stream: true
      inputs:
        pre: "$pre.pre"
"#;

fn write_server_yaml(
    repo: &std::path::Path,
    http_port: u16,
    grpc: Option<u16>,
    extra: &str,
    models: &[&str],
) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "lite-server-audit-sep-yaml-{}-{}",
        std::process::id(),
        http_port
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("server.yaml");
    let (grpc_port_line, grpc_block) = match grpc {
        Some(p) => (
            format!("  grpc_port: {p}\n"),
            "grpc:\n  enabled: true\n\n".to_string(),
        ),
        None => (String::new(), String::new()),
    };
    let load_list = models
        .iter()
        .map(|m| format!("    - {m}\n"))
        .collect::<String>();
    std::fs::write(
        &path,
        format!(
            "server:\n  http_port: {http_port}\n{grpc_port_line}  timeout: 30.0\n{extra}\n\n\
             {grpc_block}\
             model_repository:\n  path: {}\n\n\
             orchestration:\n  control_mode: explicit\n  load_models:\n{load_list}",
            repo.display()
        ),
    )
    .unwrap();
    path
}

/// Boot a server with a minimal fixture repo; returns (base, grpc_port, guard, repo).
async fn boot_minimal(
    extra: &str,
    grpc: bool,
    models: &[&str],
) -> (String, Option<u16>, ServerGuard, std::path::PathBuf) {
    let http_port = next_test_port();
    let grpc_port = if grpc { Some(next_test_port()) } else { None };
    kill_stale_on_port(http_port);
    if let Some(p) = grpc_port {
        kill_stale_on_port(p);
    }
    let repo = std::env::temp_dir().join(format!(
        "lite-server-audit-sep-{}-{}",
        std::process::id(),
        http_port
    ));
    let _ = std::fs::remove_dir_all(&repo);
    std::fs::create_dir_all(&repo).unwrap();
    for m in models {
        match *m {
            "pre" => write_pre(&repo),
            "tail" => write_tail(&repo),
            "tail_slow" => write_tail_slow(&repo),
            "tail_mark" => write_tail_mark(&repo, &repo.join("tail_mark.log")),
            "ens_mark" => write_ensemble(&repo, "ens_mark", ENS_MARK_YAML),
            "ens_ws_slow" => write_ensemble(&repo, "ens_ws_slow", ENS_WS_SLOW_YAML),
            "ens_mimo_slow" => write_ensemble(&repo, "ens_mimo_slow", ENS_MIMO_SLOW_YAML),
            other => panic!("unknown fixture {other}"),
        }
    }
    let server_yaml = write_server_yaml(&repo, http_port, grpc_port, extra, models);
    let guard = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(http_port, 30).await;
    (
        format!("http://127.0.0.1:{}", http_port),
        grpc_port,
        guard,
        repo,
    )
}

//
// Permit acquired AFTER the tail worker stream opens → a 429-rejected
// request has already opened (and never cancels) a sub-model worker stream.
//

/// Witness case (crates/engine/src/ensemble/exec.rs): with max_concurrent_streaming_dags = 1,
/// request A holds the only slot; request B is rejected 429 — but B's
/// StreamOpen already reached the tail worker (the permit is acquired after
/// open_tail_stream), and no StreamCancel follows (the EnsembleStream is
/// dropped on the `?` path). Witness: tail_mark logs one line per worker
/// stream invocation; a correct "reject BEFORE open" never touches the worker.
#[tokio::test]
#[serial]
async fn test_audit_p10_reject_after_open_leaks_worker_stream() {
    let (base, _gp, _guard, repo) = boot_minimal(
        "  max_concurrent_streaming_dags: 1",
        false,
        &["pre", "tail_mark", "ens_mark"],
    )
    .await;
    wait_ready_all(&base, &["pre", "tail_mark", "ens_mark"]).await;
    let log_path = repo.join("tail_mark.log");

    let client = http_client();
    // A: 4 chunks × 0.4s ≈ 1.6s — holds the only slot.
    let first = client
        .post(format!("{}/v2/models/ens_mark/events", base))
        .header("Content-Type", "application/json")
        .json(&json!({"text": "one two three four"}))
        .send()
        .await
        .expect("first stream must open");
    assert_eq!(
        first.status(),
        reqwest::StatusCode::OK,
        "first stream opens"
    );

    // Let A acquire the slot and start streaming.
    sleep(Duration::from_millis(700)).await;

    // B: must be rejected 429 — and must NOT open a worker stream.
    let second = client
        .post(format!("{}/v2/models/ens_mark/events", base))
        .header("Content-Type", "application/json")
        .json(&json!({"text": "five six"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        second.status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        "P10 exhausted capacity must reject with 429"
    );

    // Let any leaked open settle, then count worker-side stream invocations.
    sleep(Duration::from_millis(500)).await;
    let opens = std::fs::read_to_string(&log_path)
        .unwrap_or_default()
        .lines()
        .filter(|l| *l == "open")
        .count();
    assert_eq!(
        opens, 1,
        "a 429-rejected streaming DAG must never open a sub-model worker stream \
         (permit must be acquired BEFORE open_tail_stream; the opened stream is \
         orphaned — no StreamCancel is sent on the error path)"
    );

    // Drain A so the server tears down cleanly.
    let _ = first.text().await;
}

//
// WS aggregation idle timeout close contract (aggregation-phase idle timeout:
// close 1011 + {error:{code,message}}).
//

/// Close code is part of the contract: an aggregating client that goes silent
/// is reclaimed after decoupled_idle_timeout_secs — the server must send the contractual error
/// JSON `{error:{code,message}}` and close with 1011.
/// Current code sends `{"error": "<string>"}` (no code) and a default
/// (code-less) close frame (crates/transport-http/src/http/handlers/stream.rs).
#[tokio::test]
#[serial]
async fn test_audit_ws_aggregation_idle_timeout_close_contract() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let (base, _gp, _guard, _repo) = boot_minimal(
        "  decoupled_idle_timeout_secs: 1.0",
        false,
        &["pre", "tail_slow", "ens_ws_slow"],
    )
    .await;
    wait_ready_all(&base, &["pre", "tail_slow", "ens_ws_slow"]).await;
    let http_port = base
        .trim_start_matches("http://127.0.0.1:")
        .parse::<u16>()
        .unwrap();
    let ws_url = format!("ws://127.0.0.1:{http_port}/v2/models/ens_ws_slow/stream");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect");

    // One data frame, then silence — the aggregation never gets its close
    // trigger, so the always-on idle budget must reclaim it (~1s).
    ws.send(Message::Text(r#"{"text":"hi"}"#.into()))
        .await
        .unwrap();

    let mut error_json: Option<Value> = None;
    let mut close_code: Option<u16> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(6), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                if let Ok(v) = serde_json::from_str::<Value>(&t) {
                    if v.get("error").is_some() {
                        error_json = Some(v);
                    }
                }
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                close_code = frame.map(|f| u16::from(f.code));
                break;
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Ok(Some(Ok(_))) => {}
            Err(_) => break,
        }
    }

    // Close-code deviation proven first (the error-shape deviation was proven
    // under the opposite test order — both fire independently).
    assert_eq!(
        close_code,
        Some(1011),
        "§4.4 contract: aggregation idle timeout must close with 1011, got {close_code:?}"
    );
    let err = error_json.expect("idle reclaim must send an error JSON before closing");
    assert!(
        err.get("error").and_then(|e| e.get("code")).is_some(),
        "§4.4 contract: the error JSON must be {{error:{{code,message}}}}, got: {err}"
    );
}

//
// WS multi-round violation close contract (contract line "unsupported combination / conversational multi-round":
// close 1003 + {error:{code,message}}).
//

/// + data frames after the aggregation trigger are a
/// session-multi-round violation — contractual close = 1003 with
/// `{error:{code,message}}`. Current code sends `{"error": "<string>"}` and a
/// default close (reader → writer → close path in crates/transport-http/src/http/handlers/stream.rs).
#[tokio::test]
#[serial]
async fn test_audit_ws_multi_round_close_contract() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let (base, _gp, _guard, _repo) =
        boot_minimal("", false, &["pre", "tail_slow", "ens_ws_slow"]).await;
    wait_ready_all(&base, &["pre", "tail_slow", "ens_ws_slow"]).await;
    let http_port = base
        .trim_start_matches("http://127.0.0.1:")
        .parse::<u16>()
        .unwrap();
    let ws_url = format!("ws://127.0.0.1:{http_port}/v2/models/ens_ws_slow/stream");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect");

    // Data frame → close frame (aggregation trigger) → extra data frame
    // (multi-round violation). The slow tail keeps the downstream open while
    // the violation is processed.
    ws.send(Message::Text(r#"{"text":"one two three four"}"#.into()))
        .await
        .unwrap();
    ws.send(Message::Text(r#"{"type":"close"}"#.into()))
        .await
        .unwrap();
    ws.send(Message::Text(r#"{"text":"extra"}"#.into()))
        .await
        .unwrap();

    let mut error_json: Option<Value> = None;
    let mut close_code: Option<u16> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(8), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                if let Ok(v) = serde_json::from_str::<Value>(&t) {
                    if v.get("error").is_some() {
                        error_json = Some(v);
                    }
                }
            }
            Ok(Some(Ok(Message::Binary(_)))) => {} // stream chunks
            Ok(Some(Ok(Message::Close(frame)))) => {
                close_code = frame.map(|f| u16::from(f.code));
                break;
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Ok(Some(Ok(_))) => {}
            Err(_) => break,
        }
    }

    assert_eq!(
        close_code,
        Some(1003),
        "§4.4 contract: session-multi-round must close with 1003, got {close_code:?}"
    );
    let err = error_json.expect("multi-round violation must send an error JSON before closing");
    assert!(
        err.get("error").and_then(|e| e.get("code")).is_some(),
        "§4.4 contract: the error JSON must be {{error:{{code,message}}}}, got: {err}"
    );
}

//
// gRPC bidi — frames after the envelope trigger (declared-inputs model)
// must fail with InvalidArgument (contract "conversational multi-round → gRPC InvalidArgument",
// "unsupported combination" line), not be silently dropped with a warn log
// (crates/transport-grpc/src/grpc/rpc/bidi.rs).
//

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn test_audit_grpc_bidi_multi_round_invalid_argument() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::{bidi_chunk, BidiChunk, BidiData, BidiOpen};

    let (base, grpc_port, _guard, _repo) =
        boot_minimal("", true, &["pre", "tail_slow", "ens_mimo_slow"]).await;
    wait_ready_all(&base, &["pre", "tail_slow", "ens_mimo_slow"]).await;
    let grpc_port = grpc_port.unwrap();

    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .expect("grpc endpoint")
        .connect()
        .await
        .expect("grpc connect");
    let mut client = LiteServerClient::new(channel);

    let (tx, rx) = tokio::sync::mpsc::channel::<BidiChunk>(16);
    // Envelope frame (declared inputs) — executes immediately.
    tx.send(BidiChunk {
        stream_id: "t".into(),
        payload: Some(bidi_chunk::Payload::Open(BidiOpen {
            model_name: "ens_mimo_slow".into(),
            version: "1".into(),
            initial_data: bytes::Bytes::from(
                r#"{"inputs":[{"name":"text","data":"one two three four"}]}"#,
            ),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let resp = client
        .bidi_stream(tonic::Request::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
        .await
        .expect("bidi must open");
    // Multi-round violation: another data frame after the trigger. The slow
    // tail (4 chunks × 0.5s) keeps the response stream open so the server has
    // every chance to reject it in-band.
    sleep(Duration::from_millis(300)).await;
    tx.send(BidiChunk {
        stream_id: "t".into(),
        payload: Some(bidi_chunk::Payload::Data(BidiData {
            data: bytes::Bytes::from(r#"{"text":"extra"}"#),
        })),
    })
    .await
    .unwrap();
    // Keep the request stream alive a moment so the violation is processed
    // mid-stream (not after completion), then half-close.
    sleep(Duration::from_millis(500)).await;
    drop(tx);

    let mut out = resp.into_inner();
    let mut terminal_err: Option<tonic::Code> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(8), out.message()).await {
            Ok(Ok(Some(_))) => {}
            Ok(Ok(None)) => break,
            Ok(Err(status)) => {
                terminal_err = Some(status.code());
                break;
            }
            Err(_) => break,
        }
    }
    assert_eq!(
        terminal_err,
        Some(tonic::Code::InvalidArgument),
        "§4.3/§4.4: frames after the envelope trigger must fail the stream with \
         InvalidArgument (multi-round rejected), got {terminal_err:?}"
    );
}

//
// h2 bidi — frames after the envelope trigger (declared-inputs model)
// must produce an error frame (contract "unsupported combination" line: "h2 same-semantics error frame"),
// not die silently with the dropped body stream
// (crates/transport-http/src/http/handlers/bidi.rs).
//

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn test_audit_h2_bidi_multi_round_error_frame() {
    use futures::StreamExt;
    use lite_server::proto::liteserver as pb;
    use lite_server::streaming::lpm;

    let (base, _gp, _guard, _repo) =
        boot_minimal("", false, &["pre", "tail_slow", "ens_mimo_slow"]).await;
    wait_ready_all(&base, &["pre", "tail_slow", "ens_mimo_slow"]).await;

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, reqwest::Error>>(16);
    // Envelope frame (declared inputs) — executes immediately.
    tx.send(Ok(lpm::encode_frame(&pb::BidiChunk {
        stream_id: "t".into(),
        payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
            initial_data: bytes::Bytes::from(
                r#"{"inputs":[{"name":"text","data":"one two three four"}]}"#,
            ),
            ..Default::default()
        })),
    })))
    .await
    .unwrap();
    let body = reqwest::Body::wrap_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
    let resp = reqwest::Client::builder()
        .no_proxy()
        .http2_prior_knowledge()
        .build()
        .unwrap()
        .post(format!("{}/v2/models/ens_mimo_slow/bidi", base))
        .header("content-type", "application/x-lite-bidi")
        .body(body)
        .send()
        .await
        .expect("h2 bidi POST");
    assert_eq!(resp.status(), 200, "h2 bidi must open");

    // Multi-round violation while the slow tail keeps the response open.
    sleep(Duration::from_millis(300)).await;
    let _ = tx
        .send(Ok(lpm::encode_frame(&pb::BidiChunk {
            stream_id: "t".into(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                data: bytes::Bytes::from(r#"{"text":"extra"}"#),
            })),
        })))
        .await;
    sleep(Duration::from_millis(500)).await;
    drop(tx);

    let mut saw_error_frame = false;
    let mut buf = bytes::BytesMut::new();
    let mut body = resp.bytes_stream();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(8), body.next()).await {
            Ok(Some(Ok(bytes))) => {
                buf.extend_from_slice(&bytes);
                while let Ok(Some(chunk)) = lpm::try_decode_frame(&mut buf) {
                    if matches!(chunk.payload, Some(pb::bidi_chunk::Payload::Error(_))) {
                        saw_error_frame = true;
                    }
                    if matches!(chunk.payload, Some(pb::bidi_chunk::Payload::Close(_))) {
                        break;
                    }
                }
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Err(_) => break,
        }
    }
    assert!(
        saw_error_frame,
        "§4.4 (组合不支持/会话式多轮): h2 bidi must emit an error frame for \
         frames after the envelope trigger — currently they die silently with \
         the dropped body stream"
    );
}

//
// WS pre-open rejection (model missing/not ready/first-frame timeout/invalid first frame) closes silently
//     (crates/transport-http/src/http/handlers/stream.rs vs the contract "WS always emits a close frame
//     (code + error JSON)").
//

/// WS has no HTTP status code, so every rejection must land as a close frame
/// (code + {error:{code,message}}). The fix wired the whole ensemble path into
/// ws_send_error, but handle_ws_stream's four pre-open early-exit points (model resolution
/// failure / not ready / first-frame timeout / first frame is Close or an error frame) still use
/// bare `socket.close().await` — the client gets neither error JSON nor close code, so
/// "model missing" and "network jitter" are indistinguishable.
#[tokio::test]
#[serial]
async fn test_audit_ws_early_reject_must_send_error_json_and_coded_close() {
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;

    let (base, _gp, _guard, _repo) = boot_minimal("", false, &["pre"]).await;
    wait_ready_all(&base, &["pre"]).await;
    let http_port = base
        .trim_start_matches("http://127.0.0.1:")
        .parse::<u16>()
        .unwrap();
    // "ghost" is not in the repo: resolve_version fails → early reject.
    let ws_url = format!("ws://127.0.0.1:{http_port}/v2/models/ghost/stream");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect");

    let mut error_json: Option<Value> = None;
    let mut close_frame: Option<Option<(u16, String)>> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(4), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                if let Ok(v) = serde_json::from_str::<Value>(&t) {
                    if v.get("error").is_some() {
                        error_json = Some(v);
                    }
                }
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                close_frame = Some(frame.map(|f| (u16::from(f.code), f.reason.to_string())));
                break;
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Ok(Some(Ok(_))) => {}
            Err(_) => break,
        }
    }

    let err = error_json.expect(
        "§4.4 note ②: a WS early reject must send an {error:{code,message}} frame \
         before closing — the client currently learns nothing about why it was rejected",
    );
    assert!(
        err.get("error").and_then(|e| e.get("code")).is_some(),
        "the error JSON must carry a machine-readable code, got: {err}"
    );
    let close = close_frame.expect("the server must close the socket after rejecting");
    assert!(
        close.is_some(),
        "§4.4 note ②: the close frame must carry a contractual code + reason, \
         got a bare codeless Close"
    );
}

//
// WS aggregation-phase Ping/Pong resets the idle budget (crates/transport-http/src/http/handlers/stream.rs vs the
//     "aggregation phase is subject to the idle timeout, preventing N connections × max_request_body_bytes pinning").
//

/// Aggregation-phase: a client silent for longer than decoupled_idle_timeout_secs must be
/// reclaimed (close 1011). The aggregation loop recomputes the full idle budget from
/// `Instant::now()` each round, while Ping/Pong frames take the `Ok(_) => {}` branch back to the
/// top of the loop — a client that pings periodically makes idle impossible to trigger and the
/// aggregation buffer (capped at max_request_body_bytes) is pinned indefinitely, exactly the
/// "N connections = N times the memory" shape the design intends to prevent. The h2 side does it
/// right: only a complete Data frame updates last_activity (crates/transport-http/src/http/handlers/bidi.rs).
#[tokio::test]
#[serial]
async fn test_audit_ws_aggregation_ping_must_not_reset_idle_reclaim() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let (base, _gp, _guard, _repo) = boot_minimal(
        "  decoupled_idle_timeout_secs: 1.0",
        false,
        &["pre", "tail_slow", "ens_ws_slow"],
    )
    .await;
    wait_ready_all(&base, &["pre", "tail_slow", "ens_ws_slow"]).await;
    let http_port = base
        .trim_start_matches("http://127.0.0.1:")
        .parse::<u16>()
        .unwrap();
    let ws_url = format!("ws://127.0.0.1:{http_port}/v2/models/ens_ws_slow/stream");
    let (ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect");
    let (mut sink, mut stream) = ws.split();

    // One data frame starts the aggregation (no close trigger follows).
    sink.send(Message::Text(r#"{"text":"hi"}"#.into()))
        .await
        .unwrap();

    // Keep pinging for 8s — well past the 1s aggregation idle budget. A
    // correct server reclaims at ~1s regardless; the pinger keeps running
    // so the post-stop idle fire cannot mask the defect.
    let pinger = tokio::spawn(async move {
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if sink.send(Message::Ping(Vec::new())).await.is_err() {
                break;
            }
        }
    });

    let mut close_code: Option<u16> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), stream.next()).await {
            Ok(Some(Ok(Message::Close(frame)))) => {
                close_code = frame.map(|f| u16::from(f.code));
                break;
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Ok(Some(Ok(_))) => {} // chunks / pong / text
            Err(_) => break,
        }
    }
    pinger.abort();

    assert_eq!(
        close_code,
        Some(1011),
        "D17: aggregation idle reclaim must fire (close 1011) even while the \
         client keeps the transport alive with pings — ping/pong is liveness, \
         not aggregation activity"
    );
}

//
// WS aggregation idle/deadline reclamation collapses its close reason to "timeout"
//     (crates/transport-http/src/http/handlers/stream.rs → ws_send_error:1070 → crates/engine/src/error.rs vs the contractual
//     "reason=deadline / reason=idle_timeout").
//

/// Aggregation-phase idle timeout's close contract is 1011 + reason=idle_timeout
/// (distinguishable from reason=deadline, so the client can decide whether to retry). The
/// implementation carefully distinguishes the two message texts (the deadline_fired branch at
/// crates/transport-http/src/http/handlers/stream.rs), but CloseFrame's reason takes `e.error_code()` (ws_send_error:1070),
/// and InferenceTimeout's code is always "timeout" (crates/engine/src/error.rs) — the two timeouts are
/// indistinguishable on the same connection.
#[tokio::test]
#[serial]
async fn test_audit_ws_aggregation_idle_close_reason_must_distinguish_idle() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let (base, _gp, _guard, _repo) = boot_minimal(
        "  decoupled_idle_timeout_secs: 1.0",
        false,
        &["pre", "tail_slow", "ens_ws_slow"],
    )
    .await;
    wait_ready_all(&base, &["pre", "tail_slow", "ens_ws_slow"]).await;
    let http_port = base
        .trim_start_matches("http://127.0.0.1:")
        .parse::<u16>()
        .unwrap();
    let ws_url = format!("ws://127.0.0.1:{http_port}/v2/models/ens_ws_slow/stream");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect");

    // One data frame, then silence → idle reclaim at ~1s.
    ws.send(Message::Text(r#"{"text":"hi"}"#.into()))
        .await
        .unwrap();

    let mut close_reason: Option<String> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(6), ws.next()).await {
            Ok(Some(Ok(Message::Close(frame)))) => {
                close_reason = frame.map(|f| f.reason.to_string());
                break;
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Ok(Some(Ok(_))) => {}
            Err(_) => break,
        }
    }

    assert_eq!(
        close_reason.as_deref(),
        Some("idle_timeout"),
        "§4.4: an aggregation idle reclaim must close with reason=idle_timeout \
         (distinct from reason=deadline); both currently collapse to the \
         generic error_code \"timeout\", got {close_reason:?}"
    );
}
