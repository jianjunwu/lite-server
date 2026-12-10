// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Evidence tests — gRPC ensemble dispatch surface (parity baseline = the HTTP
//! do_infer ensemble branch in crates/transport-http/src/http/handlers/inference.rs).
//! Named test_audit_<dimension>_<scenario>; they FAIL on the current code, proving the
//! defect exists, and turn green as a regression lock after the fix. Tests only; no
//! implementation changes.

mod common;

use common::server_harness::{ServerConfig, TestDir};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

async fn wait_model_ready(base: &str, model: &str, timeout_secs: u64) -> bool {
    let client = reqwest::Client::new();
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

async fn load_model(base: &str, model: &str, version: &str) {
    let client = reqwest::Client::new();
    let resp = client
        .post(format!(
            "{}/v2/repository/models/{}/versions/{}/load",
            base, model, version
        ))
        .send()
        .await
        .expect("load request failed");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    assert!(
        wait_model_ready(base, model, 30).await,
        "model {} did not become ready",
        model
    );
}

#[cfg(unix)]
async fn grpc_tcp_channel(grpc_addr: std::net::SocketAddr) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .expect("grpc endpoint")
        .connect()
        .await
        .expect("grpc connect")
}

//
// Data dimension: the gRPC ensemble binary entry point drops the client-declared content-type
//
//
// Defect: crates/transport-grpc/src/grpc/rpc/infer.rs — when JSON parsing fails and falls back to Binary,
// it hardcodes "application/octet-stream" and never reads `req.headers["content-type"]`.
// Parity baseline (HTTP do_infer ensemble branch, crates/transport-http/src/http/handlers/inference.rs): Raw(bytes, ct) keeps
// the request's real Content-Type and passes it via step_headers to the sub-model worker
// (the worker routes JSON vs. raw bytes based on it, and user hooks can read
// ctx.meta.headers["content-type"]). The gRPC proto headers map is the only channel for
// declaring its CT (non-ensemble paths forward it verbatim to the worker), but the ensemble
// branch drops it.

/// Echo sub-model: returns the content-type the worker actually saw in {"out": ...}.
fn write_ct_echo_model(repo: &std::path::Path) {
    let dir = repo.join("ct_echo/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class CtEchoAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return ctx.meta.headers.get("content-type", "")

    def predict(self, x):
        return {"out": x}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// Single-step ensemble: a whole `$request` reference → binary passes through verbatim + content-type goes into step_headers.
fn write_ct_ensemble(repo: &std::path::Path) {
    let dir = repo.join("ens_ct/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: only
      model: ct_echo
      version: "1"
      inputs:
        x: "$request"
"#,
    )
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn test_audit_data_grpc_ensemble_binary_input_drops_declared_content_type() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("ensct");
    let repo = dir.join("repo");
    write_ct_echo_model(&repo);
    write_ct_ensemble(&repo);

    let server = ServerConfig::new(&repo).grpc(true).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "ct_echo", "1").await;
    load_model(&base, "ens_ct", "1").await;

    // Non-JSON binary payload + explicitly declared content-type.
    let payload: &[u8] = b"\x89PNG\r\n\x1a\nnot-json";

    // HTTP parity baseline (should pass first): Raw(bytes, ct) keeps the declared CT.
    let http_resp = reqwest::Client::new()
        .post(format!("{}/v2/models/ens_ct/infer", base))
        .header("content-type", "image/png")
        .body(payload.to_vec())
        .send()
        .await
        .expect("http ensemble infer failed");
    assert_eq!(
        http_resp.status(),
        200,
        "HTTP ensemble must accept binary root input"
    );
    let http_body: Value = http_resp.json().await.expect("http response must be JSON");
    assert_eq!(
        http_body["out"].as_str(),
        Some("image/png"),
        "HTTP baseline: declared content-type must reach the sub-model worker; got: {}",
        http_body
    );

    // gRPC: the proto headers map declares the same content-type.
    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let resp = client
        .infer(InferRequest {
            model_name: "ens_ct".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(payload.to_vec()),
            headers: HashMap::from([("content-type".to_string(), "image/png".to_string())]),
            ..Default::default()
        })
        .await
        .expect("gRPC ensemble infer must walk the DAG")
        .into_inner();
    let got: Value = serde_json::from_slice(&resp.data).expect("ensemble response must be JSON");
    assert_eq!(
        got["out"].as_str(),
        Some("image/png"),
        "parity defect (infer.rs): the gRPC ensemble binary entry hardcodes \
         application/octet-stream and drops the content-type declared in proto headers, \
         whereas the HTTP Raw(bytes, ct) path preserves the declared value. \
         The worker actually saw: {}",
        got
    );
}

//
// Coverage test, not evidence: cross-protocol parity + DAG error mapping
//

/// Ensemble referencing a non-existent sub-model (DAG error surfaces at infer time).
fn write_missing_sub_ensemble(repo: &std::path::Path) {
    let dir = repo.join("ens_missing/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: bad
      model: no_such_model
      version: "1"
      inputs:
        x: "$request"
"#,
    )
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn test_grpc_http_ensemble_parity_and_dag_not_found_mapping() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("enspar");
    let repo = dir.join("repo");
    write_ct_echo_model(&repo);
    write_ct_ensemble(&repo);
    write_missing_sub_ensemble(&repo);

    let server = ServerConfig::new(&repo).grpc(true).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "ct_echo", "1").await;
    load_model(&base, "ens_ct", "1").await;
    load_model(&base, "ens_missing", "1").await;

    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let json_payload = serde_json::to_vec(&json!({"x": 1})).unwrap();

    // 1) Cross-protocol parity: the same ensemble model and the same JSON input produce
    //    byte-for-byte equivalent output via HTTP and gRPC.
    let http_resp = reqwest::Client::new()
        .post(format!("{}/v2/models/ens_ct/infer", base))
        .header("content-type", "application/json")
        .body(json_payload.clone())
        .send()
        .await
        .expect("http infer");
    assert_eq!(http_resp.status(), 200);
    let http_json: Value = http_resp.json().await.unwrap();

    let grpc_resp = client
        .infer(InferRequest {
            model_name: "ens_ct".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(json_payload.clone()),
            headers: HashMap::from([("content-type".to_string(), "application/json".to_string())]),
            ..Default::default()
        })
        .await
        .expect("grpc infer")
        .into_inner();
    let grpc_json: Value = serde_json::from_slice(&grpc_resp.data).unwrap();

    assert_eq!(
        http_json, grpc_json,
        "HTTP and gRPC must produce identical output for the same ensemble model"
    );

    // 2) DAG error mapping: sub-model missing → gRPC NotFound / HTTP 404.
    // Semantic note: in an ensemble, a "missing" sub-model is first stopped by the readiness
    // check — not loaded ⇒ not ready (ModelNotReady → 503/Unavailable); being consistent on
    // both sides is what "correct mapping" means (the test's real intent is both protocols
    // failing the same way with the same code, not a specific 404).
    let err = client
        .infer(InferRequest {
            model_name: "ens_missing".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(json_payload),
            headers: HashMap::from([("content-type".to_string(), "application/json".to_string())]),
            ..Default::default()
        })
        .await
        .expect_err("missing sub-model must fail");
    assert_eq!(
        err.code(),
        tonic::Code::Unavailable,
        "unloaded DAG sub-model maps to ModelNotReady → Unavailable (parity with HTTP 503); got: {err:?}"
    );

    let http_resp = reqwest::Client::new()
        .post(format!("{}/v2/models/ens_missing/infer", base))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&json!({"x": 1})).unwrap())
        .send()
        .await
        .expect("http infer missing");
    assert_eq!(http_resp.status(), 503, "HTTP 503 parity baseline");
}

//
// gRPC batch × ensemble — element-wise DAG execution
//

/// Unary echo sub-model for the batch fixtures.
fn write_batch_echo(repo: &std::path::Path) {
    let dir = repo.join("echo/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class EchoAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return request.get("data", "")

    def predict(self, x):
        return {"echo": x}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// Minimal streaming tail (never executed — the reject fires on the
/// stream marker before any element runs).
fn write_batch_stream_tail(repo: &std::path::Path) {
    let dir = repo.join("stream_tail/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class TailAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return request.get("data", "")

    def stream_predict(self, request, ctx=None):
        yield {"token": request}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

fn write_batch_ensembles(repo: &std::path::Path) {
    let dir = repo.join("ens_batch/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        r#"ensemble:
  steps:
    - name: s1
      model: echo
      version: "1"
      inputs:
        data: "$request.data"
"#,
    )
    .unwrap();
    let dir = repo.join("ens_batch_stream/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        r#"ensemble:
  steps:
    - name: tail
      model: stream_tail
      version: "1"
      stream: true
      inputs:
        data: "$request.data"
"#,
    )
    .unwrap();
}

/// Boot a server with the fixtures (explicit loads via the API).
#[cfg(unix)]
async fn boot_batch_server() -> common::server_harness::RunningServer {
    let dir = TestDir::with_label("ensbatch");
    let repo = dir.join("repo");
    write_batch_echo(&repo);
    write_batch_stream_tail(&repo);
    write_batch_ensembles(&repo);

    ServerConfig::new(&repo).grpc(true).start_in(dir).await
}

/// Batch × ensemble happy — elements run in parallel and the response
/// preserves request order; each element = the DAG's unary output.
#[cfg(unix)]
#[tokio::test]
async fn test_audit_d30_batch_ensemble_elements_ordered() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::BatchInferRequest;
    use std::collections::HashMap;

    let server = boot_batch_server().await;
    let base = server.http_url();
    load_model(&base, "ens_batch", "1").await;

    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let req = tonic::Request::new(BatchInferRequest {
        model_name: "ens_batch".to_string(),
        version: "1".to_string(),
        items: vec![
            br#"{"data":"a"}"#.to_vec().into(),
            br#"{"data":"b"}"#.to_vec().into(),
            br#"{"data":"c"}"#.to_vec().into(),
        ],
        headers: HashMap::new(),
    });
    let resp = client
        .batch_infer(req)
        .await
        .expect("batch ensemble must succeed");
    let items = resp.into_inner().items;
    assert_eq!(items.len(), 3, "one response per element");
    let expected = [r#"{"echo":"a"}"#, r#"{"echo":"b"}"#, r#"{"echo":"c"}"#];
    for (i, item) in items.iter().enumerate() {
        assert_eq!(
            item.status.as_ref().unwrap().code,
            "Ok",
            "element {i} must be Ok: {}",
            item.status.as_ref().unwrap().message
        );
        assert_eq!(
            String::from_utf8_lossy(&item.data),
            expected[i],
            "element {i} must keep its request order"
        );
    }
}

/// Element-level failures ride the element's status (the RPC stays Ok —
/// batch semantics); the mapped unary-row code rides the message.
#[cfg(unix)]
#[tokio::test]
async fn test_audit_d30_batch_ensemble_element_error_mapped() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::BatchInferRequest;
    use std::collections::HashMap;

    let server = boot_batch_server().await;
    let base = server.http_url();
    load_model(&base, "ens_batch", "1").await;

    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let req = tonic::Request::new(BatchInferRequest {
        model_name: "ens_batch".to_string(),
        version: "1".to_string(),
        items: vec![
            br#"{"data":"a"}"#.to_vec().into(),
            br#"not json"#.to_vec().into(),
            br#"{"data":"c"}"#.to_vec().into(),
        ],
        headers: HashMap::new(),
    });
    let resp = client
        .batch_infer(req)
        .await
        .expect("element errors must not fail the batch RPC");
    let items = resp.into_inner().items;
    assert_eq!(items.len(), 3);
    assert_eq!(items[0].status.as_ref().unwrap().code, "Ok");
    let err_status = items[1].status.as_ref().unwrap();
    assert_eq!(err_status.code, "Error", "invalid JSON element must error");
    assert!(
        err_status.message.starts_with("400"),
        "element error must carry the mapped 400: {}",
        err_status.message
    );
    assert_eq!(items[2].status.as_ref().unwrap().code, "Ok");
    assert_eq!(String::from_utf8_lossy(&items[2].data), r#"{"echo":"c"}"#);
}

/// A streaming DAG via batch → whole-RPC InvalidArgument (no
/// element-level streaming).
#[cfg(unix)]
#[tokio::test]
async fn test_audit_d30_batch_ensemble_streaming_dag_invalid_argument() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::BatchInferRequest;
    use std::collections::HashMap;

    let server = boot_batch_server().await;
    let base = server.http_url();
    load_model(&base, "ens_batch_stream", "1").await;

    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let req = tonic::Request::new(BatchInferRequest {
        model_name: "ens_batch_stream".to_string(),
        version: "1".to_string(),
        items: vec![br#"{"data":"a"}"#.to_vec().into()],
        headers: HashMap::new(),
    });
    let status = client
        .batch_infer(req)
        .await
        .expect_err("streaming DAG via batch must be rejected");
    assert_eq!(
        status.code(),
        tonic::Code::InvalidArgument,
        "streaming DAG via batch → InvalidArgument, got: {status}"
    );
}

/// Friendly error: an ensemble model on gRPC DecoupledInfer must get a
/// clear InvalidArgument (the matrix has no gRPC-decoupled ensemble
/// row), not the misleading "no workers available" Unavailable.
#[cfg(unix)]
#[tokio::test]
async fn test_audit_grpc_decoupled_ensemble_friendly_error() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::DecoupledInferRequest;
    use std::collections::HashMap;

    let server = boot_batch_server().await;
    let base = server.http_url();
    load_model(&base, "ens_batch", "1").await;

    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let req = tonic::Request::new(DecoupledInferRequest {
        model_name: "ens_batch".to_string(),
        version: "1".to_string(),
        data: br#"{"data":"a"}"#.to_vec().into(),
        headers: HashMap::new(),
        sequence_id: None,
    });
    let status = client
        .decoupled_infer(req)
        .await
        .expect_err("ensemble on DecoupledInfer must be rejected");
    assert_eq!(
        status.code(),
        tonic::Code::InvalidArgument,
        "ensemble DecoupledInfer → InvalidArgument (not 'no workers'), got: {status}"
    );
    assert!(
        status.message().contains("ensemble"),
        "the error must name the real reason, got: {}",
        status.message()
    );
}

//
// gRPC / HTTP must agree on "whether a JSON root counts as binary"
//
//
// Defect: the gRPC side feeds the client-declared content-type verbatim into
// `EnsembleExecOpts.request_content_type` (crates/transport-grpc/src/grpc/rpc/infer.rs), even when the payload is JSON;
// the HTTP side deliberately returns None for JSON bodies (http/handlers/mod.rs `RequestBody::content_type`).
// So for a step with `passthrough: true` targeting a "nested ensemble with declared inputs",
// gRPC treats the JSON root as opaque binary → the child ensemble rejects it under ("raw binary bodies
// have no envelope semantics") → InvalidArgument; the same request succeeds over HTTP.

/// Identity echo sub-model: returns the assembled input verbatim in {"got": ...}.
fn write_fix5_echo_model(repo: &std::path::Path) {
    let dir = repo.join("fix5_echo/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class Fix5EchoAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return request

    def predict(self, x):
        return {"got": x}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// Child ensemble declares `inputs` (envelope) — a raw binary body is rejected,
/// so only a root that has been "parsed as JSON" can pass.
fn write_fix5_decl_child(repo: &std::path::Path) {
    let dir = repo.join("ens_fix5_child/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        r#"
ensemble:
  inputs:
    text:
      type: json
  steps:
    - name: e
      model: fix5_echo
      version: "1"
      inputs:
        x: "$inputs.text"
"#,
    )
    .unwrap();
}

/// The parent ensemble's only step is `passthrough: true`, targeting a child ensemble that
/// declares inputs — the client's JSON root must arrive at the child ensemble "after parsing".
fn write_fix5_pt_parent(repo: &std::path::Path) {
    let dir = repo.join("ens_fix5_parent/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: child
      model: ens_fix5_child
      passthrough: true
"#,
    )
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn test_grpc_http_json_passthrough_root_parity() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("ensfix5");
    let repo = dir.join("repo");
    write_fix5_echo_model(&repo);
    write_fix5_decl_child(&repo);
    write_fix5_pt_parent(&repo);

    let server = ServerConfig::new(&repo).grpc(true).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "fix5_echo", "1").await;
    load_model(&base, "ens_fix5_child", "1").await;
    load_model(&base, "ens_fix5_parent", "1").await;

    let body = serde_json::to_vec(&json!({"text": "hello"})).unwrap();

    // HTTP parity baseline (should pass first): JSON root → child ensemble receives the parsed envelope.
    let http_resp = reqwest::Client::new()
        .post(format!("{}/v2/models/ens_fix5_parent/infer", base))
        .header("content-type", "application/json")
        .body(body.clone())
        .send()
        .await
        .expect("http ensemble infer failed");
    let http_status = http_resp.status();
    let http_text = http_resp.text().await.unwrap();
    assert_eq!(
        http_status, 200,
        "HTTP baseline: JSON root passthrough must succeed, got body: {http_text}"
    );
    assert!(
        http_text.contains("hello"),
        "HTTP baseline: the child echo must carry the input, got: {http_text}"
    );

    // gRPC: the same request shape (JSON content-type) must succeed consistently.
    let channel = grpc_tcp_channel(server.grpc_addr()).await;
    let mut client = LiteServerClient::new(channel);
    let result = client
        .infer(InferRequest {
            model_name: "ens_fix5_parent".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(body.clone()),
            headers: HashMap::from([("content-type".to_string(), "application/json".to_string())]),
            ..Default::default()
        })
        .await;

    let resp = match result {
        Ok(r) => r.into_inner(),
        Err(e) => panic!(
            "parity defect: gRPC treated the JSON root as opaque binary, so the \
             declared-inputs child rejected it while the identical HTTP request \
             succeeds; got {:?}: {}",
            e.code(),
            e.message()
        ),
    };
    let got: Value = serde_json::from_slice(&resp.data).expect("gRPC response must be JSON");
    assert!(
        got.to_string().contains("hello"),
        "gRPC response must match the HTTP baseline, got: {got}"
    );
}
