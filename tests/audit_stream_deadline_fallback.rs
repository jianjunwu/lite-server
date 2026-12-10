// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Evidence tests — streaming server.timeout fallback leak (deadline.rs
//! contract vs. implementation).
//!
//! Contract (crates/engine/src/deadline.rs module docs + crates/transport-grpc/src/grpc/rpc/stream.rs comments): for streaming,
//! the OVERALL deadline is activated only when the client explicitly specifies one
//! (x-lite-timeout / grpc-timeout) — "long streams are not bound by the overall deadline
//! under the default configuration" / "long streams keep flowing untouched". But every
//! streaming endpoint unconditionally writes `deadline.unix_ns` — including the fallback
//! value from `server.timeout` (default 30s), with client_specified=false — into
//! `StreamOpen.meta.deadline_unix_ns` (crates/transport-http/src/http/handlers/inference.rs,
//! crates/transport-grpc/src/grpc/rpc/stream.rs, crates/transport-grpc/src/grpc/rpc/bidi.rs, crates/transport-grpc/src/grpc/rpc/decoupled.rs,
//! crates/transport-http/src/http/handlers/bidi.rs, crates/transport-http/src/http/handlers/custom_routes/mod.rs), while the worker cooperatively checks
//! that field between every two chunks and truncates the stream (python worker/streaming.py
//! `_deadline_passed`, lines 898/917). Result: as soon as ops sets server.timeout
//! (documented default 30s, docs/configuration.md:19), every long stream exceeding that value
//! is silently truncated on the worker side, directly contradicting the gateway's policy intent.
//!
//! Real server subprocess + model fixtures on OS-assigned port 0 with
//! bound-file endpoint discovery.

mod common;

use common::server_harness::{ServerConfig, TestDir};
use serde_json::{json, Value};
use std::time::Duration;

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
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

//
// Fixture: non-ensemble streaming model, 0.5s per chunk, one chunk per word.
//

fn write_slowgen(repo: &std::path::Path) {
    let dir = repo.join("slowgen").join("1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"import time
from lite_server import LitAPI


class SlowGenAPI(LitAPI):
    def setup(self, device):
        self.device = device

    async def decode_request(self, request, ctx=None):
        return request.get("text", "")

    async def predict(self, x, ctx=None):
        return {"tokens": x.split()}

    def stream_predict(self, request, ctx=None):
        for w in request.split():
            time.sleep(0.5)
            yield {"token": w}

    async def encode_response(self, output, ctx=None):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// Boot a per-test repo on port 0 with the given models loaded at startup.
async fn boot(
    timeout_secs: f64,
    with_ensemble: bool,
) -> (String, common::server_harness::RunningServer) {
    let dir = TestDir::with_label("deadline");
    let repo = dir.join("repo");
    write_slowgen(&repo);
    if with_ensemble {
        write_ensemble(&repo, "ensslow", ENS_SLOW_YAML);
    }
    let models: &[&str] = if with_ensemble {
        &["slowgen", "ensslow"]
    } else {
        &["slowgen"]
    };
    let server = ServerConfig::new(&repo)
        .timeout(timeout_secs)
        .load_models(models)
        .start_in(dir)
        .await;
    let base = server.http_url();
    (base, server)
}

//
// Evidence: the server.timeout fallback value is propagated via StreamOpen.meta and the
// worker truncates long streams, while the gateway deliberately does not arm an overall
// bound for a deadline the client did not specify.
//

/// Data/range-assumption dimension: server.timeout = 2s, a stream of 6 chunks × 0.5s ≈ 3s,
/// with the client not specifying x-lite-timeout. Contract: the stream is not bound by the
/// overall deadline (client_specified=false) and should collect all 6 chunks and end normally.
/// Current behavior: the worker truncates at 2s based on meta.deadline_unix_ns, and the client
/// receives an error frame after roughly the 4th chunk, silently truncating the stream.
#[tokio::test]
async fn test_audit_data_server_timeout_fallback_truncates_long_stream() {
    let (base, server) = boot(2.0, false).await;
    assert!(
        wait_model_ready(&base, "slowgen", 30).await,
        "slowgen must load\n--- server log tail ---\n{}",
        server.log_tail(50)
    );

    // No x-lite-timeout header: the client specified NO deadline, so the stream
    // must not be overall-deadline-bounded at all.
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/slowgen/events", base))
        .header("Content-Type", "application/json")
        .json(&json!({"text": "w1 w2 w3 w4 w5 w6"}))
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .expect("SSE request failed");
    assert_eq!(resp.status(), 200, "stream must open");
    let body = resp.text().await.expect("SSE body read failed");

    let chunks = body.matches("\"token\"").count();
    assert_eq!(
        chunks, 6,
        "all 6 chunks must arrive — the client specified no deadline, so \
         server.timeout must not truncate the stream; body:\n{body}"
    );
    assert!(
        !body.contains("deadline"),
        "the stream must not be cut by the worker-side deadline fallback; body:\n{body}"
    );
}

//
// Anti-overcorrection guard + ensemble streaming tail e2e (both boundaries of the fix)
//

fn write_ensemble(repo: &std::path::Path, name: &str, yaml: &str) {
    let dir = repo.join(name).join("1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("config.yaml"), yaml).unwrap();
}

/// Single streaming step: the request text flows straight into slowgen.
const ENS_SLOW_YAML: &str = r#"ensemble:
  steps:
    - name: tail
      model: slowgen
      version: "1"
      stream: true
      inputs:
        text: "$request.text"
"#;

async fn read_sse_body(base: &str, model: &str, extra_headers: &[(&str, &str)]) -> String {
    let client = reqwest::Client::new();
    let mut req = client
        .post(format!("{}/v2/models/{}/events", base, model))
        .header("Content-Type", "application/json")
        .json(&json!({"text": "w1 w2 w3 w4 w5 w6"}))
        .timeout(Duration::from_secs(20));
    for (k, v) in extra_headers {
        req = req.header(*k, *v);
    }
    let resp = req.send().await.expect("SSE request failed");
    assert_eq!(resp.status(), 200, "stream must open");
    resp.text().await.expect("SSE body read failed")
}

/// Anti-overcorrection guard: after fixing "fallback is not propagated", an explicitly
/// client-specified deadline must still take effect — with x-lite-timeout: 1 the stream is
/// truncated at ~1s (error frame contains the deadline), proving the client_specified value
/// is still propagated via meta and enforced by the worker/gateway.
#[tokio::test]
async fn test_audit_guard_client_timeout_still_truncates_stream() {
    let (base, server) = boot(2.0, false).await;
    assert!(
        wait_model_ready(&base, "slowgen", 30).await,
        "slowgen must load\n--- server log tail ---\n{}",
        server.log_tail(50)
    );

    let start = std::time::Instant::now();
    let body = read_sse_body(&base, "slowgen", &[("x-lite-timeout", "1")]).await;
    let elapsed = start.elapsed();

    let chunks = body.matches("\"token\"").count();
    assert!(
        chunks < 6,
        "a client-specified 1s deadline must truncate the 3s stream; got {chunks} chunks; body:\n{body}"
    );
    assert!(
        body.contains("deadline"),
        "the terminal error frame must carry the deadline signal (reason=deadline); body:\n{body}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "the 1s client deadline must fire promptly, not at the 2s fallback or later; elapsed {elapsed:?}"
    );
}

/// Ensemble streaming tail in the same scenario end-to-end: server.timeout=2s, client does
/// not specify a deadline, through a DAG with an ensemble pre-layer (keeps the fallback, unary
/// semantics) + a streaming tail (client-gated); all 6 chunks must arrive — the tail's step
/// meta does not carry the fallback value.
#[tokio::test]
async fn test_audit_data_ensemble_tail_stream_not_truncated_by_fallback() {
    let (base, server) = boot(2.0, true).await;
    assert!(
        wait_model_ready(&base, "ensslow", 30).await,
        "ensslow must load\n--- server log tail ---\n{}",
        server.log_tail(50)
    );

    let body = read_sse_body(&base, "ensslow", &[]).await;
    let chunks = body.matches("\"token\"").count();
    assert_eq!(
        chunks, 6,
        "ensemble tail: all 6 chunks must arrive — the streaming step's deadline \
         base is client-gated, so server.timeout must not truncate it; body:\n{body}"
    );
    assert!(
        !body.contains("deadline"),
        "ensemble tail must not be cut by the fallback; body:\n{body}"
    );
}

/// Anti-overcorrection guard on the ensemble side: an explicit client x-lite-timeout: 1,
/// after gating via EnsembleExecOpts.deadline_client_specified, must still become the streaming
/// step's base value, truncating at ~1s.
#[tokio::test]
async fn test_audit_guard_ensemble_tail_client_timeout_still_truncates() {
    let (base, server) = boot(30.0, true).await;
    assert!(
        wait_model_ready(&base, "ensslow", 30).await,
        "ensslow must load\n--- server log tail ---\n{}",
        server.log_tail(50)
    );

    let body = read_sse_body(&base, "ensslow", &[("x-lite-timeout", "1")]).await;
    let chunks = body.matches("\"token\"").count();
    assert!(
        chunks < 6,
        "ensemble tail: a client-specified 1s deadline must truncate the stream; \
         got {chunks} chunks; body:\n{body}"
    );
    assert!(
        body.contains("deadline"),
        "the terminal error frame must carry the deadline signal; body:\n{body}"
    );
}
