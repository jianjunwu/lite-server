// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end KServe unary scheduling parameters over a real server.
//!
//! Boots `lite-server-core` and checks that the top-level `parameters`
//! object of a KServe request behaves like the equivalent scheduling
//! headers: `timeout` (microseconds) sets the client deadline, `sequence_id`
//! reaches the worker wire metadata, `priority` maps onto the lower-only
//! internal range without ever preempting default traffic, an explicit
//! header always wins over the body, and `/v2` declares the `parameters`
//! extension.
//!
//! The echo-worker backend has no delay or worker-id probe, so the deadline
//! cases use a 1µs timeout (expires before dispatch — deterministic) and a
//! generous timeout (proves the alias does not break normal flow). The
//! priority cases boot a minimal Python model that echoes the wire
//! `x-lite-priority` header; the dispatch order those values produce is
//! pinned by the engine priority-channel tests (the queue collector pops
//! greedily, so a spaced-request reorder is not observable end to end).
//!
//! The sequence-lifecycle cases run against the echo backend's include_meta
//! probe, which reports the wire `sequence_id` / `sequence_start` /
//! `sequence_end` values, and pin the admission state machine end to end:
//! start -> middle -> end flows with 200 on each leg, while duplicate start,
//! end on unknown, and any traffic on a closed id are 409, and a true marker
//! without a sequence_id is 400. Each case uses its own model and sequence
//! id so the per-process registry cannot cross-contaminate cases.

mod common;

use common::process_guard::assert_no_repo_processes;
use common::server_harness::{
    executable_path, project_root, target_dir, RunningServer, ServerConfig, TestDir,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

/// Locate the reference backend, building it on demand for package-scoped
/// runs (`cargo test -p lite-server`, cargo-mutants). Memoized per process;
/// Cargo's target lock serializes concurrent builds across test binaries.
fn echo_worker_bin() -> PathBuf {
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

fn fresh_repo(dir: &Path) -> PathBuf {
    dir.join("repo")
}

/// Repository with one `backend: rust` echo model.
fn echo_repo(dir: &Path, model: &str) -> PathBuf {
    let repo = fresh_repo(dir);
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(version_dir.join("bin")).unwrap();
    std::fs::write(
        version_dir.join("config.yaml"),
        "backend: rust\n\
         accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: false\n",
    )
    .unwrap();
    let destination = version_dir
        .join("bin")
        .join(format!("{model}{}", std::env::consts::EXE_SUFFIX));
    std::fs::copy(echo_worker_bin(), &destination).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&destination, permissions).unwrap();
    }
    repo.canonicalize().unwrap_or(repo)
}

/// Repository with one Python model whose predict echoes the
/// `x-lite-priority` value it sees on the worker wire metadata, so the test
/// can observe the injected header end to end.
fn priority_probe_repo(dir: &Path, model: &str) -> PathBuf {
    let repo = fresh_repo(dir);
    let version_dir = repo.join(model).join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(
        version_dir.join("model.py"),
        r#"from lite_server import LitAPI


class PriorityProbeAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request["inputs"][0]["data"][0]

    def predict(self, x, ctx):
        return {"output": x * 2,
                "priority_seen": ctx.meta.headers.get("x-lite-priority")}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        version_dir.join("config.yaml"),
        "accelerator: cpu\n\
         devices: 1\n\
         workers_per_device: 1\n\
         max_batch_size: 1\n\
         batch_timeout: 0.0\n\
         stream: false\n",
    )
    .unwrap();
    repo.canonicalize().unwrap_or(repo)
}

/// Boot the core on a fresh repository, load the model, wait for readiness.
async fn boot(dir: TestDir, repo: &Path, model: &str) -> (RunningServer, String) {
    let server = ServerConfig::new(repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/v2/repository/models/{model}/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    server.wait_model_ready(model).await;
    (server, base)
}

/// A minimal KServe envelope with the given extra top-level fields merged in.
fn envelope(extra: Value) -> Value {
    let mut body = json!({
        "inputs": [{"name": "input", "shape": [1], "datatype": "INT64", "data": [21]}]
    });
    let object = body.as_object_mut().unwrap();
    for (key, value) in extra.as_object().unwrap() {
        object.insert(key.clone(), value.clone());
    }
    body
}

async fn post_json(
    base: &str,
    model: &str,
    body: &Value,
    headers: &[(&str, &str)],
) -> (u16, Value) {
    let client = reqwest::Client::new();
    let mut request = client.post(format!("{base}/v2/models/{model}/infer"));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let resp = request.json(body).send().await.expect("infer request");
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, body)
}

#[tokio::test]
async fn parameters_timeout_sets_the_client_deadline() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "params_timeout");
    let (server, base) = boot(dir, &repo, "params_timeout").await;

    // 1µs expires before dispatch — the deadline alias must fire as 504.
    let (status, _) = post_json(
        &base,
        "params_timeout",
        &envelope(json!({"parameters": {"timeout": 1}})),
        &[],
    )
    .await;
    assert_eq!(status, 504, "a 1us body timeout must expire the request");

    // A generous body timeout lets the request complete normally.
    let (status, _) = post_json(
        &base,
        "params_timeout",
        &envelope(json!({"parameters": {"timeout": 30_000_000}})),
        &[],
    )
    .await;
    assert_eq!(status, 200, "a generous body timeout must not break flow");

    // Header wins: an explicit generous header defeats the tiny body value.
    let (status, _) = post_json(
        &base,
        "params_timeout",
        &envelope(json!({"parameters": {"timeout": 1}})),
        &[("x-lite-timeout", "30")],
    )
    .await;
    assert_eq!(status, 200, "an explicit x-lite-timeout header must win");

    // Malformed values degrade to no hint — the request succeeds.
    for bad in [json!("bogus"), json!(-5), json!(0), json!(1.5)] {
        let (status, _) = post_json(
            &base,
            "params_timeout",
            &envelope(json!({"parameters": {"timeout": bad}})),
            &[],
        )
        .await;
        assert_eq!(status, 200, "malformed timeout {bad} must be ignored");
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_timeout_rides_the_triton_binary_head() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "params_bin");
    let (server, base) = boot(dir, &repo, "params_bin").await;

    let head = json!({
        "inputs": [{"name": "input", "shape": [1], "datatype": "INT64",
                    "parameters": {"binary_data_size": 8}}],
        "parameters": {"timeout": 1}
    });
    let head_bytes = serde_json::to_vec(&head).unwrap();
    let mut body = head_bytes.clone();
    body.extend_from_slice(&21i64.to_le_bytes());
    let resp = reqwest::Client::new()
        .post(format!("{base}/v2/models/params_bin/infer"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", head_bytes.len())
        .body(body)
        .send()
        .await
        .expect("binary infer request");
    assert_eq!(
        resp.status().as_u16(),
        504,
        "a binary-head 1us timeout must expire the request"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_id_reaches_the_worker_wire_meta() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "params_seq");
    let (server, base) = boot(dir, &repo, "params_seq").await;

    // The echo backend's include_meta probe reports the wire sequence_id.
    let (status, body) = post_json(
        &base,
        "params_seq",
        &envelope(json!({"include_meta": true, "parameters": {"sequence_id": "seq-param-1"}})),
        &[],
    )
    .await;
    assert_eq!(status, 200, "infer failed: {body}");
    assert_eq!(
        body["sequence_id"],
        json!("seq-param-1"),
        "a string sequence_id must reach the worker meta: {body}"
    );

    let (status, body) = post_json(
        &base,
        "params_seq",
        &envelope(json!({"include_meta": true, "parameters": {"sequence_id": 4242}})),
        &[],
    )
    .await;
    assert_eq!(status, 200, "infer failed: {body}");
    assert_eq!(
        body["sequence_id"],
        json!("4242"),
        "a uint64 sequence_id must render to its decimal string: {body}"
    );

    // Header wins over the body parameter.
    let (status, body) = post_json(
        &base,
        "params_seq",
        &envelope(json!({"include_meta": true, "parameters": {"sequence_id": "body-seq"}})),
        &[("x-sequence-id", "hdr-seq")],
    )
    .await;
    assert_eq!(status, 200, "infer failed: {body}");
    assert_eq!(
        body["sequence_id"],
        json!("hdr-seq"),
        "an explicit x-sequence-id header must win: {body}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_lifecycle_start_middle_end_reaches_the_worker() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "seq_lifecycle_flow");
    let (server, base) = boot(dir, &repo, "seq_lifecycle_flow").await;

    // Start opens the sequence: 200 and the boundary markers on the wire.
    let (status, body) = post_json(
        &base,
        "seq_lifecycle_flow",
        &envelope(json!({
            "include_meta": true,
            "parameters": {"sequence_id": "lc-flow-1", "sequence_start": true}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "start failed: {body}");
    assert_eq!(
        body["sequence_id"],
        json!("lc-flow-1"),
        "the worker must see the sequence id: {body}"
    );
    assert_eq!(
        body["sequence_start"],
        json!(true),
        "the worker must see the start marker: {body}"
    );
    assert_eq!(
        body["sequence_end"],
        Value::Null,
        "a start-only request must not set the end marker: {body}"
    );

    // A middle request keeps the sequence open and carries no markers.
    let (status, body) = post_json(
        &base,
        "seq_lifecycle_flow",
        &envelope(json!({
            "include_meta": true,
            "parameters": {"sequence_id": "lc-flow-1"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "middle request failed: {body}");
    assert_eq!(
        body["sequence_id"],
        json!("lc-flow-1"),
        "the worker must see the sequence id: {body}"
    );
    assert_eq!(
        body["sequence_start"],
        Value::Null,
        "a middle request must not set the start marker: {body}"
    );
    assert_eq!(
        body["sequence_end"],
        Value::Null,
        "a middle request must not set the end marker: {body}"
    );

    // End closes the sequence and reports the end marker.
    let (status, body) = post_json(
        &base,
        "seq_lifecycle_flow",
        &envelope(json!({
            "include_meta": true,
            "parameters": {"sequence_id": "lc-flow-1", "sequence_end": true}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "end failed: {body}");
    assert_eq!(
        body["sequence_id"],
        json!("lc-flow-1"),
        "the worker must see the sequence id: {body}"
    );
    assert_eq!(
        body["sequence_end"],
        json!(true),
        "the worker must see the end marker: {body}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_lifecycle_rejects_a_duplicate_start() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "seq_lifecycle_dup");
    let (server, base) = boot(dir, &repo, "seq_lifecycle_dup").await;

    let (status, body) = post_json(
        &base,
        "seq_lifecycle_dup",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-dup-1", "sequence_start": true}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "start failed: {body}");

    let (status, _) = post_json(
        &base,
        "seq_lifecycle_dup",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-dup-1", "sequence_start": true}
        })),
        &[],
    )
    .await;
    assert_eq!(
        status, 409,
        "a second start on an open sequence must conflict"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_lifecycle_rejects_end_on_an_unknown_id() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "seq_lifecycle_end_unknown");
    let (server, base) = boot(dir, &repo, "seq_lifecycle_end_unknown").await;

    let (status, _) = post_json(
        &base,
        "seq_lifecycle_end_unknown",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-end-unknown-1", "sequence_end": true}
        })),
        &[],
    )
    .await;
    assert_eq!(
        status, 409,
        "ending a sequence that was never started must conflict"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_lifecycle_rejects_traffic_on_a_closed_id() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "seq_lifecycle_closed");
    let (server, base) = boot(dir, &repo, "seq_lifecycle_closed").await;

    let (status, body) = post_json(
        &base,
        "seq_lifecycle_closed",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-closed-1", "sequence_start": true}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "start failed: {body}");
    let (status, body) = post_json(
        &base,
        "seq_lifecycle_closed",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-closed-1", "sequence_end": true}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "end failed: {body}");

    // A plain request on a closed id is a conflict.
    let (status, _) = post_json(
        &base,
        "seq_lifecycle_closed",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-closed-1"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 409, "a plain request on a closed id must conflict");

    // A new start on a closed id is a conflict until the TTL reaps it.
    let (status, _) = post_json(
        &base,
        "seq_lifecycle_closed",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-closed-1", "sequence_start": true}
        })),
        &[],
    )
    .await;
    assert_eq!(status, 409, "a new start on a closed id must conflict");

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_lifecycle_requires_an_id_for_a_true_marker() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "seq_lifecycle_missing_id");
    let (server, base) = boot(dir, &repo, "seq_lifecycle_missing_id").await;

    for marker in ["sequence_start", "sequence_end"] {
        let (status, _) = post_json(
            &base,
            "seq_lifecycle_missing_id",
            &envelope(json!({"parameters": {marker: true}})),
            &[],
        )
        .await;
        assert_eq!(
            status, 400,
            "{marker} without a sequence_id must be a validation error"
        );
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_sequence_lifecycle_one_request_start_end_then_plain_conflicts() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "seq_lifecycle_one_shot");
    let (server, base) = boot(dir, &repo, "seq_lifecycle_one_shot").await;

    // A single request carrying both markers is a valid one-request sequence.
    let (status, body) = post_json(
        &base,
        "seq_lifecycle_one_shot",
        &envelope(json!({
            "include_meta": true,
            "parameters": {
                "sequence_id": "lc-one-shot-1",
                "sequence_start": true,
                "sequence_end": true
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200, "one-request start+end failed: {body}");
    assert_eq!(
        body["sequence_start"],
        json!(true),
        "the worker must see the start marker: {body}"
    );
    assert_eq!(
        body["sequence_end"],
        json!(true),
        "the worker must see the end marker: {body}"
    );

    // The committed id is closed: any further request on it conflicts.
    let (status, _) = post_json(
        &base,
        "seq_lifecycle_one_shot",
        &envelope(json!({
            "parameters": {"sequence_id": "lc-one-shot-1"}
        })),
        &[],
    )
    .await;
    assert_eq!(
        status, 409,
        "a plain request after a one-request start+end must conflict"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn parameters_priority_maps_onto_the_lower_only_wire_header() {
    let dir = TestDir::new();
    let repo = priority_probe_repo(dir.path(), "params_prio");
    let (server, base) = boot(dir, &repo, "params_prio").await;

    // The probe reports the exact header value the queue consumes; the
    // engine channel tests pin the dispatch order those values produce
    // (default first, then strictly decreasing). The spaced-request heap
    // reorder itself is not observable end to end: the collector pops
    // greedily, so ordering is asserted at the channel level instead.
    let cases: [(Value, Option<&str>); 5] = [
        (json!(0), None),
        (json!(1), None),
        (json!(2), Some("-1")),
        (json!(3), Some("-2")),
        (json!(i64::MAX), Some("-2147483648")),
    ];
    for (priority, expected) in cases {
        let (status, body) = post_json(
            &base,
            "params_prio",
            &envelope(json!({"parameters": {"priority": priority}})),
            &[],
        )
        .await;
        assert_eq!(status, 200, "infer failed: {body}");
        assert_eq!(
            body["priority_seen"],
            json!(expected),
            "triton priority {priority} must map to {expected:?}: {body}"
        );
    }

    // Header wins over the body parameter.
    let (status, body) = post_json(
        &base,
        "params_prio",
        &envelope(json!({"parameters": {"priority": 3}})),
        &[("x-lite-priority", "-7")],
    )
    .await;
    assert_eq!(status, 200, "infer failed: {body}");
    assert_eq!(
        body["priority_seen"],
        json!("-7"),
        "an explicit x-lite-priority header must win: {body}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn server_metadata_declares_the_parameters_extension() {
    let dir = TestDir::new();
    let repo = echo_repo(dir.path(), "params_meta");
    let (server, base) = boot(dir, &repo, "params_meta").await;

    let body: Value = reqwest::Client::new()
        .get(format!("{base}/v2"))
        .send()
        .await
        .expect("server metadata request")
        .json()
        .await
        .expect("server metadata json");
    let extensions = body["extensions"].as_array().expect("extensions array");
    assert!(
        extensions.iter().any(|e| e == "parameters"),
        "extensions must declare parameters: {body}"
    );
    for unclaimed in ["schedule_policy", "sequence"] {
        assert!(
            !extensions.iter().any(|e| e == unclaimed),
            "{unclaimed} semantics do not exist and must not be claimed: {body}"
        );
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}
