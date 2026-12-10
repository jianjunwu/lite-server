//! Warmup e2e coverage: exact execution counts at load and after
//! respawn, streaming warmup modes, the failure lifecycle, and
//! custom-route dispatch. Shares the parent harness (port allocator,
//! serial lock, boot helpers) — same binary, no extra e2e target.

use super::*;

/// Boot a server and model repository WITHOUT loading: warmup-failure tests
/// must drive the load request themselves (it returns an error status) and
/// must not wait for Ready.
async fn start_with_warmup(
    model: &str,
    extra_config: &str,
    warmup_body: &str,
) -> (TestServer, String, PathBuf) {
    let port = next_test_port();
    let repo = unique_repo(model, extra_config, warmup_body);
    let server = start_server(&[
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
    (server, format!("http://127.0.0.1:{port}"), repo)
}

pub(super) async fn boot_with_warmup(
    model: &str,
    extra_config: &str,
    warmup_body: &str,
) -> (TestServer, String, PathBuf) {
    let (server, base, repo) = start_with_warmup(model, extra_config, warmup_body).await;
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

/// The echo worker's own predict counter plus its process identity. Route
/// calls can park server-side while a recycled worker is being replaced, so a
/// short client timeout turns that window into a skippable `None` instead of
/// a long stall.
async fn try_predict_state(base: &str, model: &str) -> Option<Value> {
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .ok()?
        .get(format!("{base}/v2/models/{model}/echo/predicts"))
        .send()
        .await
        .ok()?;
    response.json().await.ok()
}

async fn predict_state(base: &str, model: &str) -> Value {
    try_predict_state(base, model)
        .await
        .expect("predicts route JSON")
}

#[tokio::test]
#[serial]
async fn rust_worker_runs_warmup_before_ready() {
    // A `\<newline>` string continuation strips leading whitespace, which
    // would flatten this nested YAML into ignored top-level keys (the version
    // config tolerates unknown fields) and silently disable warmup — the
    // exact regression this test exists to catch. Indent explicitly.
    let (server, base, _repo) = boot_with(
        "rust_warmup",
        "policies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 3\n",
    )
    .await;

    // Readiness is published only after warmup finishes. The echo worker
    // counts every `predict` call (warmup dummies and client inferences
    // alike) on its `/echo/predicts` route, so exactly `iterations` runs at
    // Ready time proves the warmup sample set executed in full before
    // readiness — none missing, none extra (worker scope, one worker here).
    let state = predict_state(&base, "rust_warmup").await;
    assert_eq!(
        state["predicts"],
        json!(3),
        "warmup must run exactly `iterations` times before Ready: {state}"
    );

    // A real inference afterwards is distinguishable from the warmup runs:
    // the counter advances by exactly one more predict call.
    let (status, body) = infer_json(&base, "rust_warmup", json!({"input": 3})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["output"], json!(6));
    let state = predict_state(&base, "rust_warmup").await;
    assert_eq!(
        state["predicts"],
        json!(4),
        "one client inference adds exactly one predict: {state}"
    );

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_reruns_full_warmup_after_respawn() {
    let (server, base, _repo) = boot_with(
        "rust_rewarm",
        "max_requests: 2\nmax_requests_jitter: 0\npolicies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 2\n",
    )
    .await;

    // Load-time warmup (worker scope, one worker): exactly the configured
    // sample set ran before Ready. The pid identifies the answering process
    // so the respawn below is detected by identity, not timing.
    let state = predict_state(&base, "rust_rewarm").await;
    assert_eq!(
        state["predicts"],
        json!(2),
        "load warmup must run exactly `iterations` times before Ready: {state}"
    );
    let first_pid = state["pid"]
        .as_u64()
        .unwrap_or_else(|| panic!("worker pid missing: {state}"));

    // Warmup dummies do not consume the recycle budget, so the second real
    // inference is the request that trips `max_requests: 2`.
    for (input, output) in [(5, 10), (6, 12)] {
        let (status, body) = infer_json(&base, "rust_rewarm", json!({"input": input})).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["output"], json!(output));
    }

    // Poll until a DIFFERENT pid answers the route: the old process is gone
    // and the replacement is serving. Route errors while the slot is empty
    // are expected and skipped.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let second_pid = loop {
        if let Some(state) = try_predict_state(&base, "rust_rewarm").await {
            if let Some(pid) = state["pid"].as_u64() {
                if pid != first_pid {
                    break pid;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "replacement worker never took over the route"
        );
        sleep(Duration::from_millis(100)).await;
    };

    // The replacement is a fresh process: its counter can only reflect its
    // pinned respawn re-warm (the full 2-unit sample set) — no client
    // request ever reached it. The re-warm runs as a background task after
    // the slot rejoins rotation, so intermediate reads below 2 are the
    // re-warm still in flight, and a replacement that never re-warms (or
    // under-warms) never reaches 2 before the deadline.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(state) = try_predict_state(&base, "rust_rewarm").await {
            if state["pid"].as_u64() == Some(second_pid) && state["predicts"].as_u64() == Some(2) {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "replacement worker (pid {second_pid}) never completed its re-warm"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // One client inference advances the replacement to three predicts without
    // reaching its own recycle budget, proving the count rested at exactly
    // the re-warm sample-set size and that the same process serves traffic.
    let (status, body) = infer_json(&base, "rust_rewarm", json!({"input": 7})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["output"], json!(14));
    let state = predict_state(&base, "rust_rewarm").await;
    assert_eq!(state["pid"].as_u64(), Some(second_pid), "{state}");
    assert_eq!(
        state["predicts"].as_u64(),
        Some(3),
        "one client inference must add exactly one predict after re-warm: {state}"
    );

    drop(server);
}

async fn lifecycle_state(base: &str, model: &str) -> Value {
    reqwest::Client::new()
        .get(format!("{base}/v2/models/{model}/echo/lifecycle"))
        .send()
        .await
        .expect("lifecycle route request")
        .json()
        .await
        .expect("lifecycle route JSON")
}

/// Poll the lifecycle route until `stream_closes` reaches `expected`. The
/// worker's close callback fires after the engine may already report Ready
/// (the first_chunk cancel in particular races the ready transition), so the
/// exact execution count is a convergence, not a single read.
async fn wait_stream_closes(base: &str, model: &str, expected: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let lifecycle = lifecycle_state(base, model).await;
        if lifecycle["stream_closes"].as_u64() == Some(expected) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "stream warmup never reached {expected} closes: {lifecycle}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// Shared assertions for a streaming-warmup model: exactly `iterations`
/// stream sessions ran before serving (one close per session, and no client
/// stream ever reaches this model), and the `completion` mode discriminates
/// cancel from drain — the paced echo stream (3 chunks, 50 ms apart) lets a
/// `first_chunk` cancel deterministically land mid-stream (last closed
/// stream: 1 chunk) while `drain` consumes all 3.
async fn assert_stream_warmup(base: &str, model: &str, expected_chunks: u64) {
    wait_stream_closes(base, model, 2).await;

    // The unary probe echoes the last closed stream's stats. Warmup dummies
    // never touch `predict`, so the two counters stay cleanly separated.
    let (status, body) = infer_json(
        base,
        model,
        json!({"input": 3, "include_stream_stats": true}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["output"], json!(6));
    assert_eq!(
        body["stream_stats"]["chunks"],
        json!(expected_chunks),
        "last warmup stream must record {expected_chunks} chunk(s): {body}"
    );

    let state = predict_state(base, model).await;
    assert_eq!(
        state["predicts"],
        json!(1),
        "only the unary probe reached predict: {state}"
    );
    let lifecycle = lifecycle_state(base, model).await;
    assert_eq!(
        lifecycle["stream_closes"],
        json!(2),
        "no extra stream sessions after warmup: {lifecycle}"
    );
}

/// Dummy warmup body shared by both stream-warmup tests: the generator
/// paces chunks 50 ms apart so the core's `first_chunk` cancel has a
/// deterministic window to land mid-stream.
const PACED_WARMUP_BODY: &str = "{\"input\": 1, \"chunk_delay_ms\": 50}\n";

#[tokio::test]
#[serial]
async fn rust_worker_stream_warmup_first_chunk_cancels_after_first_frame() {
    let (server, base, _repo) = boot_with_warmup(
        "rust_swarmup_first_chunk",
        "stream: true\npolicies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 2\n        mode: stream\n        completion: first_chunk\n",
        PACED_WARMUP_BODY,
    )
    .await;

    assert_stream_warmup(&base, "rust_swarmup_first_chunk", 1).await;

    drop(server);
}

#[tokio::test]
#[serial]
async fn rust_worker_stream_warmup_drain_consumes_to_done() {
    let (server, base, _repo) = boot_with_warmup(
        "rust_swarmup_drain",
        "stream: true\npolicies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 2\n        mode: stream\n        completion: drain\n",
        PACED_WARMUP_BODY,
    )
    .await;

    assert_stream_warmup(&base, "rust_swarmup_drain", 3).await;

    drop(server);
}

/// Find a version's entry in /health — a Failed version stays registered
/// there with its `last_failure`, unlike the client-facing surfaces.
async fn health_version_entry(base: &str, model: &str) -> Value {
    let body: Value = reqwest::Client::new()
        .get(format!("{base}/health"))
        .send()
        .await
        .expect("health request")
        .json()
        .await
        .expect("health JSON");
    body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == model)
        .and_then(|m| {
            m["versions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["version"] == "1")
        })
        .unwrap_or_else(|| panic!("{model}/1 must be registered in /health: {body}"))
        .clone()
}

#[tokio::test]
#[serial]
async fn rust_worker_warmup_failure_marks_version_failed() {
    // The dummy deterministically returns a typed `unavailable` error from
    // the echo backend's shared error probe, so the warmup run itself fails
    // (not the load plumbing).
    let (server, base, repo) = start_with_warmup(
        "rust_warmup_fail",
        "policies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 1\n",
        "{\"error\": \"unavailable\"}\n",
    )
    .await;
    let client = reqwest::Client::new();

    // The load RPC surfaces the warmup failure as an error status with the
    // sanitized server_error shape — internal failure phrasing must not leak
    // into the client body.
    let resp = client
        .post(format!(
            "{base}/v2/repository/models/rust_warmup_fail/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert!(
        !resp.status().is_success(),
        "warmup-failing load must error, got {}",
        resp.status()
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], json!("server_error"), "{body}");
    let message = body["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        message.contains("unavailable"),
        "sanitized message must say unavailable: {body}"
    );
    assert!(
        !message.contains("warmup inference returned error"),
        "internal failure phrasing leaked: {body}"
    );

    // The failed load returns only after the version reaches Failed and its
    // workers are torn down, so readiness can be checked without a timed wait.
    let body: Value = client
        .get(format!("{base}/v2/models/rust_warmup_fail/ready"))
        .send()
        .await
        .expect("readiness request")
        .json()
        .await
        .expect("readiness JSON");
    assert_eq!(body["ready"], json!(false), "{body}");

    // /health keeps the version registered as Failed with a last_failure
    // reason (the observability surface, unlike the client body, carries the
    // failure detail).
    let entry = health_version_entry(&base, "rust_warmup_fail").await;
    assert_eq!(entry["status"], json!("failed"), "{entry}");
    let reason = entry["last_failure"]
        .as_str()
        .expect("last_failure must be set: {entry}");
    assert!(
        reason.contains("warmup"),
        "last_failure must identify the warmup failure: {entry}"
    );

    // Live inference is refused — a Failed version must never answer as if
    // it were serving.
    let (status, body) = infer_json(&base, "rust_warmup_fail", json!({"input": 3})).await;
    assert!(
        !status.is_success(),
        "failed version must not serve inference: {status} {body}"
    );
    assert!(
        body.get("output").is_none(),
        "failed version must not return a result body: {body}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn rust_worker_warmup_timeout_marks_version_failed() {
    // The dummy outlasts the per-iteration budget (0.2s vs a 2s predict), so
    // the engine stops waiting at the budget; worker teardown may still take
    // longer. `retries: 0` makes the timeout terminal.
    let (server, base, repo) = start_with_warmup(
        "rust_warmup_timeout",
        "policies:\n  warmup:\n    enabled: true\n    timeout_secs: 0.2\n    retries: 0\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 1\n",
        "{\"predict_delay_ms\": 2000}\n",
    )
    .await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!(
            "{base}/v2/repository/models/rust_warmup_timeout/versions/1/load"
        ))
        .send()
        .await
        .expect("load request");
    assert!(
        !resp.status().is_success(),
        "warmup-timeout load must error, got {}",
        resp.status()
    );

    // The load RPC returns only after the version is Failed and its workers
    // are torn down, so readiness can be checked without a timed wait.
    let body: Value = client
        .get(format!("{base}/v2/models/rust_warmup_timeout/ready"))
        .send()
        .await
        .expect("readiness request")
        .json()
        .await
        .expect("readiness JSON");
    assert_eq!(body["ready"], json!(false), "{body}");

    // The failure reason must identify the timeout — distinct from a plain
    // backend error ("warmup inference returned error: ...").
    let entry = health_version_entry(&base, "rust_warmup_timeout").await;
    assert_eq!(entry["status"], json!("failed"), "{entry}");
    let reason = entry["last_failure"]
        .as_str()
        .expect("last_failure must be set: {entry}");
    assert!(
        reason.contains("timed out"),
        "last_failure must identify the warmup timeout: {entry}"
    );

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
#[serial]
async fn rust_worker_route_warmup_hits_route_without_touching_predict() {
    // Indent nested YAML explicitly: a `\<newline>` string continuation
    // flattens it into silently ignored top-level keys (see
    // rust_worker_runs_warmup_before_ready).
    let (server, base, _repo) = boot_with(
        "rust_route_warmup",
        "policies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 3\n        route: /echo/status\n",
    )
    .await;

    // A route-call warmup unit is a direct RouteCall to the pinned worker —
    // it must hit the route handler exactly `iterations` times and never
    // enter the inference pipeline.
    let state = predict_state(&base, "rust_route_warmup").await;
    assert_eq!(
        state["status_hits"],
        json!(3),
        "route warmup must call the route exactly `iterations` times: {state}"
    );
    assert_eq!(
        state["predicts"],
        json!(0),
        "route warmup must not touch the predict pipeline: {state}"
    );

    // Real inference after Ready serves normally and does not replay the
    // route warmup: the route counter holds, only `predict` advances.
    let (status, body) = infer_json(&base, "rust_route_warmup", json!({"input": 4})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["output"], json!(8));
    let state = predict_state(&base, "rust_route_warmup").await;
    assert_eq!(
        state["status_hits"],
        json!(3),
        "client inference must not call the warmed route: {state}"
    );
    assert_eq!(
        state["predicts"],
        json!(1),
        "one client inference adds exactly one predict: {state}"
    );

    drop(server);
}
