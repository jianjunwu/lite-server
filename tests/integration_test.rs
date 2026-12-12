// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

mod common;
#[path = "common/integration_harness.rs"]
mod integration_harness;
#[path = "common/integration_models.rs"]
mod integration_models;

use common::server_harness::{
    lite_server_bin, project_root, python_bin, RunningServer, ServerConfig, TestDir,
};
use integration_harness::{
    boot_core_server, boot_stream_server, kill_repo_worker, repo_worker_pid, send_signal,
    shared_readonly_server, uds_sse_post, unique_uds_path, wait_for_pid_gone,
    wait_for_repo_worker_pid,
};
use integration_models::{
    write_bidi_model, write_binary_submodel, write_core_models, write_h2_bidi_model, write_model,
    write_openai_compat_model, write_shutdown_stream_models, write_slow_decoupled_model,
    write_slow_model, write_slow_setup_model, write_slow_submodel, write_submodel,
    write_triton_binary_echo_model, write_triton_binary_split_model, KSERVE_E2E_HEAD,
    KSERVE_E2E_TAIL,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::time::sleep;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

const MODEL: &str = "test_model";
const ROUTE_MODEL: &str = "route_model";
const BATCH_MODEL: &str = "batch_model";
const DECOUPLED_MODEL: &str = "decoupled_model";
const POLICY_MODEL: &str = "policy_model";

/// Read-only shared server for callers that never load, unload, or mutate
/// server state. Every model-loading test boots its own port-0 server.
async fn shared_base() -> String {
    shared_readonly_server().await.http_url()
}

/// Poll until a model is ready. Returns false on timeout.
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

/// Load a model and wait until ready.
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

/// Unload a model.
async fn unload_model(base: &str, model: &str, version: &str) {
    let client = reqwest::Client::new();
    let _ = client
        .post(format!(
            "{}/v2/repository/models/{}/versions/{}/unload",
            base, model, version
        ))
        .send()
        .await;
}

/// Overall budget for observing a hot reload. Generous on purpose: the
/// watcher debounces events and a reload restarts the Python worker, whose
/// import time is unpredictable on loaded CI runners.
const HOT_RELOAD_DEADLINE: Duration = Duration::from_secs(120);

/// Upper bound for one inference probe inside the hot-reload poll.
const HOT_RELOAD_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Poll a hot-reload observable until inference returns `expected`, retrying
/// transport errors and non-200 responses until `budget` elapses.
///
/// Each probe is bounded by the time left in the budget. A request queued
/// behind a worker restart can otherwise block indefinitely (the model
/// request timeout is disabled by default), so one stalled response must not
/// be able to outlive the overall deadline. Returns the first matching body.
async fn poll_infer_output(
    client: &reqwest::Client,
    url: &str,
    expected: i64,
    budget: Duration,
) -> Option<Value> {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        // Headers and body are read under one timeout: a server that stalls
        // mid-response must not escape the probe bound either.
        let probe = async {
            let resp = client
                .post(url)
                .json(&json!({"input": 5}))
                .send()
                .await
                .ok()?;
            if resp.status() != 200 {
                return None;
            }
            resp.json::<Value>().await.ok()
        };
        match tokio::time::timeout(remaining.min(HOT_RELOAD_PROBE_TIMEOUT), probe).await {
            Ok(Some(body)) if body["output"].as_i64() == Some(expected) => return Some(body),
            _ => {}
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        sleep(remaining.min(Duration::from_millis(250))).await;
    }
}

/// A probe that never responds must not stretch the poll past its overall
/// budget: bounding each probe by the remaining budget is what keeps the
/// deadline meaningful. Without that bound the first probe waits out the full
/// per-probe timeout and this test fails on elapsed time (with no timeout at
/// all it hangs).
#[tokio::test]
async fn test_hot_reload_poll_is_bounded_by_budget() {
    // Accept connections but never read or answer, mimicking inference queued
    // behind a worker that is still restarting.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hang = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    let budget = Duration::from_millis(1500);
    let started = tokio::time::Instant::now();
    let result = poll_infer_output(
        &reqwest::Client::new(),
        &format!("http://{addr}/v2/models/test_model/infer"),
        15,
        budget,
    )
    .await;
    let elapsed = started.elapsed();
    hang.abort();

    assert!(result.is_none(), "a stalled probe cannot report an output");
    assert!(
        elapsed <= budget + Duration::from_secs(1),
        "poll outlived its budget: {elapsed:?} > {budget:?}"
    );
}

/// Connect a tonic channel to the server's announced TCP gRPC URL.
#[cfg(unix)]
async fn grpc_tcp_channel(grpc_url: &str) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(grpc_url.to_string())
        .expect("grpc endpoint")
        .connect()
        .await
        .expect("grpc connect")
}

/// Connect a tonic channel to a UDS path, retrying briefly until the server
/// has bound the socket (the HTTP port being up is a hint, not a guarantee).
#[cfg(unix)]
async fn uds_grpc_channel(sock_path: &Path) -> tonic::transport::Channel {
    use hyper_util::rt::TokioIo;
    use tower::service_fn;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let path = sock_path.to_path_buf();
        let endpoint = tonic::transport::Endpoint::try_from("http://localhost")
            .expect("static placeholder URI is valid");
        match endpoint
            .connect_with_connector(service_fn(move |_: http::Uri| {
                let path = path.clone();
                async move {
                    Ok::<_, std::io::Error>(TokioIo::new(
                        tokio::net::UnixStream::connect(&path).await?,
                    ))
                }
            }))
            .await
        {
            Ok(channel) => return channel,
            Err(_) if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_millis(200)).await;
                continue;
            }
            Err(e) => panic!(
                "failed to connect gRPC over UDS {}: {}",
                sock_path.display(),
                e
            ),
        }
    }
}

/// Assert a socket file's permission bits (lower 9) match `mode`.
#[cfg(unix)]
fn assert_socket_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    let meta = std::fs::metadata(path).unwrap_or_else(|e| panic!("stat {}: {}", path.display(), e));
    assert_eq!(
        meta.permissions().mode() & 0o777,
        mode,
        "socket {} perms mismatch",
        path.display()
    );
}
#[tokio::test]
async fn test_health_endpoint() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    let resp = client.get(format!("{}/health", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    // Structured JSON (no plain-text "ok" compat).
    let body: Value = resp.json().await.unwrap();
    assert!(body["status"].is_string());
    assert!(body["models"].is_array());
}

#[tokio::test]
async fn test_health_probes() {
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // livez: checks nothing, always 200
    let resp = client.get(format!("{}/livez", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "alive");

    // startupz: nothing Pending/Loading → 200
    let resp = client
        .get(format!("{}/startupz", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "started");

    load_model(&base, MODEL, "1").await;

    // readyz: a serving model exists → 200 and the model is listed
    let resp = client.get(format!("{}/readyz", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "ready");
    let models: Vec<&str> = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m.as_str())
        .collect();
    assert!(models.contains(&MODEL), "readyz models: {:?}", models);

    // /health: per-version status (snake_case serde) + loaded_at epoch secs,
    // grouped under the model.
    let resp = client.get(format!("{}/health", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "ready");
    let entry = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == MODEL)
        .and_then(|m| {
            m["versions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["version"] == "1")
        })
        .expect("test_model/1 must appear in /health");
    assert_eq!(entry["status"], "ready");
    assert!(
        entry["loaded_at"].as_u64().is_some(),
        "loaded_at must be epoch seconds: {:?}",
        entry
    );

    unload_model(&base, MODEL, "1").await;
}

/// With zero loaded models: readyz 503, startupz/livez still green,
/// /health reports not_ready with an empty model list.
#[tokio::test]
async fn test_readyz_503_when_no_models() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client.get(format!("{}/readyz", base)).send().await.unwrap();
    assert_eq!(resp.status(), 503);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "not_ready");

    let resp = client
        .get(format!("{}/startupz", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let resp = client.get(format!("{}/livez", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client.get(format!("{}/health", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "not_ready");
    assert_eq!(body["models"].as_array().unwrap().len(), 0);
}

/// Model-level health: field renamed model→name, workers carry `ejected`;
/// /v2/models status is snake_case serde rather than Debug formatting.
#[tokio::test]
async fn test_model_health_fields() {
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    load_model(&base, MODEL, "1").await;

    let resp = client
        .get(format!("{}/v2/models/{}/health", base, MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["name"], MODEL);
    assert!(body.get("model").is_none(), "field must be renamed to name");
    let workers = body["workers"].as_array().unwrap();
    assert!(!workers.is_empty());
    assert_eq!(workers[0]["ejected"], false);

    let resp = client
        .get(format!("{}/v2/models", base))
        .send()
        .await
        .unwrap();
    let body: Value = resp.json().await.unwrap();
    let entry = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == MODEL)
        .expect("test_model must appear in /v2/models");
    assert_eq!(entry["status"], "ready");

    unload_model(&base, MODEL, "1").await;
}

/// route_model declares @route.get("/livez"). The root probe lives at /livez,
/// so a model-namespace route with the same leaf does not shadow it and must
/// be served (probes removed from SYSTEM_ROUTE_LEAVES).
#[tokio::test]
async fn test_custom_route_probe_leaf_served() {
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    load_model(&base, ROUTE_MODEL, "1").await;

    let resp = client
        .get(format!("{}/v2/models/{}/livez", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        200,
        "probe leaf is not reserved in the model namespace"
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["alive"], true);

    unload_model(&base, ROUTE_MODEL, "1").await;
}

#[tokio::test]
async fn test_info_endpoint() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    let resp = client.get(format!("{}/info", base)).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["server"], "lite-server");
}

//
// Model lifecycle (sequential — each test loads/unloads test_model)
//

#[tokio::test]
async fn test_model_load_ready_infer_unload() {
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Load
    load_model(&base, MODEL, "1").await;

    // Ready check
    let resp = client
        .get(format!("{}/v2/models/{}/ready", base, MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ready"], true);

    // List models
    let resp = client
        .get(format!("{}/v2/models", base))
        .send()
        .await
        .unwrap();
    let body: Value = resp.json().await.unwrap();
    let models: Vec<&str> = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(models.contains(&MODEL), "model not in list: {:?}", models);

    // Infer
    let resp = client
        .post(format!("{}/v2/models/{}/infer", base, MODEL))
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 10);

    // Unload
    unload_model(&base, MODEL, "1").await;

    // Verify gone
    let resp = client
        .get(format!("{}/v2/models/{}/ready", base, MODEL))
        .send()
        .await
        .unwrap();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ready"], false);
}

/// A model with warmup enabled loads to Ready only after the
/// dummy inferences complete, then serves real traffic normally. A Ready
/// outcome under `warmup.enabled: true` is itself proof the warmup succeeded
/// — a failed dummy inference would have marked the version Failed.
#[tokio::test]
async fn test_warmup_enabled_model_loads_and_serves() {
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    load_model(&base, "warmup_model", "1").await;

    // Warmup completed → serving.
    let resp = client
        .get(format!("{}/v2/models/warmup_model/ready", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ready"], true);

    // Real traffic still works after warmup (input doubled).
    let resp = client
        .post(format!("{}/v2/models/warmup_model/infer", base))
        .json(&json!({"input": 7}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 14);

    unload_model(&base, "warmup_model", "1").await;
}

/// Warmup failure (missing dummy input file) marks the version
/// Failed with `last_failure`, never serving. The load returns an error and
/// the model stays not-ready.
#[tokio::test]
async fn test_warmup_failure_marks_version_failed() {
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    // pool_max_idle_per_host(0): the 5s never-ready wait below idles the
    // pooled connection right into the server's 5s h1 keepalive reap → the
    // next request can race the FIN and eat a RST. Dial fresh per request.
    // Any test reusing one client across a >=5s idle window needs this too.
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();

    // Load returns an error (WorkerCrashed) — do not use load_model (asserts 200).
    let resp = client
        .post(format!(
            "{}/v2/repository/models/warmup_fail_model/versions/1/load",
            base
        ))
        .send()
        .await
        .unwrap();
    assert!(
        !resp.status().is_success(),
        "warmup-failing load must error, got {}",
        resp.status()
    );

    // Give the load a moment to settle into Failed, then confirm it never
    // becomes Ready.
    assert!(
        !wait_model_ready(&base, "warmup_fail_model", 5).await,
        "warmup-failing model must never become ready"
    );

    // /health exposes the Failed state + last_failure reason.
    let resp = client.get(format!("{}/health", base)).send().await.unwrap();
    let body: Value = resp.json().await.unwrap();
    let entry = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "warmup_fail_model")
        .and_then(|m| {
            m["versions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["version"] == "1")
        })
        .expect("warmup_fail_model/1 must be registered (Failed) in /health");
    assert_eq!(entry["status"], "failed");
    let reason = entry["last_failure"]
        .as_str()
        .expect("last_failure must be set");
    assert!(
        reason.contains("does_not_exist.json") || reason.contains("dummy input"),
        "last_failure should mention the dummy input: {}",
        reason
    );

    // Clean up the Failed version (its workers were spawned before warmup).
    unload_model(&base, "warmup_fail_model", "1").await;
}

#[tokio::test]
async fn test_model_list_versions() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/v2/models/{}/versions", base, MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    let versions = body["versions"].as_array().unwrap();
    assert!(versions.iter().any(|v| v["version"] == "1"));
}

#[tokio::test]
async fn test_model_infer_versioned() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/{}/versions/1/infer", base, MODEL))
        .json(&json!({"input": 7}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 14);
}

//
// Custom routes (@route)
//

#[tokio::test]
async fn test_custom_route_status() {
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/v2/models/{}/status", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model_loaded"], true);
    assert_eq!(body["method"], "GET");
}

#[tokio::test]
async fn test_custom_route_path_params() {
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/v2/models/{}/pets/123", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["pet_id"], "123");
}

#[tokio::test]
async fn test_custom_route_post_body_and_method() {
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/{}/echo", base, ROUTE_MODEL))
        .json(&json!({"hello": "world"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["echo"], json!({"hello": "world"}));
    assert_eq!(body["method"], "POST");
}

#[tokio::test]
async fn test_custom_route_reserved_leaf_does_not_shadow_inference() {
    // route_model declares @route.post("/infer") — a reserved leaf. It is
    // skipped at ingest, so /infer must still run real inference, not the
    // custom handler.
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/{}/infer", base, ROUTE_MODEL))
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 10);
    assert!(
        body.get("shadowed").is_none(),
        "custom /infer must not shadow"
    );
}

#[tokio::test]
async fn test_custom_route_unknown_tail_404() {
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/v2/models/{}/no-such-route", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn test_custom_route_wrong_method_405() {
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // /status is GET-only → POST must return 405 (not 404).
    let resp = client
        .post(format!("{}/v2/models/{}/status", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 405);
}

#[tokio::test]
async fn test_custom_route_multi_version_isolation() {
    // v1 and v2 declare /status with different handlers. Versioned paths must
    // dispatch to each version's own handler (RouteTable keyed by version).
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    load_model(&base, ROUTE_MODEL, "1").await;
    load_model(&base, ROUTE_MODEL, "2").await;

    let resp = client
        .get(format!(
            "{}/v2/models/{}/versions/1/status",
            base, ROUTE_MODEL
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["version"], "v1");

    let resp = client
        .get(format!(
            "{}/v2/models/{}/versions/2/status",
            base, ROUTE_MODEL
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["version"], "v2");

    unload_model(&base, ROUTE_MODEL, "1").await;
    unload_model(&base, ROUTE_MODEL, "2").await;
}

#[tokio::test]
async fn test_custom_route_ctx_server_registry() {
    // ctx.server.registry.list_loaded() queries the hosting server live
    // (worker → loopback HTTP GET /v2/models).
    let server = boot_core_server(&[]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    load_model(&base, ROUTE_MODEL, "1").await;

    let resp = client
        .get(format!("{}/v2/models/{}/models", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    let names: Vec<&str> = body["loaded"]
        .as_array()
        .expect("loaded must be an array")
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(names.contains(&ROUTE_MODEL), "loaded={:?}", names);

    unload_model(&base, ROUTE_MODEL, "1").await;
}

#[tokio::test]
async fn test_custom_route_ctx_server_cross_model_infer() {
    // ctx.server.inference.infer() runs inference on a *different* model via
    // loopback HTTP POST /v2/models/:m/infer.
    let server = boot_core_server(&["test_model", "route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!(
            "{}/v2/models/{}/call_test_model",
            base, ROUTE_MODEL
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["test_model_out"]["output"], 14);
}

#[tokio::test]
async fn test_custom_route_ctx_server_self_infer_rejected() {
    // infer() back into the handler's own model+version must raise ValueError
    // (deadlock guard) → handler failure → structured 500.
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/{}/call_self", base, ROUTE_MODEL))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 500);
}

#[tokio::test]
async fn test_custom_route_streaming() {
    // StreamingResponse from a @route handler: the default media
    // type frames each chunk as one SSE event; other media types pass chunk
    // bytes through verbatim.
    let server = boot_core_server(&["route_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/v2/models/{}/ticks", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    let ticks_status = resp.status();
    let ticks_headers = resp.headers().clone();
    let body = resp.text().await.unwrap();
    assert_eq!(ticks_status, 200, "GET /ticks failed: {body}");
    assert_eq!(
        ticks_headers.get("content-type").unwrap(),
        "text/event-stream"
    );
    assert_eq!(ticks_headers.get("x-route").unwrap(), "ticks");
    assert_eq!(
        body,
        // orjson compact output (no spaces)
        "data: {\"n\":1}\n\ndata: {\"n\":2}\n\ndata: {\"n\":3}\n\n"
    );

    let resp = client
        .get(format!("{}/v2/models/{}/download", base, ROUTE_MODEL))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "application/octet-stream"
    );
    let body = resp.text().await.unwrap();
    assert_eq!(body, "chunk1-chunk2");
}

#[tokio::test]
async fn test_model_repository_index() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Load a model first so the index is non-empty

    let resp = client
        .post(format!("{}/v2/repository/index", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    // Response can be array or object with models key
    let models = body
        .as_array()
        .or_else(|| body["models"].as_array())
        .expect("expected array or {models: [...]}");
    assert!(!models.is_empty(), "repository index should not be empty");
}

//
// Batch aggregation: per-item status codes / headers must stay independent
//

#[tokio::test]
async fn test_batch_aggregation_per_item_status_and_headers() {
    let server = boot_core_server(&["batch_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Fire two concurrent requests — with max_batch_size=2 and
    // batch_timeout=0.1 they aggregate into ONE BatchRequest.
    let bad = client
        .post(format!("{}/v2/models/{}/infer", base, BATCH_MODEL))
        .json(&json!({"kind": "bad"}))
        .send();
    let ok = client
        .post(format!("{}/v2/models/{}/infer", base, BATCH_MODEL))
        .json(&json!({"kind": "ok"}))
        .send();
    let (bad_resp, ok_resp) = tokio::join!(bad, ok);
    let bad_resp = bad_resp.unwrap();
    let ok_resp = ok_resp.unwrap();

    // Per-item status codes travel independently: the bad item is a 400,
    // the ok item stays a 200 (both would have been 200 before the fix).
    assert_eq!(bad_resp.status(), 400);
    assert_eq!(ok_resp.status(), 200);

    // Per-item headers likewise: only the bad item carries X-Item.
    assert_eq!(bad_resp.headers().get("x-item").unwrap(), "bad");
    assert!(ok_resp.headers().get("x-item").is_none());

    // batch_size=2 proves the two requests really did aggregate into one
    // BatchRequest rather than two Single requests.
    let ok_body: Value = ok_resp.json().await.unwrap();
    assert_eq!(ok_body["batch_size"], 2);
    assert_eq!(ok_body["kind"], "ok");

    let bad_body: Value = bad_resp.json().await.unwrap();
    assert_eq!(bad_body["error"], "bad item");
}

//
// HTTP response compression
//

/// With `server.compression: true`: JSON responses are gzipped when the
/// client advertises `accept-encoding: gzip`; SSE streams are excluded
/// (compression would break per-event flush); WS upgrade is unaffected.
#[tokio::test]
async fn test_http_response_compression() {
    use futures::{SinkExt, StreamExt};
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .host("0.0.0.0")
        .extra_server_yaml("  compression: true\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    // no_gzip: reqwest must not transparently decompress — we inspect the raw
    // response headers/body.
    let client = reqwest::Client::builder().no_gzip().build().unwrap();

    // 1. JSON response is gzip-compressed when the client accepts it.
    let resp = client
        .get(format!("{}/health", base))
        .header("accept-encoding", "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("gzip"),
        "JSON response must be gzip-compressed"
    );
    let body = resp.bytes().await.unwrap();
    assert_eq!(&body[..2], &[0x1f, 0x8b], "body must be gzip-framed");

    // 2. SSE stream is excluded from compression and still delivers frames.
    let mut resp = client
        .post(format!("{}/v2/models/{}/events", base, MODEL))
        .header("accept-encoding", "gzip")
        .json(&json!({"input": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        content_type.contains("text/event-stream"),
        "expected SSE content-type, got: {}",
        content_type
    );
    assert!(
        resp.headers().get("content-encoding").is_none(),
        "SSE responses must not be compressed"
    );
    // The SSE stream outlives the test (server-side idle timeout ~300s), so
    // read only until the first data frame arrives, then drop the response.
    let mut body = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !body.contains("data:") && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), resp.chunk()).await {
            Ok(Ok(Some(bytes))) => body.push_str(&String::from_utf8_lossy(&bytes)),
            _ => break,
        }
    }
    assert!(
        body.contains("data:"),
        "SSE response should contain data frames: {}",
        body
    );

    // 3. WS handshake and streaming are unaffected.
    let ws_url = server.ws_url(&format!("/v2/models/{MODEL}/stream"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect failed");
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&json!({"input": 4})).unwrap(),
    ))
    .await
    .unwrap();
    let msg = ws.next().await.expect("WS must yield a message").unwrap();
    assert!(
        msg.is_text() || msg.is_binary(),
        "WS must deliver a data frame"
    );
    let _ = ws.close(None).await;

    unload_model(&base, MODEL, "1").await;
}

//
// gRPC Unix domain socket
//
//
// `grpc.host: unix:/path` makes the gRPC server bind a UDS instead of TCP.
// Verified end-to-end: a tonic client connects over the socket, an Infer RPC
// drives the worker, the grpc.health.v1 Health RPC answers, and the socket
// file carries the configured permission bits.

/// gRPC `grpc.host: unix:/path` drives Infer + Health over the socket, and the
/// default inference-socket permission is 0o666.
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_uds_infer_health_default_mode() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("core");
    let sock = unique_uds_path(&dir, "default");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .extra_grpc_yaml(format!("  host: unix:{}\n", sock.display()))
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let channel = uds_grpc_channel(&sock).await;

    // Health: overall service "" → SERVING once the model is ready.
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel.clone());
    let hresp = health
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("Health.check over UDS must succeed")
        .into_inner();
    assert_eq!(
        hresp.status,
        tonic_health::ServingStatus::Serving as i32,
        "overall health should be SERVING once a model is loaded"
    );

    // Infer: test_model doubles the input (21 -> 42).
    let mut infer = LiteServerClient::new(channel);
    let resp = infer
        .infer(InferRequest {
            model_name: MODEL.to_string(),
            version: "1".to_string(),
            data: br#"{"input":21}"#.to_vec().into(),
            headers: HashMap::new(),

            ..Default::default()
        })
        .await
        .expect("Infer over UDS must succeed")
        .into_inner();
    let body = String::from_utf8_lossy(&resp.data);
    assert!(
        body.contains("42"),
        "test_model doubles the input (21 -> 42); got: {}",
        body
    );

    // Default inference-socket permission.
    assert_socket_mode(&sock, 0o666);

    unload_model(&base, MODEL, "1").await;
    let _ = std::fs::remove_file(&sock);
}

/// A custom `grpc.socket_mode` is applied to the UDS (432 = 0o660).
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_uds_custom_socket_mode() {
    let dir = TestDir::with_label("core");
    let sock = unique_uds_path(&dir, "mode");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let _server = ServerConfig::new(&repo)
        .grpc(true)
        .extra_grpc_yaml(format!(
            "  host: unix:{}\n  socket_mode: 432\n",
            sock.display()
        ))
        .threads(2)
        .start_in(dir)
        .await;

    // Connecting + a Health round-trip proves the socket is live; no model is
    // loaded here, so the overall status is NOT_SERVING (we only require Ok).
    let channel = uds_grpc_channel(&sock).await;
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    health
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("Health.check over UDS must succeed");

    assert_socket_mode(&sock, 0o660); // 432 decimal = 0o660

    let _ = std::fs::remove_file(&sock);
}

//
// gRPC graceful shutdown
//

/// An in-flight gRPC Infer started before SIGTERM must complete (tonic
/// `serve_with_shutdown` drains in-flight RPCs), then the server self-exits.
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_graceful_shutdown_drains_inflight() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("slow");
    let repo = dir.join("repo");
    write_slow_model(&repo, 2, 1);
    let mut server = ServerConfig::new(&repo)
        .extra_server_yaml("  graceful_timeout: 10.0\n")
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "slow_model", "1").await;

    // Fire a gRPC Infer (2s predict), then SIGTERM mid-flight. The server must
    // drain the in-flight RPC so the client still gets 42.
    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let infer_handle = tokio::spawn(async move {
        let mut client = LiteServerClient::new(channel);
        client
            .infer(InferRequest {
                model_name: "slow_model".to_string(),
                version: "1".to_string(),
                data: br#"{"input":21}"#.to_vec().into(),
                headers: HashMap::new(),

                ..Default::default()
            })
            .await
    });
    sleep(Duration::from_millis(400)).await; // let predict start
    send_signal(&server, libc::SIGTERM);

    let got = tokio::time::timeout(Duration::from_secs(20), infer_handle)
        .await
        .expect("infer task did not finish");
    let resp = got
        .expect("infer task panicked")
        .expect("drained in-flight Infer must complete, not error")
        .into_inner();
    let body = String::from_utf8_lossy(&resp.data);
    assert!(
        body.contains("42"),
        "drained in-flight Infer must complete (21 -> 42); got: {}",
        body
    );

    let exited = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(20))
        .await
        .is_some();
    assert!(
        exited,
        "server must self-exit after draining in-flight gRPC"
    );
}

/// Timeout → abort (both HTTP + gRPC): when graceful_timeout(2s) <
/// RPC duration(30s), the drain window is exhausted and the server forces an abort — it exits
/// well before 30s instead of waiting for the slow RPC to finish.
#[cfg(unix)]
#[tokio::test]
async fn test_graceful_shutdown_aborts_inflight_after_timeout() {
    for use_grpc in [false, true] {
        let dir = TestDir::with_label("slow");
        let repo = dir.join("repo");
        write_slow_model(&repo, 30, 1);
        // End-to-end exit time = server abort (graceful_timeout=2s) + queue drain
        // fallback (unload_grace inherits server.timeout=5s) + worker SIGKILL escalation
        // (worker_kill_timeout) — narrow the model's kill timeout to 3s, so the whole run is ≪ 30s.
        let model_cfg = repo.join("slow_model/1/config.yaml");
        let mut cfg_text = std::fs::read_to_string(&model_cfg).unwrap();
        cfg_text.push_str("worker_kill_timeout: 3\n");
        std::fs::write(&model_cfg, cfg_text).unwrap();
        let mut server = ServerConfig::new(&repo)
            .timeout(5.0)
            .extra_server_yaml("  graceful_timeout: 2.0\n  shutdown_stream_grace_ms: 0\n")
            .grpc(true)
            .threads(2)
            .start_in(dir)
            .await;
        let base = server.http_url();
        load_model(&base, "slow_model", "1").await;

        // A 30s slow inference is in flight (the result does not matter — after abort it must fail/be cut).
        let inflight = if use_grpc {
            let channel = grpc_tcp_channel(&server.grpc_url()).await;
            tokio::spawn(async move {
                use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
                use lite_server::proto::liteserver::InferRequest;
                use std::collections::HashMap;
                let mut client = LiteServerClient::new(channel);
                let _ = client
                    .infer(InferRequest {
                        model_name: "slow_model".to_string(),
                        version: "1".to_string(),
                        data: br#"{"input":1}"#.to_vec().into(),
                        headers: HashMap::new(),
                        ..Default::default()
                    })
                    .await;
            })
        } else {
            let url = format!("{}/v2/models/slow_model/infer", base);
            tokio::spawn(async move {
                let _ = reqwest::Client::new()
                    .post(url)
                    .body(r#"{"input":1}"#)
                    .send()
                    .await;
            })
        };
        sleep(Duration::from_secs(1)).await; // the RPC is already executing inside the worker

        let sigterm_at = std::time::Instant::now();
        send_signal(&server, libc::SIGTERM);
        let exited = server
            .guard_mut()
            .wait_for_exit(Duration::from_secs(15))
            .await
            .is_some();
        let elapsed = sigterm_at.elapsed();
        let _ = inflight.await;
        assert!(
            exited,
            "{}: graceful_timeout=2s 时 server 必须 abort 退出(30s 慢 RPC 在途)",
            if use_grpc { "gRPC" } else { "HTTP" }
        );
        assert!(
            elapsed < Duration::from_secs(15),
            "{}: abort 须远早于 30s RPC 完成点退出,实际 {elapsed:?}",
            if use_grpc { "gRPC" } else { "HTTP" }
        );
    }
}

/// Once SIGTERM starts graceful shutdown, the gRPC server stops accepting NEW
/// RPCs (tonic `serve_with_shutdown` sends GOAWAY / stops the listener): an
/// in-flight Infer still drains to completion, but a NEW Infer fired after the
/// signal is rejected. (A request that outlives its own per-request deadline or
/// the worker unload-grace is cut separately — not asserted here, where timing
/// against those coupled timeouts is racy.)
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_shutdown_rejects_new_rpcs() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("slow");
    let repo = dir.join("repo");
    write_slow_model(&repo, 5, 1); // keeps the server in drain mode
    let mut server = ServerConfig::new(&repo)
        .timeout(30.0)
        .extra_server_yaml("  graceful_timeout: 12.0\n")
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "slow_model", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    // In-flight Infer #1 (5s predict) keeps the server in drain mode.
    let chan1 = channel.clone();
    let infer1 = tokio::spawn(async move {
        let mut client = LiteServerClient::new(chan1);
        client
            .infer(InferRequest {
                model_name: "slow_model".to_string(),
                version: "1".to_string(),
                data: br#"{"input":21}"#.to_vec().into(),
                headers: HashMap::new(),

                ..Default::default()
            })
            .await
    });
    sleep(Duration::from_millis(400)).await; // let predict start
    send_signal(&server, libc::SIGTERM);
    sleep(Duration::from_millis(2500)).await; // drain mode + GOAWAY propagated

    // NEW Infer #2 after the signal must be rejected (no new streams accepted).
    let mut client2 = LiteServerClient::new(channel);
    let infer2 = tokio::time::timeout(
        Duration::from_secs(6),
        client2.infer(InferRequest {
            model_name: "slow_model".to_string(),
            version: "1".to_string(),
            data: br#"{"input":99}"#.to_vec().into(),
            headers: HashMap::new(),

            ..Default::default()
        }),
    )
    .await;
    if let Ok(Ok(_)) = infer2 {
        panic!("new gRPC RPC after SIGTERM must be rejected, got Ok")
    }
    // Err or timeout — both mean rejected / not served

    // In-flight Infer #1 still drains to completion.
    let resp = tokio::time::timeout(Duration::from_secs(20), infer1)
        .await
        .expect("infer1 did not finish")
        .expect("infer1 panicked")
        .expect("in-flight Infer must drain, not error")
        .into_inner();
    assert!(
        String::from_utf8_lossy(&resp.data).contains("42"),
        "drained in-flight Infer must complete (21 -> 42)"
    );

    let exited = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(20))
        .await
        .is_some();
    assert!(exited, "server must self-exit after drain");
}

/// Once SIGTERM arrives, /readyz stops returning 200 within a short
/// window — either 503 (draining flag, on a keep-alive connection) or
/// connection-refused (listener stopped) — so the LB drains it.
#[cfg(unix)]
#[tokio::test]
async fn test_shutdown_health_goes_unavailable() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let mut server = ServerConfig::new(&repo)
        .extra_server_yaml("  graceful_timeout: 8.0\n")
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let client = reqwest::Client::new();
    assert_eq!(
        client
            .get(format!("{}/readyz", base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    send_signal(&server, libc::SIGTERM);

    // readyz must stop returning 200 within the drain window — 503 (draining
    // flag) or connection-refused (listener stopped) both count as drained from the LB.
    let mut unavailable = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < deadline {
        match client.get(format!("{}/readyz", base)).send().await {
            Ok(r) if r.status() == 200 => {}
            _ => {
                unavailable = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(unavailable, "readyz must become unavailable after SIGTERM");

    let exited = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(15))
        .await
        .is_some();
    assert!(exited, "server must self-exit after drain");
}

//
// SSE streaming
//

#[tokio::test]
async fn test_sse_streaming() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // SSE endpoint expects POST with streaming response
    let resp = client
        .post(format!("{}/v2/models/{}/events", base, MODEL))
        .json(&json!({"input": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        content_type.contains("text/event-stream"),
        "expected SSE content-type, got: {}",
        content_type
    );

    // Bound the drain: the SSE response must terminate (close the body) once
    // the worker sends [DONE]. If the server keeps the stream open (cleanup
    // blocking response closure), this fails the test fast instead of hanging
    // the whole suite and orphaning the shared server.
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE response body did not close within 15s")
        .unwrap();
    // SSE format: "data: {...}\n\n"
    assert!(
        body.contains("data:"),
        "SSE response should contain data frames: {}",
        body
    );
}

//
// SSE decoupled streaming
//

#[tokio::test]
async fn test_http_sse_decoupled_pushes_chunks_then_done() {
    let server = boot_core_server(&["decoupled_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // POST to the decoupled SSE endpoint. decoupled_model with input=3
    // pushes 3 chunks ({"index": 0..2}) then [DONE].
    let resp = client
        .post(format!("{}/v2/models/{}/decoupled", base, DECOUPLED_MODEL))
        .json(&json!({"input": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        content_type.contains("text/event-stream"),
        "expected SSE content-type, got: {}",
        content_type
    );

    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE decoupled response body did not close within 15s")
        .unwrap();

    // Parse SSE lines: "data: <json>\n\n". Each chunk is a "data:" line.
    let data_lines: Vec<&str> = body.lines().filter(|l| l.starts_with("data: ")).collect();
    // 3 data chunks + [DONE] = 4 data lines
    assert_eq!(
        data_lines.len(),
        4,
        "expected 4 data lines (3 chunks + [DONE]); got body: {body}"
    );

    // First 3 are chunks with ordered indices.
    for (i, line) in data_lines.iter().take(3).enumerate() {
        let json_str = line.strip_prefix("data: ").unwrap();
        let v: Value = serde_json::from_str(json_str).expect("chunk data is JSON");
        assert_eq!(v["index"], i, "chunks must arrive in order");
    }
    // Last line is [DONE].
    assert_eq!(
        data_lines[3], "data: [DONE]",
        "terminal event must be [DONE]; got: {}",
        data_lines[3]
    );
}

//
// WebSocket streaming
//

#[tokio::test]
async fn test_websocket_streaming() {
    use futures::SinkExt;
    use futures::StreamExt;
    use tokio_tungstenite::connect_async;

    let server = boot_core_server(&["test_model"]).await;

    let ws_url = server.ws_url(&format!("/v2/models/{MODEL}/stream"));
    let (mut ws, _) = connect_async(&ws_url).await.expect("WS connect failed");

    // Send inference request as text (JSON)
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&json!({"input": 4})).unwrap(),
    ))
    .await
    .expect("WS send failed");

    // Collect messages until done or timeout
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got_response = false;

    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(msg))) => match msg {
                tokio_tungstenite::tungstenite::Message::Text(text) => {
                    let body: Value = serde_json::from_str(&text).unwrap_or(json!({}));
                    if body.get("done").is_some() || body.get("error").is_some() {
                        got_response = true;
                        break;
                    }
                    if body.get("output").is_some() {
                        got_response = true;
                    }
                }
                tokio_tungstenite::tungstenite::Message::Binary(_) => {
                    got_response = true;
                }
                _ => {}
            },
            _ => break,
        }
    }

    assert!(got_response, "WS did not receive a response");
    let _ = ws.close(None).await;
}

/// WS decoupled streaming: first Text frame payload → worker pushes N
/// Binary chunks + {"done":true} (model-driven lifetime).
#[tokio::test]
async fn test_http_ws_decoupled_pushes_chunks_then_done() {
    use futures::SinkExt;
    use futures::StreamExt;
    use tokio_tungstenite::connect_async;

    let server = boot_core_server(&["decoupled_model"]).await;

    let ws_url = server.ws_url(&format!("/v2/models/{DECOUPLED_MODEL}/decoupled-stream"));
    let (mut ws, _) = connect_async(&ws_url).await.expect("WS connect failed");

    // First frame = request payload (input=3 → worker pushes 3 chunks).
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&json!({"input": 3})).unwrap(),
    ))
    .await
    .expect("WS send failed");

    // Collect messages until the server closes the socket after Done.
    let mut msgs: Vec<String> = Vec::new();
    while let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_secs(10), ws.next()).await {
        match msg {
            tokio_tungstenite::tungstenite::Message::Binary(b) => {
                msgs.push(format!("bin:{}", String::from_utf8_lossy(&b)));
            }
            tokio_tungstenite::tungstenite::Message::Text(t) => {
                msgs.push(format!("txt:{}", t));
            }
            _ => {}
        }
    }

    // 3 Binary chunks + terminal {"done":true}
    assert_eq!(msgs.len(), 4, "expected 4 messages; got: {msgs:?}");
    for i in 0..3 {
        assert!(
            msgs[i].starts_with("bin:"),
            "message {i} must be Binary chunk; got: {msgs:?}"
        );
        let json_str = &msgs[i][4..]; // strip "bin:" prefix
        let v: Value = serde_json::from_str(json_str).expect("chunk data is JSON");
        assert_eq!(v["index"], i, "chunks must arrive in order");
    }
    assert_eq!(
        msgs[3], "txt:{\"done\":true}",
        "terminal frame must be Done"
    );
}

/// WS bidi: client sends first Text frame + 2 Binary frames; the bidi reader
/// forwards them to the worker as chunks, and the stream completes normally.
#[tokio::test]
async fn test_ws_bidi_binary_forwarding() {
    use futures::SinkExt;
    use futures::StreamExt;
    use tokio_tungstenite::connect_async;

    let server = boot_core_server(&["test_model"]).await;

    let ws_url = server.ws_url(&format!("/v2/models/{MODEL}/stream"));
    let (mut ws, _) = connect_async(&ws_url).await.expect("WS connect failed");

    // First frame: JSON payload (legacy).
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&json!({"input": 1})).unwrap(),
    ))
    .await
    .expect("WS send first frame failed");

    // Two additional Binary frames (bidi).
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(vec![
        1, 2, 3,
    ]))
    .await
    .expect("WS send binary 1 failed");
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(vec![
        4, 5, 6,
    ]))
    .await
    .expect("WS send binary 2 failed");

    // Collect messages until done/error or timeout.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got_terminal = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(msg))) => {
                if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                    let body: Value = serde_json::from_str(&text).unwrap_or(json!({}));
                    if body.get("done").is_some() || body.get("error").is_some() {
                        got_terminal = true;
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    assert!(
        got_terminal,
        "WS bidi: expected terminal frame after binary chunks"
    );
    let _ = ws.close(None).await;
}

/// WS bidi: app-level `{"type":"close"}` gracefully ends the input side;
/// the output side continues and the terminal Done frame still arrives.
#[tokio::test]
async fn test_ws_bidi_app_level_close() {
    use futures::SinkExt;
    use futures::StreamExt;
    use tokio_tungstenite::connect_async;

    let server = boot_core_server(&["test_model"]).await;

    let ws_url = server.ws_url(&format!("/v2/models/{MODEL}/stream"));
    let (mut ws, _) = connect_async(&ws_url).await.expect("WS connect failed");

    // First frame: JSON payload.
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&json!({"input": 2})).unwrap(),
    ))
    .await
    .expect("WS send first frame failed");

    // App-level close frame.
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        r#"{"type":"close"}"#.to_string(),
    ))
    .await
    .expect("WS send close frame failed");

    // Collect messages until done/error or timeout.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got_terminal = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(msg))) => {
                if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                    let body: Value = serde_json::from_str(&text).unwrap_or(json!({}));
                    if body.get("done").is_some() || body.get("error").is_some() {
                        got_terminal = true;
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    assert!(
        got_terminal,
        "WS bidi close: expected terminal frame after app-level close"
    );
    let _ = ws.close(None).await;
}

/// WS bidi: an unknown Text control frame after the first frame triggers a
/// protocol error — the server sends `{"error":"unknown control frame"}` and
/// closes the connection.
#[tokio::test]
async fn test_ws_bidi_unknown_control_frame() {
    use futures::SinkExt;
    use futures::StreamExt;
    use tokio_tungstenite::connect_async;

    let server = boot_core_server(&["test_model"]).await;

    let ws_url = server.ws_url(&format!("/v2/models/{MODEL}/stream"));
    let (mut ws, _) = connect_async(&ws_url).await.expect("WS connect failed");

    // First frame: JSON payload.
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&json!({"input": 3})).unwrap(),
    ))
    .await
    .expect("WS send first frame failed");

    // Unknown control frame.
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        r#"{"type":"unknown_cmd"}"#.to_string(),
    ))
    .await
    .expect("WS send unknown frame failed");

    // Collect until error or timeout.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got_error = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(msg))) => {
                if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                    let body: Value = serde_json::from_str(&text).unwrap_or(json!({}));
                    if body.get("error").is_some() {
                        got_error = true;
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    assert!(
        got_error,
        "WS bidi: expected error frame after unknown control frame"
    );
    let _ = ws.close(None).await;
}

//
// Tensor-bytes consistency: WS first-frame dispatch
//

/// Connect a WS client, optionally setting Content-Type on the upgrade
/// request (non-browser clients can; browsers cannot — which is why the
/// frame type is the dispatch signal).
#[cfg(unix)]
async fn ws_connect_with_ct(
    url: &str,
    ct: Option<&str>,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = url.into_client_request().expect("WS request build failed");
    if let Some(ct) = ct {
        req.headers_mut()
            .insert("content-type", ct.parse().unwrap());
    }
    let (ws, _) = tokio_tungstenite::connect_async(req)
        .await
        .expect("WS connect failed");
    ws
}

/// Send a Binary first frame and read the probe model's report back as JSON.
/// Bidi (`/stream`) reports in a Text frame; decoupled (`/decoupled-stream`)
/// reports in a Binary chunk — accept either.
#[cfg(unix)]
async fn ws_binary_first_frame_probe(ws_url: &str, ct: Option<&str>) -> Value {
    use futures::{SinkExt, StreamExt};
    let mut ws = ws_connect_with_ct(ws_url, ct).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(
        b"\x00\x01\x02".to_vec(),
    ))
    .await
    .expect("WS send Binary first frame failed");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("timed out waiting for probe report")
            .expect("WS closed before probe report")
            .expect("WS error before probe report");
        let text = match msg {
            tokio_tungstenite::tungstenite::Message::Text(t) => t,
            tokio_tungstenite::tungstenite::Message::Binary(b) => {
                String::from_utf8_lossy(&b).to_string()
            }
            _ => continue,
        };
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            if v.get("kind").is_some() {
                let _ = ws.close(None).await;
                return v;
            }
        }
    }
}

/// Regression: a Text first frame that is not valid JSON is
/// rejected with {"error":"invalid JSON"} then close — the legacy path is
/// byte-identical to 0.8.2.
#[tokio::test]
async fn test_ws_first_frame_text_invalid_json_rejected() {
    use futures::{SinkExt, StreamExt};
    let server = boot_core_server(&["ws_probe_model"]).await;

    let ws_url = server.ws_url("/v2/models/ws_probe_model/stream");
    let mut ws = ws_connect_with_ct(&ws_url, None).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        "this is not json".to_string(),
    ))
    .await
    .expect("WS send failed");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got_error = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                let body: Value = serde_json::from_str(&text).unwrap_or(json!({}));
                if body.get("error").is_some() {
                    // Early rejects send the
                    // contractual {error:{code,message}} — the malformed-JSON
                    // first frame maps to parse_error.
                    assert_eq!(
                        body["error"]["code"], "parse_error",
                        "Text first frame invalid JSON must reject with the contractual error object"
                    );
                    got_error = true;
                    break;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }
    assert!(got_error, "expected invalid-JSON error frame");
    let _ = ws.close(None).await;
}

/// Binary first frame + missing upgrade CT → raw bytes to the
/// worker with content-type injected as application/octet-stream.
#[tokio::test]
async fn test_ws_first_frame_binary_missing_ct_injected() {
    let server = boot_core_server(&["ws_probe_model"]).await;

    let ws_url = server.ws_url("/v2/models/ws_probe_model/stream");
    let v = ws_binary_first_frame_probe(&ws_url, None).await;
    assert_eq!(v["kind"], "bytes", "Binary first frame must dispatch raw");
    assert_eq!(v["len"], 3, "all 3 bytes must arrive");
    assert_eq!(
        v["ct"], "application/octet-stream",
        "missing CT must be injected as octet-stream"
    );
}

/// Binary first frame + non-JSON CT → CT preserved as payload
/// metadata for the model.
#[tokio::test]
async fn test_ws_first_frame_binary_non_json_ct_preserved() {
    let server = boot_core_server(&["ws_probe_model"]).await;

    let ws_url = server.ws_url("/v2/models/ws_probe_model/stream");
    let v = ws_binary_first_frame_probe(&ws_url, Some("image/png")).await;
    assert_eq!(v["kind"], "bytes");
    assert_eq!(
        v["ct"], "image/png",
        "non-JSON CT must pass through to the worker"
    );
}

/// Pin: Binary first frame + JSON CT is contradictory —
/// frame type wins and the CT is rewritten to octet-stream (0.8.2 parsed
/// such frames as JSON; this is the documented behavior change).
#[tokio::test]
async fn test_ws_first_frame_binary_json_ct_rewritten() {
    let server = boot_core_server(&["ws_probe_model"]).await;

    let ws_url = server.ws_url("/v2/models/ws_probe_model/stream");
    // Binary frame carrying non-UTF8 bytes + a JSON upgrade CT: 0.8.2 lossy-
    // decoded and rejected it; now the frame type wins and it stays raw.
    let v = ws_binary_first_frame_probe(&ws_url, Some("application/json")).await;
    assert_eq!(v["kind"], "bytes", "frame type must win over a JSON CT");
    assert_eq!(
        v["ct"], "application/octet-stream",
        "JSON CT must be rewritten to octet-stream"
    );
}

/// Decoupled WS shares handle_ws_stream — the missing-CT injection
/// must behave identically on /decoupled-stream.
#[tokio::test]
async fn test_ws_decoupled_first_frame_binary_missing_ct_injected() {
    let server = boot_core_server(&["ws_probe_model"]).await;

    let ws_url = server.ws_url("/v2/models/ws_probe_model/decoupled-stream");
    let v = ws_binary_first_frame_probe(&ws_url, None).await;
    assert_eq!(
        v["kind"], "bytes",
        "decoupled: Binary first frame must dispatch raw"
    );
    assert_eq!(v["len"], 3);
    assert_eq!(v["ct"], "application/octet-stream");
}

/// Decoupled WS — JSON CT rewrite parity with /stream.
#[tokio::test]
async fn test_ws_decoupled_first_frame_binary_json_ct_rewritten() {
    let server = boot_core_server(&["ws_probe_model"]).await;

    let ws_url = server.ws_url("/v2/models/ws_probe_model/decoupled-stream");
    let v = ws_binary_first_frame_probe(&ws_url, Some("application/json")).await;
    assert_eq!(v["kind"], "bytes");
    assert_eq!(v["ct"], "application/octet-stream");
}

//
// Metrics
//

#[tokio::test]
async fn test_metrics_endpoint() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;

    let client = reqwest::Client::new();

    // Load a model so metrics have content
    load_model(&server.http_url(), "test_model", "1").await;

    let resp = client
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("liteserver"), "metrics body: {}", body);

    drop(server);
}

//
// API Response Standardization — error body + observability headers
//

#[tokio::test]
async fn test_error_response_format() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    // POST to a nonexistent model — should get structured error
    let resp = client
        .post(format!("{}/v2/models/nonexistent_model/infer", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 404);

    // Verify response headers
    assert!(
        resp.headers().get("x-request-id").is_some(),
        "x-request-id must be present on error responses"
    );
    assert!(
        resp.headers().get("x-processing-time-ms").is_some(),
        "x-processing-time-ms must be present on error responses"
    );

    // Verify error body: type, message, code, param
    let body: Value = resp.json().await.unwrap();
    let err = &body["error"];
    assert!(err.is_object(), "error should be an object, got: {:?}", err);
    assert_eq!(err["type"], "not_found_error");
    assert!(!err["message"].as_str().unwrap().is_empty());
    assert_eq!(err["code"], "model_not_found");
    assert!(
        err["param"].is_null(),
        "param should be null but was {}",
        err["param"]
    );
}

#[tokio::test]
async fn test_observability_headers_on_success() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    let resp = client.get(format!("{}/health", base)).send().await.unwrap();

    assert_eq!(resp.status(), 200);
    assert!(
        resp.headers().get("x-request-id").is_some(),
        "x-request-id must be present on success responses"
    );
    assert!(
        resp.headers().get("x-processing-time-ms").is_some(),
        "x-processing-time-ms must be present on success responses"
    );
    // x-processing-time-ms should be a non-negative integer
    let ms = resp
        .headers()
        .get("x-processing-time-ms")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        ms.parse::<u64>().is_ok(),
        "x-processing-time-ms should be a u64, got: {}",
        ms
    );
}

#[tokio::test]
async fn test_x_client_request_id_propagation() {
    let base = shared_base().await;
    let client = reqwest::Client::new();
    let trace_id = "integration-test-001";

    let resp = client
        .get(format!("{}/health", base))
        .header("x-client-request-id", trace_id)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-request-id")
            .unwrap()
            .to_str()
            .unwrap(),
        trace_id,
        "x-request-id should echo x-client-request-id"
    );
}

#[tokio::test]
async fn test_infer_error_response_has_code_and_param() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Load model first so the model route is active

    // test_model raises BadRequestError(code="invalid_input", param="input")
    // for null input — verifies the full Python → Rust → client chain.
    let resp = client
        .post(format!("{}/v2/models/{}/infer", base, MODEL))
        .json(&json!({"input": null}))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 400);
    assert!(
        resp.headers().get("x-request-id").is_some(),
        "x-request-id must be present"
    );
    assert!(
        resp.headers().get("x-processing-time-ms").is_some(),
        "x-processing-time-ms must be present"
    );

    let body: Value = resp.json().await.unwrap();
    let err = &body["error"];
    assert_eq!(err["type"], "invalid_request_error");
    assert_eq!(err["message"], "input must not be null");
    assert_eq!(err["code"], "invalid_input");
    assert_eq!(err["param"], "input");
}

#[tokio::test]
async fn test_unknown_route_standardized_404() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/no-such-route", base))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 404);
    assert!(resp.headers().get("x-request-id").is_some());
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "not_found_error");
    assert_eq!(body["error"]["code"], "route_not_found");
    assert!(body["error"]["param"].is_null());
}

#[tokio::test]
async fn test_method_not_allowed_standardized_405() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    // /health only supports GET
    let resp = client
        .post(format!("{}/health", base))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 405);
    assert!(resp.headers().get("x-request-id").is_some());
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "method_not_allowed");
    assert_eq!(body["error"]["code"], "method_not_allowed");
    assert!(body["error"]["param"].is_null());
}

#[tokio::test]
async fn test_malformed_json_standardized_400() {
    let base = shared_base().await;
    let client = reqwest::Client::new();

    // Route exists; the ApiJson extractor rejects before any model lookup.
    let resp = client
        .post(format!("{}/v2/models/any_model/infer", base))
        .header("content-type", "application/json")
        .body("{not valid json")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 400);
    assert!(resp.headers().get("x-request-id").is_some());
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_request_body");
    assert!(body["error"]["param"].is_null());
}

//
// SSE streaming must carry CORS headers — covers
//

#[tokio::test]
async fn test_sse_rate_limit_returns_429() {
    // Dedicated server: the rate-limit bucket is shared across tests on the
    // shared server (key model:/predict, burst=3), so a fresh process gives a
    // deterministic starting bucket.
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    load_model(&base, POLICY_MODEL, "1").await;

    // policy_model: RateLimit(rpm=3, burst=3). First 3 SSE requests allowed,
    // 4th rejected with 429 + sane Retry-After.
    for i in 0..3 {
        let resp = client
            .post(format!("{}/v2/models/{}/events", base, POLICY_MODEL))
            .json(&json!({"input": i}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "SSE request {} should be allowed", i);
    }
    let resp = client
        .post(format!("{}/v2/models/{}/events", base, POLICY_MODEL))
        .json(&json!({"input": 9}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 429);
    let retry = resp
        .headers()
        .get("retry-after")
        .expect("429 must carry Retry-After");
    let secs: u64 = retry.to_str().unwrap().parse().unwrap();
    assert!(
        (1..=60).contains(&secs),
        "Retry-After {} out of sane range",
        secs
    );

    // _server guard kills the process group on drop (incl. panic path).
}

//
// SSE streaming must carry CORS headers — covers
//

#[tokio::test]
async fn test_sse_response_carries_cors_headers() {
    let server = boot_core_server(&["policy_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // SSE success path must carry CORS headers (cors_middleware attaches ACAO
    // when the request Origin is allowed, including the stream-start response).
    let resp = client
        .post(format!("{}/v2/models/{}/events", base, POLICY_MODEL))
        .header("origin", "https://app.example.com")
        .json(&json!({"input": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("access-control-allow-origin")
            .unwrap()
            .to_str()
            .unwrap(),
        "https://app.example.com"
    );
    // Drain the SSE body — must terminate after [DONE]; bounded so a regression
    // (stream kept open) fails the test instead of hanging the suite.
    let _ = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE response body did not close within 15s")
        .unwrap();
}

//
// OPTIONS preflight (CORS) on inference routes — covers
//

#[tokio::test]
async fn test_inference_options_preflight_all_routes() {
    let server = boot_core_server(&["policy_model", "test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // policy_model declares Cors(allow_origins=["https://app.example.com"]).

    // All four inference routes (incl. the two versioned ones) must answer
    // a CORS preflight (OPTIONS + Origin + ACRM) with 204 + ACAO. Preflight
    // handling moved into cors_middleware (short-circuits before routing).
    let routes = [
        format!("/v2/models/{}/infer", POLICY_MODEL),
        format!("/v2/models/{}/versions/1/infer", POLICY_MODEL),
        format!("/v2/models/{}/events", POLICY_MODEL),
        format!("/v2/models/{}/versions/1/events", POLICY_MODEL),
    ];
    for path in &routes {
        let resp = client
            .request(reqwest::Method::OPTIONS, format!("{}{}", base, path))
            .header("origin", "https://app.example.com")
            .header("access-control-request-method", "POST")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            204,
            "preflight {} should be 204, got {}",
            path,
            resp.status()
        );
        let acao = resp
            .headers()
            .get("access-control-allow-origin")
            .unwrap_or_else(|| panic!("ACAO missing on preflight {}", path));
        assert_eq!(acao.to_str().unwrap(), "https://app.example.com");
    }

    // A model WITHOUT a Cors declaration answers OPTIONS with 405.
    let resp = client
        .request(
            reqwest::Method::OPTIONS,
            format!("{}/v2/models/{}/infer", base, MODEL),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 405);
}

//
// Inference CORS on success + rate-limit error — covers
//

#[tokio::test]
async fn test_infer_cors_success_and_rate_limit_error() {
    // Dedicated server: policy_model's rate-limit bucket (burst=3) is shared
    // across tests on the shared server, so a fresh process gives a clean bucket.
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    load_model(&base, POLICY_MODEL, "1").await;

    // Success: 200 + ACAO (cors_middleware attaches ACAO for an allowed Origin
    // on unary infer too).
    let resp = client
        .post(format!("{}/v2/models/{}/infer", base, POLICY_MODEL))
        .header("origin", "https://app.example.com")
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("access-control-allow-origin")
            .unwrap()
            .to_str()
            .unwrap(),
        "https://app.example.com"
    );
    assert_eq!(resp.json::<Value>().await.unwrap()["output"], 10);

    // 2nd + 3rd requests stay within burst=3.
    for _ in 0..2 {
        let resp = client
            .post(format!("{}/v2/models/{}/infer", base, POLICY_MODEL))
            .json(&json!({"input": 1}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // 4th: rate-limited → 429 + Retry-After. The error response must still
    // carry ACAO (cors_middleware attaches it on the response regardless of
    // downstream status), and Retry-After must be a sane 1..=60 seconds
    // (Rust defense against rpm<=0 → u64::MAX).
    let resp = client
        .post(format!("{}/v2/models/{}/infer", base, POLICY_MODEL))
        .header("origin", "https://app.example.com")
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 429);
    let retry = resp
        .headers()
        .get("retry-after")
        .expect("429 must carry Retry-After");
    let secs: u64 = retry.to_str().unwrap().parse().unwrap();
    assert!(
        (1..=60).contains(&secs),
        "Retry-After {} out of range",
        secs
    );
    assert_eq!(
        resp.headers()
            .get("access-control-allow-origin")
            .unwrap()
            .to_str()
            .unwrap(),
        "https://app.example.com"
    );
}

//
// Hot reload (separate server with temp dir)
//

#[tokio::test]
async fn test_hot_reload() {
    let original = r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#;

    let dir = TestDir::with_label("hotreload");
    let repo_dst = dir.join("repo");
    write_core_models(&repo_dst);

    // Enable hot reload in config
    let config_yaml = repo_dst.join("test_model/1/config.yaml");
    // The debounce window is a server tunable (default 2.5s); a model-level
    // key would be ignored, so leave it at the default and let the poll budget
    // absorb the debounce plus the worker restart.
    tokio::fs::write(&config_yaml, "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\nhot_reload: true\n").await.unwrap();

    let model_py = repo_dst.join("test_model/1/model.py");
    tokio::fs::write(&model_py, original).await.unwrap();
    let server = ServerConfig::new(&repo_dst).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Load and verify initial behavior (x * 2)
    load_model(&base, "test_model", "1").await;
    let resp = client
        .post(format!("{}/v2/models/test_model/infer", base))
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 10);

    // Modify the model (x * 2 → x * 3)
    let modified = original.replace("x * 2", "x * 3");
    // Keep mtime and size unchanged: a restarted worker must not reuse stale
    // bytecode for a rapid same-length source edit.
    common::server_harness::write_preserving_mtime(&model_py, &modified);

    // Poll until hot reload picks up the change. The deadline is generous and
    // each probe is bounded, so a slow reload (watcher debounce + worker
    // restart) on a loaded macOS runner cannot turn into a hang.
    let infer_url = format!("{}/v2/models/test_model/infer", base);
    let reloaded = poll_infer_output(&client, &infer_url, 15, HOT_RELOAD_DEADLINE).await;
    assert!(
        reloaded.is_some(),
        "hot reload did not pick up model change within {HOT_RELOAD_DEADLINE:?}\n--- server log tail ---\n{}",
        server.log_tail(50)
    );
}

//
// on_file_changed hook refreshes in-process (no worker restart)
//

/// The model reads its multiplier from mult.txt at setup AND in its
/// on_file_changed hook. Changing mult.txt must change inference output
/// while the response's boot id stays constant — proof the worker process
/// was NOT restarted (a restart would re-import the module → new boot id,
/// and would also produce the new output, so output alone can't
/// distinguish the paths).
#[tokio::test]
async fn test_hot_reload_on_file_changed_hook_avoids_restart() {
    let model_py = r#"import os
import uuid

from lite_server import LitAPI

BOOT_ID = str(uuid.uuid4())


class TestAPI(LitAPI):
    def setup(self, device):
        self.mult = self._read_mult()

    def _read_mult(self):
        here = os.path.dirname(os.path.abspath(__file__))
        with open(os.path.join(here, "mult.txt")) as f:
            return int(f.read().strip())

    def on_file_changed(self, changed_files):
        if any(f.endswith("mult.txt") for f in changed_files):
            self.mult = self._read_mult()
            return "handled"
        return None

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * self.mult, "boot": BOOT_ID}

    def encode_response(self, output):
        return output
"#;

    let dir = TestDir::with_label("fchanged");
    let repo = dir.join("repo");
    let version_dir = repo.join("test_model").join("1");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::write(version_dir.join("model.py"), model_py).unwrap();
    std::fs::write(version_dir.join("mult.txt"), "2\n").unwrap();
    std::fs::write(
        version_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\nhot_reload: true\nhot_reload_patterns: [\"*.txt\"]\n",
    ).unwrap();
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    load_model(&base, "test_model", "1").await;
    let resp = client
        .post(format!("{}/v2/models/test_model/infer", base))
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 10);
    let boot_before = body["boot"].as_str().unwrap().to_string();

    // Change only the data file — the hook must pick it up in-process.
    tokio::fs::write(version_dir.join("mult.txt"), "3\n")
        .await
        .unwrap();

    let infer_url = format!("{}/v2/models/test_model/infer", base);
    let Some(body) = poll_infer_output(&client, &infer_url, 15, HOT_RELOAD_DEADLINE).await else {
        panic!(
            "on_file_changed hook did not pick up mult.txt change within {HOT_RELOAD_DEADLINE:?}\n\
             --- server log tail ---\n{}",
            server.log_tail(50)
        );
    };
    assert_eq!(
        body["boot"].as_str().unwrap(),
        boot_before,
        "output changed but boot id changed too — worker was restarted \
         instead of refreshed in-process via on_file_changed"
    );
}

//
// gRPC unary infer routes through the InferenceQueue
//

/// Two concurrent gRPC `Infer` RPCs against batch_model (max_batch_size=2,
/// batch_timeout=0.1) must aggregate into ONE BatchRequest, so each response
/// carries batch_size=2. Previously, gRPC sent each request directly to a worker
/// via client.send(), bypassing the queue, so both would report batch_size=1.
#[tokio::test]
async fn test_grpc_infer_aggregates_into_batch() {
    use bytes::Bytes;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    // Dedicated server WITH gRPC enabled (the shared server runs --no-grpc).
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, BATCH_MODEL, "1").await;

    let client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    let payload = Bytes::from(serde_json::to_vec(&json!({"input": 1})).unwrap());
    let mk_req = || InferRequest {
        model_name: BATCH_MODEL.to_string(),
        version: "1".to_string(),
        data: payload.clone(),
        headers: HashMap::new(),

        ..Default::default()
    };
    // infer() takes &mut self, so clone the client for concurrent calls.
    let mut c1 = client.clone();
    let mut c2 = client.clone();
    let (a, b) = tokio::join!(c1.infer(mk_req()), c2.infer(mk_req()));
    let ra = a.expect("infer A must succeed").into_inner();
    let rb = b.expect("infer B must succeed").into_inner();

    let ja: Value = serde_json::from_slice(&ra.data).expect("infer A data is JSON");
    let jb: Value = serde_json::from_slice(&rb.data).expect("infer B data is JSON");
    assert_eq!(
        ja["batch_size"], 2,
        "gRPC infer A must be batched into size 2"
    );
    assert_eq!(
        jb["batch_size"], 2,
        "gRPC infer B must be batched into size 2"
    );

    unload_model(&base, BATCH_MODEL, "1").await;
}

//
// gRPC DecoupledInfer (1:N, model-controlled channel lifetime)
//

/// `DecoupledInfer` against `decoupled_model` (predict_decoupled pushes N
/// chunks then closes): the client receives N `is_final=false` data frames
/// followed by one terminal `is_final=true` frame, in order.
#[tokio::test]
async fn test_grpc_decoupled_infer_pushes_chunks_then_final() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::DecoupledInferRequest;
    use std::collections::HashMap;

    // Dedicated server WITH gRPC (shared server runs --no-grpc).
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, DECOUPLED_MODEL, "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    let payload = bytes::Bytes::from(serde_json::to_vec(&json!({"input": 3})).unwrap());
    let req = DecoupledInferRequest {
        model_name: DECOUPLED_MODEL.to_string(),
        version: "1".to_string(),
        data: payload,
        headers: HashMap::new(),
        ..Default::default()
    };
    let resp = client
        .decoupled_infer(req)
        .await
        .expect("DecoupledInfer must open");
    let mut stream = resp.into_inner();

    let mut frames = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(15), stream.message()).await {
            Ok(Ok(Some(frame))) => frames.push(frame),
            Ok(Ok(None)) => break,
            Ok(Err(status)) => panic!("DecoupledInfer stream error: {:?}", status),
            Err(_) => panic!("DecoupledInfer stream did not close within 15s"),
        }
    }
    // 3 data chunks (is_final=false) + 1 terminal (is_final=true).
    assert_eq!(frames.len(), 4, "expected 4 frames: {:?}", frames);
    for (i, frame) in frames.iter().take(3).enumerate() {
        assert!(!frame.is_final, "chunk {} must be non-final", i);
        let v: Value = serde_json::from_slice(&frame.data).expect("chunk data is JSON");
        assert_eq!(v["index"], i, "chunks must arrive in order");
    }
    assert!(
        frames[3].is_final,
        "last frame must be terminal is_final=true"
    );

    unload_model(&base, DECOUPLED_MODEL, "1").await;
}

/// `DecoupledInfer` against a model WITHOUT `predict_decoupled` (test_model)
/// returns `FailedPrecondition` (worker emits a structured not_implemented
/// error; Rust maps error_type→FailedPrecondition).
#[tokio::test]
async fn test_grpc_decoupled_infer_not_implemented_is_failed_precondition() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::DecoupledInferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    let payload = bytes::Bytes::from(serde_json::to_vec(&json!({"input": 2})).unwrap());
    let req = DecoupledInferRequest {
        model_name: MODEL.to_string(),
        version: "1".to_string(),
        data: payload,
        headers: HashMap::new(),
        ..Default::default()
    };
    let resp = client.decoupled_infer(req).await;
    // The stream opens (server returns Ok), then the first frame is the
    // worker's StreamError → surfaced as a tonic Status on the stream.
    let mut stream = resp.expect("open succeeds").into_inner();
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(15), stream.message()).await {
            Ok(Ok(Some(_))) => continue,
            Ok(Ok(None)) => panic!("stream ended with no error"),
            Ok(Err(status)) => break status,
            Err(_) => panic!("timed out waiting for error frame"),
        }
    };
    assert_eq!(
        err.code(),
        tonic::Code::FailedPrecondition,
        "decoupled on a model without predict_decoupled → FailedPrecondition, got {:?}",
        err
    );

    unload_model(&base, MODEL, "1").await;
}

//
// Rust-side disconnect reclamation + idle timeout e2e
//

/// The Rust client disconnects mid-stream → the worker sender becomes invalid + the channel is
/// reclaimed. Observable assertion: after disconnect the worker is not stuck pushing orphans — a
/// subsequent decoupled request for the same model completes normally.
#[tokio::test]
async fn test_grpc_decoupled_client_disconnect_reclaims_stream() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::DecoupledInferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_slow_decoupled_model(&repo);

    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "slow_decoupled", "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    // First stream: read 2 frames then disconnect (drop stream = client disconnect).
    let resp = client
        .decoupled_infer(DecoupledInferRequest {
            model_name: "slow_decoupled".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({"input": 50})).unwrap()),
            headers: HashMap::new(),
            ..Default::default()
        })
        .await
        .expect("open first stream");
    let mut stream = resp.into_inner();
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .expect("frame")
            .expect("ok")
            .expect("some");
    }
    drop(stream);
    // Allow propagation time for disconnect → cancel → reclamation.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Second stream (input=3): the worker is not stuck pushing orphans from the disconnected stream → completes normally.
    let resp = client
        .decoupled_infer(DecoupledInferRequest {
            model_name: "slow_decoupled".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({"input": 3})).unwrap()),
            headers: HashMap::new(),
            ..Default::default()
        })
        .await
        .expect("open second stream");
    let mut stream = resp.into_inner();
    let mut frames = 0;
    loop {
        match tokio::time::timeout(Duration::from_secs(15), stream.message()).await {
            Ok(Ok(Some(frame))) => {
                frames += 1;
                if frame.is_final {
                    break;
                }
            }
            Ok(Ok(None)) => break,
            other => panic!("second stream after disconnect poisoned: {other:?}"),
        }
    }
    assert_eq!(frames, 4, "second stream must complete 3 chunks + final");

    unload_model(&base, "slow_decoupled", "1").await;
}

/// idle timeout → server closes the stream: the model pushes no chunk for 30s, with
/// decoupled_idle_timeout_secs=1 → the stream is reclaimed and ends well before 30s.
#[tokio::test]
async fn test_grpc_decoupled_idle_timeout_closes_stream() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::DecoupledInferRequest;
    use std::collections::HashMap;

    let test_dir = TestDir::with_label("repo");
    let repo = test_dir.join("repo");
    // A model that never pushes: it closes only after sleeping 30s.
    let dir = repo.join("never_push/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
import asyncio


class NeverPushAPI(LitAPI):
    def setup(self, device):
        pass

    async def predict_decoupled(self, data, sender):
        await asyncio.sleep(30)
        await sender.close()
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .extra_server_yaml("  decoupled_idle_timeout_secs: 1.0\n")
        .grpc(true)
        .threads(2)
        .start_in(test_dir)
        .await;
    let base = server.http_url();
    load_model(&base, "never_push", "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    let start = std::time::Instant::now();
    let resp = client
        .decoupled_infer(DecoupledInferRequest {
            model_name: "never_push".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({})).unwrap()),
            headers: HashMap::new(),
            ..Default::default()
        })
        .await
        .expect("open stream");
    let mut stream = resp.into_inner();
    let mut saw_final = false;
    loop {
        match tokio::time::timeout(Duration::from_secs(15), stream.message()).await {
            Ok(Ok(Some(frame))) => {
                if frame.is_final {
                    saw_final = true;
                }
            }
            Ok(Ok(None)) => break,
            Ok(Err(_)) => break, // idle reclamation may surface as an error terminal state or stream end
            Err(_) => panic!("stream not reclaimed within 15s (idle=1s)"),
        }
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(15),
        "idle timeout must reclaim the stuck stream promptly, took {elapsed:?}"
    );
    assert!(
        !saw_final,
        "idle-reclaimed stream must not report a normal final frame"
    );

    unload_model(&base, "never_push", "1").await;
}

//
// gRPC request metrics + GIE metric semantics
//

/// Completed gRPC Infer (success + failure) records a request metric: /metrics exposes
/// liteserver_requests_total (no protocol label, sharing the count with HTTP),
/// and exposes the GIE-semantics gauges (default namespace `liteserver`).
#[tokio::test]
async fn test_grpc_infer_records_request_metrics() {
    use bytes::Bytes;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    // Success → 2xx
    let ok = client
        .infer(InferRequest {
            model_name: MODEL.to_string(),
            version: "1".to_string(),
            data: Bytes::from(serde_json::to_vec(&json!({"input": 1})).unwrap()),
            headers: HashMap::new(),

            ..Default::default()
        })
        .await;
    assert!(ok.is_ok(), "gRPC infer must succeed: {:?}", ok.err());

    // Model missing → NotFound (4xx)
    let err = client
        .infer(InferRequest {
            model_name: "no_such_model".to_string(),
            version: String::new(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),

            ..Default::default()
        })
        .await
        .expect_err("unknown model must fail");
    assert_eq!(err.code(), tonic::Code::NotFound);

    let body = reqwest::Client::new()
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        body.contains(
            "liteserver_requests_total{model=\"test_model\",status=\"2xx\",version=\"1\"}"
        ),
        "2xx series missing: {}",
        body
    );
    // A never-registered model's reject records
    // under the constant ~unknown~ label — nothing ever unloads such a pair,
    // so raw-label recording is a permanent series per probe (enumeration
    // cardinality attack). Registered models keep their real labels.
    assert!(
        body.contains("liteserver_requests_total{model=\"~unknown~\",status=\"4xx\",version=\"\"}"),
        "4xx series under the constant unknown-model label missing: {}",
        body
    );
    assert!(
        !body.contains(
            "liteserver_requests_total{model=\"no_such_model\",status=\"4xx\",version=\"\"}"
        ),
        "a never-registered model name must not create its own series: {}",
        body
    );
    // GIE/EPP-semantics gauges (default namespace `liteserver`): TotalQueuedRequests
    // maps the existing queue depth; KVCacheUtilization has no KV concept and reports N/A (NaN).
    assert!(
        body.contains("liteserver:total_queued_requests"),
        "GIE TotalQueuedRequests gauge missing: {}",
        body
    );
    assert!(
        body.contains("liteserver:kv_cache_utilization NaN"),
        "GIE KVCacheUtilization must be NaN (N/A): {}",
        body
    );

    unload_model(&base, MODEL, "1").await;
}

//
// gRPC x-request-id + x-processing-time-ms echo
//

/// A gRPC client passes `x-client-request-id` metadata → the response metadata echoes
/// `x-request-id` (same value) + `x-processing-time-ms`.
/// Error paths (model missing) echo as well — covering the full chain of
/// interceptor→RequestContext→handler exit injection (a unit test calling the handler directly bypasses the interceptor).
#[tokio::test]
async fn test_grpc_infer_echoes_request_id() {
    use bytes::Bytes;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    use tonic::Request;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    // Success-path echo
    let mut req = Request::new(InferRequest {
        model_name: MODEL.to_string(),
        version: "1".to_string(),
        data: Bytes::from(serde_json::to_vec(&json!({"input": 1})).unwrap()),
        headers: HashMap::new(),

        ..Default::default()
    });
    req.metadata_mut()
        .insert("x-client-request-id", "p22-foo".parse().unwrap());
    let resp = client.infer(req).await.expect("gRPC infer must succeed");
    let md = resp.metadata();
    assert_eq!(
        md.get("x-request-id").and_then(|v| v.to_str().ok()),
        Some("p22-foo"),
        "x-request-id must echo the client id: {:?}",
        md
    );
    assert!(
        md.get("x-processing-time-ms").is_some(),
        "x-processing-time-ms must be present"
    );

    // Error path (model missing) also echoes
    let mut err_req = Request::new(InferRequest {
        model_name: "no_such_model".to_string(),
        version: String::new(),
        data: Bytes::from_static(b"{}"),
        headers: HashMap::new(),

        ..Default::default()
    });
    err_req
        .metadata_mut()
        .insert("x-client-request-id", "p22-bar".parse().unwrap());
    let err = client
        .infer(err_req)
        .await
        .expect_err("unknown model must fail");
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert_eq!(
        err.metadata()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok()),
        Some("p22-bar"),
        "x-request-id must echo on the error path too: {:?}",
        err.metadata()
    );
    assert!(
        err.metadata().get("x-processing-time-ms").is_some(),
        "x-processing-time-ms must be present on the error path"
    );

    unload_model(&base, MODEL, "1").await;
}

//
// gRPC rate limiting (ResourceExhausted is dedicated to rate limiting, lands in 4xx)
//

/// policy_model declares rate_limit rpm=3 burst=3. Four consecutive gRPC infer calls: the first
/// 3 pass, and the 4th gets ResourceExhausted + retry-after.
#[tokio::test]
async fn test_grpc_infer_rate_limit_returns_resource_exhausted() {
    use bytes::Bytes;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "policy_model", "1").await;
    assert!(
        wait_model_ready(&base, "policy_model", 20).await,
        "policy_model must become ready"
    );

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    let mk = || InferRequest {
        model_name: "policy_model".to_string(),
        version: "1".to_string(),
        data: Bytes::from(serde_json::to_vec(&json!({"input": 1})).unwrap()),
        headers: HashMap::new(),

        ..Default::default()
    };

    // burst=3: the first 3 pass.
    for i in 0..3 {
        let r = client.infer(mk()).await;
        assert!(
            r.is_ok(),
            "request {} must be allowed: {:?}",
            i + 1,
            r.err()
        );
    }
    // The 4th gets ResourceExhausted + retry-after.
    let err = client
        .infer(mk())
        .await
        .expect_err("4th request must be rate-limited");
    assert_eq!(
        err.code(),
        tonic::Code::ResourceExhausted,
        "over-limit must be ResourceExhausted (not Unavailable): {:?}",
        err
    );
    assert!(
        err.metadata().get("retry-after").is_some(),
        "retry-after metadata must be present: {:?}",
        err.metadata()
    );

    unload_model(&base, "policy_model", "1").await;
}

//
// gRPC health checking (grpc.health.v1)
//

#[tokio::test]
async fn test_grpc_health_service() {
    use tonic_health::pb::health_check_response::ServingStatus;
    use tonic_health::pb::health_client::HealthClient;
    use tonic_health::pb::HealthCheckRequest;

    // Dedicated server WITH gRPC enabled (the shared server runs --no-grpc).
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();

    let channel = tonic::transport::Endpoint::new(server.grpc_url())
        .expect("valid gRPC address")
        .connect()
        .await
        .expect("health channel must connect");
    let mut client = HealthClient::new(channel);

    // No models loaded: overall NOT_SERVING.
    let resp = client
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.status(), ServingStatus::NotServing);

    load_model(&base, MODEL, "1").await;

    // Overall and per-model services go SERVING (load syncs before the
    // admin call returns, so no polling needed).
    let resp = client
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.status(), ServingStatus::Serving);
    let resp = client
        .check(HealthCheckRequest {
            service: MODEL.to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.status(), ServingStatus::Serving);

    // Per-version service "{model}/{version}".
    let resp = client
        .check(HealthCheckRequest {
            service: format!("{}/1", MODEL),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.status(), ServingStatus::Serving);

    // Unknown service → NotFound per the health-check spec.
    let err = client
        .check(HealthCheckRequest {
            service: "no_such_model".to_string(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    unload_model(&base, MODEL, "1").await;

    // After unload the per-model service is cleared and the overall
    // service flips back to NOT_SERVING.
    let err = client
        .check(HealthCheckRequest {
            service: MODEL.to_string(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    // The per-version service is cleared too.
    let err = client
        .check(HealthCheckRequest {
            service: format!("{}/1", MODEL),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    let resp = client
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.status(), ServingStatus::NotServing);
}

//
// gRPC response compression
//

/// With `grpc.response_compression: true` and a gzip-capable client, unary
/// Infer responses must be gzip-compressed (`grpc-encoding: gzip`).
#[tokio::test]
async fn test_grpc_response_compression_gzip() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    use tonic::codec::CompressionEncoding;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .host("0.0.0.0")
        .grpc(true)
        .extra_grpc_yaml("  response_compression: true\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let channel = tonic::transport::Endpoint::new(server.grpc_url())
        .expect("valid gRPC address")
        .connect()
        .await
        .expect("gRPC channel must connect");
    let mut client = LiteServerClient::new(channel).accept_compressed(CompressionEncoding::Gzip);

    let resp = client
        .infer(InferRequest {
            model_name: MODEL.to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({"input": 1})).unwrap()),
            headers: HashMap::new(),

            ..Default::default()
        })
        .await
        .expect("infer must succeed");

    assert_eq!(
        resp.metadata()
            .get("grpc-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("gzip"),
        "response must be gzip-compressed when enabled and the client accepts it"
    );

    unload_model(&base, MODEL, "1").await;
}

//
// keepalive wiring smoke test: config → builder → serve takes effect end to end
//

/// Wiring smoke test: after configuring http2_keepalive_interval/timeout the server wires up and
/// serves normally, and the connection stays healthy after idling longer than one ping period
/// (the keepalive frame path is actually exercised).
#[tokio::test]
async fn test_grpc_http2_keepalive_assembly_smoke() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .host("0.0.0.0")
        .grpc(true)
        .extra_grpc_yaml("  http2_keepalive_interval_secs: 1\n  http2_keepalive_timeout_secs: 2\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let channel = tonic::transport::Endpoint::new(server.grpc_url())
        .expect("valid gRPC address")
        .connect()
        .await
        .expect("gRPC channel must connect with keepalive configured");
    let mut client = LiteServerClient::new(channel);

    // Idle for longer than one ping period (1s) so the server actually emits a keepalive PING.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    let resp = client
        .infer(InferRequest {
            model_name: MODEL.to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({"input": 1})).unwrap()),
            headers: HashMap::new(),
            ..Default::default()
        })
        .await;
    assert!(
        resp.is_ok(),
        "keepalive 装配后 infer 必须正常(空闲>1 个 ping 周期后): {:?}",
        resp.err()
    );

    unload_model(&base, MODEL, "1").await;
}

/// A 3-step serial ensemble (a→b→c), each step sleeping 1.5s, runs ~4.5s total.
/// With `--timeout 2.0` the outer total-timeout must abort it at ~2.0s
/// with an error — whereas the per-step timeout (also 2.0s) never fires
/// because no single step exceeds it. Previously there was no outer bound, so
/// the chain completed successfully (~4.5s, HTTP 200).
#[tokio::test]
async fn test_ensemble_total_timeout_bounds_serial_layers() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_slow_submodel(&repo, "a");
    write_slow_submodel(&repo, "b");
    write_slow_submodel(&repo, "c");

    let ens_dir = repo.join("slow_ensemble/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: a
      model: a
      version: "1"
      inputs:
        x: "$request.x"
    - name: b
      model: b
      version: "1"
      inputs:
        x: "$a.out"
    - name: c
      model: c
      version: "1"
      inputs:
        x: "$b.out"
"#,
    )
    .unwrap();
    let server = ServerConfig::new(&repo)
        .timeout(2.0)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();

    // Preload sub-models so execute_step skips auto-load; the timeout must
    // come from serial step accumulation, not worker spawn latency.
    load_model(&base, "a", "1").await;
    load_model(&base, "b", "1").await;
    load_model(&base, "c", "1").await;
    load_model(&base, "slow_ensemble", "1").await;

    let client = reqwest::Client::new();
    let start = std::time::Instant::now();
    let resp = client
        .post(format!("{}/v2/models/slow_ensemble/infer", base))
        .json(&json!({"x": 1}))
        .send()
        .await
        .unwrap();
    let elapsed = start.elapsed();

    assert!(
        !resp.status().is_success(),
        "ensemble must error on total timeout, got status {}",
        resp.status()
    );
    assert!(
        elapsed < std::time::Duration::from_secs(3),
        "ensemble must abort within the total budget (~2s), took {:?}",
        elapsed
    );
}

//
// gRPC unary infer dispatches ensemble models through the DAG
// executor (mirrors HTTP do_infer), instead of falling through to the worker
// queue (ensemble models have no workers).
//

/// gRPC Infer on an ensemble model walks the DAG: a parallel recall layer
/// (`recall_a` ∥ `recall_b`, both echoing request.x) feeds a serial `merge`
/// step (sums the two outputs). request {x:5} → {out:10}. Exercises both the
/// parallel layer and serial dependency edges over gRPC, matching HTTP.
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_ensemble_infer_walks_dag() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    // echo sub-model: echoes request.x as {"out": x}.
    write_submodel(
        &repo,
        "echo",
        r#"        return {"out": x.get("x", 0) if isinstance(x, dict) else x}"#,
    );
    // summer sub-model: sums two inputs as {"out": a + b}.
    write_submodel(
        &repo,
        "summer",
        "        a = x.get(\"a\", 0)\n        b = x.get(\"b\", 0)\n        return {\"out\": a + b}",
    );
    // Ensemble DAG: recall_a ∥ recall_b (parallel layer) → merge (serial).
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: recall_a
      model: echo
      version: "1"
      inputs:
        x: "$request.x"
    - name: recall_b
      model: echo
      version: "1"
      inputs:
        x: "$request.x"
    - name: merge
      model: summer
      version: "1"
      inputs:
        a: "$recall_a.out"
        b: "$recall_b.out"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "echo", "1").await;
    load_model(&base, "summer", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    let resp = client
        .infer(InferRequest {
            model_name: "ensemble_model".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({"x": 5})).unwrap()),
            headers: HashMap::new(),

            ..Default::default()
        })
        .await
        .expect("ensemble gRPC Infer must walk the DAG, not error")
        .into_inner();

    let got: Value = serde_json::from_slice(&resp.data).expect("ensemble response must be JSON");
    assert_eq!(
        got["out"].as_i64(),
        Some(10),
        "parallel recall (5,5) → merge sum = 10; got: {}",
        got
    );
}

/// A malformed ensemble DAG (cycle) surfaces as a gRPC error Status, not OK and
/// not a panic — the cycle is detected when `execute_ensemble` parses the config
/// (load succeeds; the error fires at infer time) and maps through.
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_ensemble_dag_error_maps_to_status() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_submodel(
        &repo,
        "echo",
        r#"        return {"out": x.get("x", 0) if isinstance(x, dict) else x}"#,
    );
    // Cyclic DAG: a → b → a. validate_dag rejects it at infer time.
    let ens_dir = repo.join("ensemble_cycle/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: a
      model: echo
      version: "1"
      inputs:
        x: "$b.out"
    - name: b
      model: echo
      version: "1"
      inputs:
        x: "$a.out"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    // Config validation fires at LOAD time — a cyclic
    // DAG fails load (invalid_configuration 400), the model never registers.
    // (Previously the cycle was only detected when the config was parsed at
    // infer time; this moves DAG validation onto the load path.)
    let client = reqwest::Client::new();
    let load_resp = client
        .post(format!(
            "{}/v2/repository/models/ensemble_cycle/versions/1/load",
            base
        ))
        .send()
        .await
        .expect("load request");
    assert_eq!(
        load_resp.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "cyclic DAG must fail at load time"
    );

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    let result = client
        .infer(InferRequest {
            model_name: "ensemble_cycle".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from(serde_json::to_vec(&json!({"x": 1})).unwrap()),
            headers: HashMap::new(),

            ..Default::default()
        })
        .await;

    assert!(
        result.is_err(),
        "an unloaded cyclic ensemble must surface as a gRPC error, not OK; got: {:?}",
        result.map(|r| String::from_utf8_lossy(&r.into_inner().data).to_string())
    );
}

//
// Endpoint-class access control. Admin class in key mode requires a key
// on BOTH protocols; a missing/wrong key is rejected (401 / Unauthenticated).
// Health stays public; inference stays public (default). No workers needed —
// only GetInfo / list_models / health are exercised.
//
#[cfg(unix)]
#[tokio::test]
async fn test_access_control_admin_key_mode_both_protocols() {
    use lite_server::proto::liteserver::admin_client::AdminClient;
    use lite_server::proto::liteserver::GetInfoRequest;

    // Empty model repo: GetInfo / list_models / health work without workers.
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();

    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .grpc(true)
        .extra_yaml("access_control:\n  admin:\n    http:\n      mode: key\n      key: x-api-key\n      value: secret\n    grpc:\n      mode: key\n      key: x-token\n      value: secret\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();

    // gRPC Admin (header "x-token"): no key → Unauthenticated, key → OK.
    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut admin = AdminClient::new(channel);
    let denied = admin.get_info(GetInfoRequest {}).await;
    assert!(denied.is_err(), "gRPC Admin without key must be rejected");
    assert_eq!(
        denied.err().unwrap().code(),
        tonic::Code::Unauthenticated,
        "expected Unauthenticated"
    );
    let mut req = tonic::Request::new(GetInfoRequest {});
    req.metadata_mut()
        .insert("x-token", "secret".parse().unwrap());
    let resp = admin
        .get_info(req)
        .await
        .expect("gRPC Admin with correct key must succeed")
        .into_inner();
    assert_eq!(resp.server, "lite-server");

    // HTTP admin (list_models, header "x-api-key"): no key → 401, key → 200.
    let client = reqwest::Client::new();
    let no_key = client
        .get(format!("{}/v2/models", base))
        .send()
        .await
        .unwrap();
    assert_eq!(no_key.status(), 401, "HTTP admin without key must be 401");
    let with_key = client
        .get(format!("{}/v2/models", base))
        .header("x-api-key", "secret")
        .send()
        .await
        .unwrap();
    assert_eq!(with_key.status(), 200, "HTTP admin with key must be 200");

    // A wrong key is rejected (constant-time compare still denies).
    let wrong = client
        .get(format!("{}/v2/models", base))
        .header("x-api-key", "wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), 401, "HTTP admin with wrong key must be 401");

    // Health stays public even with admin key configured.
    let health = client.get(format!("{}/health", base)).send().await.unwrap();
    assert_eq!(health.status(), 200, "health must remain public");
}

//
//
// gRPC Admin Load/Unload happy-path state transitions (real worker)
//
#[tokio::test]
async fn test_grpc_admin_load_unload_happy_path() {
    use lite_server::proto::liteserver::admin_client::AdminClient;
    use lite_server::proto::liteserver::{
        ListModelsRequest, LoadModelRequest, ModelReadyRequest, UnloadModelRequest,
    };
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut admin = AdminClient::new(channel);

    // Load (spins up a real Python worker) → poll ModelReady until ready.
    let load = admin
        .load_model(LoadModelRequest {
            model_name: MODEL.to_string(),
            version: "1".to_string(),
        })
        .await
        .expect("LoadModel happy path");
    assert!(load.into_inner().success);

    let mut ready = false;
    for _ in 0..100 {
        let r = admin
            .model_ready(ModelReadyRequest {
                model_name: MODEL.to_string(),
                version: Some("1".to_string()),
            })
            .await
            .expect("ModelReady")
            .into_inner();
        if r.ready {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }
    assert!(ready, "model did not become ready after LoadModel");

    let models = admin
        .list_models(ListModelsRequest {})
        .await
        .expect("ListModels")
        .into_inner();
    assert!(
        models
            .models
            .iter()
            .any(|m| m.name == MODEL && m.version == "1"),
        "loaded model must appear in ListModels: {:?}",
        models.models
    );

    // Unload → ListModels no longer contains the model.
    let unload = admin
        .unload_model(UnloadModelRequest {
            model_name: MODEL.to_string(),
            version: Some("1".to_string()),
        })
        .await
        .expect("UnloadModel happy path");
    assert!(unload.into_inner().success);
    let models = admin
        .list_models(ListModelsRequest {})
        .await
        .expect("ListModels after unload")
        .into_inner();
    assert!(
        !models.models.iter().any(|m| m.name == MODEL),
        "unloaded model must disappear from ListModels"
    );
}

// grpc.admin_bind splits Admin onto a second server. With admin_bind set
// to a UDS, Admin RPCs are reachable ONLY via the UDS (and the socket is
// owner-only 0o600); the main TCP port returns UNIMPLEMENTED for Admin (the
// service is not registered there). health stays on both ports.
//
#[cfg(unix)]
#[tokio::test]
async fn test_admin_bind_splits_admin_onto_udf() {
    use lite_server::proto::liteserver::admin_client::AdminClient;
    use lite_server::proto::liteserver::GetInfoRequest;
    let dir = TestDir::with_label("adminbind");
    let admin_sock = unique_uds_path(&dir, "admin");

    // Empty model repo — only Admin GetInfo / health are exercised.
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();

    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .grpc(true)
        .grpc_admin_bind(format!("unix:{}", admin_sock.display()))
        .threads(2)
        .start_in(dir)
        .await;

    // Main TCP gRPC port: Admin RPC → UNIMPLEMENTED (Admin is NOT registered on
    // the main port once admin_bind splits it off). health stays on the main port.
    let main_channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut main_admin = AdminClient::new(main_channel.clone());
    let main_admin_res = main_admin.get_info(GetInfoRequest {}).await;
    assert!(
        main_admin_res.is_err(),
        "Admin on main port must be rejected"
    );
    assert_eq!(
        main_admin_res.err().unwrap().code(),
        tonic::Code::Unimplemented,
        "Admin RPC on main port → UNIMPLEMENTED (service not registered)"
    );
    let mut main_health = tonic_health::pb::health_client::HealthClient::new(main_channel);
    let health = main_health
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await;
    assert!(
        health.is_ok(),
        "health must stay on the main port: {:?}",
        health.err()
    );

    // Admin UDS: Admin RPC → OK, and the socket is owner-only 0o600.
    let admin_channel = uds_grpc_channel(&admin_sock).await;
    let mut uds_admin = AdminClient::new(admin_channel);
    let resp = uds_admin
        .get_info(GetInfoRequest {})
        .await
        .expect("Admin RPC via admin_bind UDS must succeed")
        .into_inner();
    assert_eq!(resp.server, "lite-server");
    assert_socket_mode(&admin_sock, 0o600);
}

//
// Parent-death self-cleanup — robust to the test binary being SIGKILLed.
// RAII guards cannot catch SIGKILL, so the spawned server (and its Python
// workers) must self-terminate when reparented to init.
//

/// A server whose parent is killed must self-terminate (SIGKILL can't be caught
/// by atexit/Drop — only a surviving child watching its parent can clean up).
#[cfg(unix)]
#[tokio::test]
async fn die_with_parent_self_terminates_when_parent_killed() {
    use common::server_harness::BoundEndpoints;
    use std::io::BufRead;
    let dir = TestDir::with_label("orphan");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let cfg_path = ServerConfig::new(&repo).write_yaml(&dir);
    let bound_path = dir.join("bound.json");
    // Spawn the server under a disposable `sh` wrapper so we can SIGKILL its
    // PARENT. `exec sleep` keeps the wrapper alive under a stable pid; the
    // server's own output is discarded so the wrapper's stdout carries only
    // `echo $!` (the server pid).
    let mut wrapper = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "{bin} serve --config {cfg} >/dev/null 2>&1 & echo $!; exec sleep 60",
            bin = lite_server_bin().display(),
            cfg = cfg_path.display(),
        ))
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        .env("LITESERVER_BOUND_FILE", &bound_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("wrapper spawn");
    let wrapper_pid = wrapper.id() as i32;
    let mut line = String::new();
    {
        let stdout = wrapper.stdout.take().expect("wrapper stdout");
        let mut reader = std::io::BufReader::new(stdout);
        reader.read_line(&mut line).expect("read server pid");
    }
    let server_pid: i32 = line.trim().parse().expect("server pid");
    let announce_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let endpoints = loop {
        if let Ok(bytes) = std::fs::read(&bound_path) {
            if let Ok(ep) = serde_json::from_slice::<BoundEndpoints>(&bytes) {
                break ep;
            }
        }
        assert!(
            tokio::time::Instant::now() < announce_deadline,
            "server {server_pid} never announced bound endpoints"
        );
        sleep(Duration::from_millis(50)).await;
    };
    let health_url = format!("{}/health", endpoints.http_url());
    let health_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < health_deadline {
        if let Ok(resp) = reqwest::Client::new().get(&health_url).send().await {
            if resp.status() == 200 {
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }

    // SIGKILL the wrapper = the server's parent.
    unsafe {
        libc::kill(wrapper_pid, libc::SIGKILL);
    }
    let _ = wrapper.wait();

    let gone = wait_for_pid_gone(server_pid, Duration::from_secs(6)).await;
    if !gone {
        unsafe {
            libc::kill(server_pid, libc::SIGKILL);
        }
    }
    assert!(
        gone,
        "server did not self-terminate within 6s after its parent was SIGKILLed"
    );
}

/// A python worker whose server (parent) is SIGKILLed must self-terminate via
/// its own parent-death watch — the server's watchdog can't run when the server
/// itself is SIGKILLed.
#[cfg(unix)]
#[tokio::test]
async fn worker_self_terminates_when_server_killed() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let mut server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let worker_pid = wait_for_repo_worker_pid(server.repo(), MODEL, Duration::from_secs(10))
        .await
        .expect("worker process not found");

    // SIGKILL the server directly (not graceful) — its watchdog can't run.
    server.guard_mut().force_kill();

    let gone = wait_for_pid_gone(worker_pid, Duration::from_secs(6)).await;
    if !gone {
        unsafe {
            libc::kill(worker_pid, libc::SIGKILL);
        }
    }
    assert!(
        gone,
        "worker did not self-terminate within 6s after its server was SIGKILLed"
    );
}

/// SIGINT while models are still loading must shut the server down cleanly.
/// Before the main select! in run() nothing listened for signals: worker
/// spawn + setup/warmup can take minutes (or wedge), and on the binary path
/// Ctrl+C fell to the default action — an unclean kill with no worker
/// reaping.
#[cfg(unix)]
#[tokio::test]
async fn sigint_during_model_load_exits_cleanly() {
    let dir = TestDir::with_label("slowsetup");
    let repo = dir.join("repo");
    write_slow_setup_model(&repo);
    let mut server = ServerConfig::new(&repo)
        .grpc(true)
        .control_mode("all")
        .threads(2)
        .spawn_in(dir)
        .await;

    // Wait until the worker process exists: its setup() then sleeps 120s, so
    // the server is deterministically inside load_initial_models.
    wait_for_repo_worker_pid(server.repo(), "slow_m", Duration::from_secs(30))
        .await
        .expect("worker process not found — server never entered model load");

    send_signal(&server, libc::SIGINT);
    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(20))
        .await
        .expect("SIGINT during startup must terminate the server within 20s");
    assert!(
        status.success(),
        "startup SIGINT must be a graceful exit, got {status}"
    );
}

/// Same startup signal, but through the Python-embedded path
/// (`lite_server.serve`) — where a startup Ctrl+C was fully swallowed:
/// CPython's SIGINT handler only sets a flag for KeyboardInterrupt, and the
/// main thread is parked in thread.join() inside serve(), so the exception
/// can never fire until startup completes on its own. Skipped when the Rust
/// extension is not built (`maturin develop`), e.g. a bare cargo checkout.
#[cfg(unix)]
#[tokio::test]
async fn sigint_during_model_load_exits_cleanly_python_embedded() {
    let python = python_bin();
    let probe = Command::new(&python)
        .args([
            "-c",
            "from lite_server import serve; assert serve is not None",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    match probe {
        Ok(s) if s.success() => {}
        _ => {
            eprintln!("skipping: lite_server extension not built (maturin develop)");
            return;
        }
    }

    let dir = TestDir::with_label("slowsetup");
    let repo = dir.join("repo");
    write_slow_setup_model(&repo);
    let cfg_path = ServerConfig::new(&repo)
        .grpc(true)
        .control_mode("all")
        .threads(2)
        .write_yaml(&dir);
    let mut cmd = Command::new(&python);
    cmd.arg("-c")
        .arg(format!(
            "from lite_server import serve\ntry:\n    serve(config={cfg_path:?})\nexcept KeyboardInterrupt:\n    pass"
        ))
        .current_dir(project_root())
        .env("PYTHONPATH", project_root().join("python"))
        .env("LITESERVER_PYTHON", &python)
        .env("LITESERVER_DIE_WITH_PARENT", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = cmd.spawn().expect("failed to spawn embedded server");
    let server_pid = child.id() as i32;
    let mut guard = common::process_guard::TestServer::new(child, repo.clone());

    wait_for_repo_worker_pid(&repo, "slow_m", Duration::from_secs(30))
        .await
        .expect("worker process not found — server never entered model load");

    let rc = unsafe { libc::kill(server_pid, libc::SIGINT) };
    assert_eq!(rc, 0, "failed to SIGINT embedded server {server_pid}");
    let status = guard.wait_for_exit(Duration::from_secs(20)).await.expect(
        "SIGINT during startup must terminate an embedded server within 20s \
             (CPython defers KeyboardInterrupt until serve() returns)",
    );
    assert!(
        status.success(),
        "embedded startup SIGINT must exit cleanly"
    );
}

/// In PRODUCTION (no LITESERVER_DIE_WITH_PARENT), a worker must still
/// self-terminate when its server is SIGKILLed. The worker's parent-death watch
/// must be on by default — not gated by the test-only env flag — or a hard
/// server crash (SIGKILL / abort, where kill_on_drop can't fire) orphans every
/// worker. Identical to `worker_self_terminates_when_server_killed` except the
/// env flag is NOT set.
#[cfg(unix)]
#[tokio::test]
async fn worker_self_terminates_in_prod_no_env_flag() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);

    let mut server = ServerConfig::new(&repo)
        .die_with_parent(false)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let worker_pid = wait_for_repo_worker_pid(server.repo(), MODEL, Duration::from_secs(10))
        .await
        .expect("worker process not found");

    // SIGKILL the server directly (not graceful) — its watchdog can't run, and
    // kill_on_drop can't fire under SIGKILL. Only a worker-side parent watch
    // can clean up.
    server.guard_mut().force_kill();

    let gone = wait_for_pid_gone(worker_pid, Duration::from_secs(8)).await;
    if !gone {
        unsafe {
            libc::kill(worker_pid, libc::SIGKILL);
        }
    }
    assert!(
        gone,
        "worker did not self-terminate in prod (no env flag) within 8s after its server was SIGKILLed"
    );
}

//
// sequence_id cross-request worker affinity (sticky routing)
//

/// Parse `liteserver_worker_inference_total{...,worker_id="N"} <value>` for one
/// worker out of a /metrics scrape. Returns 0 when the series is absent.
fn worker_inference_total(body: &str, model: &str, worker_id: u32) -> u64 {
    let needle_model = format!("model=\"{model}\"");
    let needle_worker = format!("worker_id=\"{worker_id}\"");
    for line in body.lines() {
        if line.starts_with("liteserver_worker_inference_total{")
            && line.contains(&needle_model)
            && line.contains(&needle_worker)
        {
            return line
                .rsplit_once(' ')
                .map(|(_, v)| v.trim().parse().unwrap_or(0))
                .unwrap_or(0);
        }
    }
    0
}

/// Many CONCURRENT requests carrying the SAME `sequence_id` all land on
/// ONE worker (rendezvous hashing is deterministic even before the registry
/// records), while concurrent requests WITHOUT a sequence_id balance across
/// both workers via least-loaded. load-threshold fallback is disabled via
/// config so pure stickiness is observable.
#[tokio::test]
async fn test_sequence_id_stickiness_pins_concurrent_requests_to_one_worker() {
    // 2-worker model so stickiness has somewhere to pin to.
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    let model_dir = repo.join("sticky_model/1");
    std::fs::create_dir_all(&model_dir).unwrap();
    std::fs::write(
        model_dir.join("model.py"),
        r#"from lite_server import LitAPI


class StickyAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        model_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\n",
    )
    .unwrap();

    // Disable load-threshold fallback so a pinned worker that gets 2+ ahead
    // does not trigger power-of-two — pure stickiness is what we assert here.
    let server = ServerConfig::new(&repo)
        .extra_server_yaml("  balance_abs_threshold: 0\n  balance_rel_threshold: 0.0\n")
        .grpc(true)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "sticky_model", "1").await;

    let client = reqwest::Client::new();
    let infer_url = format!("{base}/v2/models/sticky_model/infer");

    // 8 CONCURRENT requests with the SAME sequence_id → all on one worker.
    let sticky: Vec<_> = (0..8)
        .map(|i| {
            let c = client.clone();
            let url = infer_url.clone();
            tokio::spawn(async move {
                c.post(&url)
                    .header("x-sequence-id", "seq-A")
                    .json(&json!({"input": i}))
                    .send()
                    .await
                    .unwrap()
                    .status()
            })
        })
        .collect();
    for h in sticky {
        assert_eq!(h.await.unwrap(), 200, "sticky infer must succeed");
    }

    let body = reqwest::Client::new()
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let w0 = worker_inference_total(&body, "sticky_model", 0);
    let w1 = worker_inference_total(&body, "sticky_model", 1);
    assert_eq!(w0 + w1, 8, "all 8 sticky requests must be counted");
    assert!(
        (w0 == 8 && w1 == 0) || (w0 == 0 && w1 == 8),
        "same sequence_id must pin to a single worker, got w0={w0} w1={w1}"
    );

    // 8 CONCURRENT requests WITHOUT sequence_id → least-loaded balances across
    // both workers (each gains some). Proves non-affinity routing is untouched.
    let plain: Vec<_> = (0..8)
        .map(|i| {
            let c = client.clone();
            let url = infer_url.clone();
            tokio::spawn(async move {
                c.post(&url)
                    .json(&json!({"input": i}))
                    .send()
                    .await
                    .unwrap()
                    .status()
            })
        })
        .collect();
    for h in plain {
        assert_eq!(h.await.unwrap(), 200, "plain infer must succeed");
    }
    let body2 = reqwest::Client::new()
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let added0 = worker_inference_total(&body2, "sticky_model", 0) - w0;
    let added1 = worker_inference_total(&body2, "sticky_model", 1) - w1;
    assert_eq!(added0 + added1, 8, "all 8 plain requests must be counted");
    assert!(
        added0 > 0 && added1 > 0,
        "non-affinity must balance across workers, got +{added0}/+{added1}"
    );

    unload_model(&base, "sticky_model", "1").await;
}

// Port-0 listener and repository allocation
//

#[tokio::test]
async fn port_zero_servers_bind_distinct_announced_ports() {
    let servers = futures::future::join_all((0..4).map(|_| async {
        let dir = TestDir::with_label("ports");
        let repo = dir.join("repo");
        std::fs::create_dir(&repo).unwrap();
        ServerConfig::new(&repo)
            .grpc(true)
            .metrics(true)
            .start_in(dir)
            .await
    }))
    .await;
    let mut ports = std::collections::HashSet::new();
    for server in &servers {
        let ep = server.endpoints();
        let http = ep.http_addr().port();
        let grpc = ep.grpc_addr().unwrap().port();
        let metrics = ep.metrics_addr().unwrap().port();
        for p in [http, grpc, metrics] {
            assert_ne!(p, 0, "announced port must be bound");
            assert!(
                ports.insert(p),
                "port {p} reused across concurrent port-0 servers"
            );
        }
    }
}

#[tokio::test]
async fn testdir_repos_are_unique_under_concurrency() {
    let dirs: Vec<_> = (0..64).map(|_| TestDir::with_label("repo")).collect();
    let unique: std::collections::HashSet<_> =
        dirs.iter().map(|d| d.path().to_path_buf()).collect();
    assert_eq!(
        unique.len(),
        dirs.len(),
        "UUID temp dirs must never collide"
    );
    for dir in &dirs {
        write_core_models(&dir.join("repo"));
    }
}

//
// per-request deadline propagation
//

#[tokio::test]
async fn test_p_deadline_http_client_and_fallback() {
    let dir = TestDir::with_label("slow");
    let repo = dir.join("repo");
    write_slow_model(&repo, 2, 4);
    let server = ServerConfig::new(&repo)
        .timeout(1.0)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "slow_model", "1").await;

    let client = reqwest::Client::new();
    let url = format!("{}/v2/models/slow_model/versions/1/infer", base);

    // 1. No header → server.timeout=1.0 fallback fires (504) well before the
    //    2s predict finishes.
    let t0 = std::time::Instant::now();
    let resp = client
        .post(&url)
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    let elapsed_fallback = t0.elapsed();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::GATEWAY_TIMEOUT,
        "fallback to server.timeout must 504"
    );
    assert!(
        elapsed_fallback < Duration::from_secs(3),
        "fallback should fire near the 1s server.timeout, took {elapsed_fallback:?}"
    );

    // 2. x-lite-timeout=0.5 → client deadline (tighter than the 1s fallback)
    //    fires, faster than the fallback case.
    let t0 = std::time::Instant::now();
    let resp = client
        .post(&url)
        .header("x-lite-timeout", "0.5")
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    let elapsed_client = t0.elapsed();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::GATEWAY_TIMEOUT,
        "client x-lite-timeout must 504"
    );
    assert!(
        elapsed_client < elapsed_fallback,
        "client deadline (0.5s) should fire before the 1s fallback; client={elapsed_client:?} fallback={elapsed_fallback:?}"
    );

    // 3. x-lite-timeout=10 → generous client deadline lets the 2s predict
    //    complete (200), proving the deadline path does not break normal flow.
    let resp = client
        .post(&url)
        .header("x-lite-timeout", "10")
        .json(&json!({"input": 21}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "generous deadline must let it complete");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 42, "slow predict result must come back");

    unload_model(&base, "slow_model", "1").await;
}

/// gRPC unary deadline: a short `server.timeout` (no client grpc-timeout, no
/// client-side timeout) makes the SERVER return DEADLINE_EXCEEDED — exercising
/// the gRPC unary deadline wrap. (A client-sent `grpc-timeout` is also enforced
/// client-side by tonic as `Cancelled`, so it cannot isolate the server wrap
/// here; grpc-timeout parsing is covered by unit tests instead.)
#[cfg(unix)]
#[tokio::test]
async fn test_p_deadline_grpc_server_timeout() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("slow");
    let repo = dir.join("repo");
    write_slow_model(&repo, 5, 1);
    let server = ServerConfig::new(&repo)
        .timeout(1.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "slow_model", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    // No client timeout and no grpc-timeout: the client waits, so the server's
    // own 1s deadline wrap must surface DEADLINE_EXCEEDED (5s predict > 1s).
    let req = tonic::Request::new(InferRequest {
        model_name: "slow_model".to_string(),
        version: "1".to_string(),
        data: br#"{"input":21}"#.to_vec().into(),
        headers: HashMap::new(),
        ..Default::default()
    });
    let status = client
        .infer(req)
        .await
        .expect_err("must error — worker outlives the server timeout");
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "server timeout must yield DEADLINE_EXCEEDED, got: {status}"
    );

    unload_model(&base, "slow_model", "1").await;
}

/// `batch_infer_impl` resolves the deadline
/// (crates/transport-grpc/src/grpc/mod.rs) and writes it into `meta.deadline_unix_ns` (482), but —
/// unlike unary `infer_impl` (307-323, which wraps `response_rx` in
/// `tokio::time::timeout(remaining(...))`) — its response wait is the bare
/// `client.send(internal_req).await` (crates/transport-grpc/src/grpc/mod.rs). So a BatchInfer
/// whose worker outlives `server.timeout` is NOT bounded server-side; the server
/// waits for the full worker run and returns Ok. This test sends a BatchInfer to
/// the 5s slow model under `server.timeout: 1.0` and asserts the server enforces
/// its own deadline (DEADLINE_EXCEEDED). It FAILS on the current code (returns Ok
/// after the worker completes).
#[cfg(unix)]
#[tokio::test]
async fn test_p_deadline_grpc_batch_infer_must_enforce_server_timeout() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::BatchInferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("slow");
    let repo = dir.join("repo");
    write_slow_model(&repo, 5, 1);
    let server = ServerConfig::new(&repo)
        .timeout(1.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "slow_model", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    // No client timeout / grpc-timeout: only the server's 1s deadline can bound
    // the call. The 5s predict outlives it, so a wrapped wait must surface
    // DEADLINE_EXCEEDED. Today batch_infer does not wrap → this returns Ok.
    let req = tonic::Request::new(BatchInferRequest {
        model_name: "slow_model".to_string(),
        version: "1".to_string(),
        items: vec![br#"{"input":21}"#.to_vec().into()],
        headers: HashMap::new(),
    });
    let status = client
        .batch_infer(req)
        .await
        .expect_err("batch_infer must be bounded by server.timeout like unary infer");
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "batch_infer should surface DEADLINE_EXCEEDED under server.timeout, got: {status}"
    );

    unload_model(&base, "slow_model", "1").await;
}

/// `bidi_stream_impl`'s cleanup block never sent
/// `build_stream_cancel` to the worker, unlike its siblings `stream_infer`
/// (crates/transport-grpc/src/grpc/mod.rs) and `decoupled_infer` (1038-1039). A bidi client
/// dropping the RPC mid-session therefore orphaned the worker-side session
/// (compute slot held until model unload / worker shutdown). This test opens
/// a bidi stream, hard-drops the client while the fixture's `on_chunk` is
/// mid-sleep, and asserts the cancel reaches the worker: the fixture's
/// `on_close` (invoked exactly once per session, on close OR cancel) writes a
/// marker file. FAILS on unfixed code (no cancel → no `on_close` → no marker).
#[cfg(unix)]
#[tokio::test]
async fn test_p_flow_grpc_bidi_disconnect_propagates_cancel() {
    use lite_server::proto::liteserver as pb;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    let dir = TestDir::with_label("bidi");
    let marker = dir.join("cancel.marker");
    let repo = dir.join("repo");
    write_bidi_model(&repo, &marker);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "bidi_model", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    let (req_tx, req_rx) = tokio::sync::mpsc::channel::<pb::BidiChunk>(8);
    // Pre-queue BidiOpen BEFORE the RPC: the server's handler awaits the first
    // message before returning its Response, so the client future only resolves
    // once an open is already flowing (else both sides wait on each other).
    req_tx
        .send(pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
                model_name: "bidi_model".to_string(),
                version: "1".to_string(),
                initial_data: bytes::Bytes::from_static(b"{}"),
                sequence_id: None,
                ..Default::default()
            })),
        })
        .await
        .expect("queue BidiOpen failed");
    let mut resp = tokio::time::timeout(
        Duration::from_secs(10),
        client.bidi_stream(tonic::Request::new(
            tokio_stream::wrappers::ReceiverStream::new(req_rx),
        )),
    )
    .await
    .expect("bidi_stream RPC did not resolve within 10s")
    .expect("bidi_stream RPC failed")
    .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(5), resp.message())
        .await
        .expect("timed out waiting for bidi on_open reply")
        .expect("bidi stream errored before on_open reply")
        .expect("bidi stream closed before on_open reply");
    assert!(
        matches!(first.payload, Some(pb::bidi_chunk::Payload::Data(_))),
        "expected on_open data chunk, got: {:?}",
        first.payload
    );

    // Send one chunk; the fixture's on_chunk sleeps 5s, so the worker session
    // is still busy when the client vanishes below.
    req_tx
        .send(pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                data: bytes::Bytes::from_static(br#"{"input": 1}"#),
            })),
        })
        .await
        .expect("send BidiData failed");
    sleep(Duration::from_millis(500)).await; // ensure on_chunk is mid-sleep

    // Hard disconnect: dropping both halves makes tonic RST_STREAM the RPC.
    drop(req_tx);
    drop(resp);
    drop(client);

    // After on_chunk's sleep completes, the worker emits the reply chunk; the
    // server's forward on the dead response stream fails, its cleanup must
    // send StreamCancel, and the worker then runs on_close → marker file.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline && !marker.exists() {
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        marker.exists(),
        "worker never received StreamCancel: bidi on_close marker missing"
    );

    unload_model(&base, "bidi_model", "1").await;
}

/// half-close (HTTP bidi): when a gRPC bidi client ends its request
/// stream without sending an explicit `BidiClose`, the server must send
/// `StreamRequest::Close` to the worker so the input side is gracefully
/// terminated (rather than hanging until the forwarder's cleanup Cancel).
/// The fixture's `on_close` writes a marker — the test verifies it appears.
#[cfg(unix)]
#[tokio::test]
async fn test_d4_grpc_bidi_half_close_sends_close_to_worker() {
    use lite_server::proto::liteserver as pb;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    let dir = TestDir::with_label("halfclose");
    let repo = dir.join("repo");
    let marker = dir.join("halfclose.marker");
    write_model(
        &repo,
        "bidi_hc",
        "1",
        &format!(
            r#"from lite_server import LitAPI


class BidiHandler:
    def on_open(self, initial_data):
        return {{"opened": True}}

    def on_chunk(self, chunk):
        return {{"echo": chunk}}

    def on_close(self):
        with open("{marker}", "w") as f:
            f.write("closed")


class BidiAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {{"output": x}}

    def encode_response(self, output):
        return output

    def bidi_stream(self):
        return BidiHandler()
"#,
            marker = marker.to_string_lossy()
        ),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    );
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "bidi_hc", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    let (req_tx, req_rx) = tokio::sync::mpsc::channel::<pb::BidiChunk>(8);
    req_tx
        .send(pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
                model_name: "bidi_hc".to_string(),
                version: "1".to_string(),
                initial_data: bytes::Bytes::from_static(b"{}"),
                sequence_id: None,
                ..Default::default()
            })),
        })
        .await
        .expect("queue BidiOpen failed");
    let mut resp = tokio::time::timeout(
        Duration::from_secs(10),
        client.bidi_stream(tonic::Request::new(
            tokio_stream::wrappers::ReceiverStream::new(req_rx),
        )),
    )
    .await
    .expect("bidi_stream RPC did not resolve within 10s")
    .expect("bidi_stream RPC failed")
    .into_inner();

    // Read on_open response.
    let first = tokio::time::timeout(Duration::from_secs(5), resp.message())
        .await
        .expect("timed out waiting for on_open reply")
        .expect("bidi stream errored before on_open reply")
        .expect("bidi stream closed before on_open reply");
    assert!(
        matches!(first.payload, Some(pb::bidi_chunk::Payload::Data(_))),
        "expected on_open data chunk"
    );

    // Send one Data chunk so the worker has received input.
    req_tx
        .send(pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                data: bytes::Bytes::from_static(br#"{"chunk": 1}"#),
            })),
        })
        .await
        .expect("send BidiData failed");

    // Half-close: drop ONLY the sender. The receiver stays alive so the gRPC
    // stream signals end-of-stream (not RST_STREAM), and the server's
    // incoming_task must send Close for the worker.
    drop(req_tx);

    // The worker should receive Close and call on_close → marker written.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && !marker.exists() {
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        marker.exists(),
        "worker never received Close (on_close marker missing after client half-close)"
    );

    // Drain remaining responses (on_chunk echo + close frame).
    while let Ok(Ok(Some(_chunk))) =
        tokio::time::timeout(Duration::from_secs(3), resp.message()).await
    {
        // consume
    }
    drop(resp);
    drop(client);

    unload_model(&base, "bidi_hc", "1").await;
}

/// Real h2 end-to-end — dedicated server (h2c prior-knowledge via
/// hyper auto-detect) + reqwest prior-knowledge client, full-duplex roundtrip
/// through a `bidi_stream` echo model: Open → on_open Data; mid-stream Data →
/// echo Data; Close → terminal Close frame + body EOF.
#[cfg(unix)]
#[tokio::test]
async fn test_h2_bidi_prior_knowledge_full_duplex() {
    use lite_server::proto::liteserver as pb;
    use lite_server::streaming::lpm;
    let dir = TestDir::with_label("h2bidi");
    let repo = dir.join("repo");
    write_model(
        &repo,
        "h2bidi",
        "1",
        r#"from lite_server import LitAPI


class BidiHandler:
    def on_open(self, initial_data):
        return {"opened": True}

    def on_chunk(self, chunk):
        return {"echo": chunk}

    def on_close(self):
        pass


class BidiAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output

    def bidi_stream(self):
        return BidiHandler()
"#,
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    );
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "h2bidi", "1").await;

    // h2 prior-knowledge client with a live, streamed request body.
    // (reqwest's wrap_stream needs a Sync stream; poll the tokio mpsc
    // receiver through a mutex — poll_recv never blocks.)
    let (body_tx, body_rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(8);
    let body_rx = std::sync::Arc::new(std::sync::Mutex::new(body_rx));
    let body_stream = futures::stream::poll_fn(move |cx| body_rx.lock().unwrap().poll_recv(cx));
    let client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .unwrap();
    // Full-duplex bootstrap: the client MUST start streaming the
    // body immediately — the server awaits the first LPM frame (bounded by
    // server.timeout) before committing the 200, so queue BidiOpen up front.
    body_tx
        .send(Ok(lpm::encode_frame(&pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
                initial_data: bytes::Bytes::from_static(b"{}"),
                ..Default::default()
            })),
        })))
        .await
        .unwrap();
    let resp = client
        .post(format!("{}/v2/models/h2bidi/bidi", base))
        .header("content-type", "application/x-lite-bidi")
        .body(reqwest::Body::wrap_stream(body_stream))
        .send()
        .await
        .expect("h2 bidi POST failed");
    assert_eq!(resp.status(), 200, "h2 bidi must accept the session");
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "application/x-lite-bidi"
    );
    assert_eq!(resp.version(), reqwest::Version::HTTP_2, "must be real h2");

    // Read one LPM frame from the response stream (10s budget).
    async fn read_frame(
        stream: &mut (impl futures::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Unpin),
        buf: &mut bytes::BytesMut,
    ) -> pb::BidiChunk {
        use futures::StreamExt;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(Some(c)) = lpm::try_decode_frame(buf) {
                return c;
            }
            let next = tokio::time::timeout_at(deadline, stream.next())
                .await
                .expect("timed out waiting for LPM frame")
                .expect("response stream ended before frame");
            buf.extend_from_slice(&next.expect("response stream error"));
        }
    }

    let mut resp_stream = resp.bytes_stream();
    let mut buf = bytes::BytesMut::new();

    // 1. The queued Open → on_open Data frame.
    let f = read_frame(&mut resp_stream, &mut buf).await;
    match f.payload {
        Some(pb::bidi_chunk::Payload::Data(d)) => {
            assert!(String::from_utf8_lossy(&d.data).contains("opened"));
        }
        other => panic!("expected on_open Data frame, got {other:?}"),
    }
    assert!(f.stream_id.starts_with("http-bidi-"));

    // 2. Full-duplex: Data sent mid-stream → echo Data frame.
    body_tx
        .send(Ok(lpm::encode_frame(&pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                data: bytes::Bytes::from_static(br#"{"chunk": 1}"#),
            })),
        })))
        .await
        .unwrap();
    let f = read_frame(&mut resp_stream, &mut buf).await;
    match f.payload {
        Some(pb::bidi_chunk::Payload::Data(d)) => {
            assert!(String::from_utf8_lossy(&d.data).contains("echo"));
        }
        other => panic!("expected echo Data frame, got {other:?}"),
    }

    // 3. Close → terminal Close frame, then body EOF.
    body_tx
        .send(Ok(lpm::encode_frame(&pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Close(pb::BidiClose {})),
        })))
        .await
        .unwrap();
    let f = read_frame(&mut resp_stream, &mut buf).await;
    assert!(
        matches!(f.payload, Some(pb::bidi_chunk::Payload::Close(_))),
        "expected terminal Close frame, got {:?}",
        f.payload
    );
    {
        use futures::StreamExt;
        while let Some(item) = tokio::time::timeout(Duration::from_secs(5), resp_stream.next())
            .await
            .expect("timed out waiting for response EOF")
        {
            buf.extend_from_slice(&item.expect("response stream error"));
        }
        assert!(
            lpm::try_decode_frame(&mut buf).ok().flatten().is_none(),
            "no frames after terminal Close"
        );
    }

    unload_model(&base, "h2bidi", "1").await;
}

//
// Tensor-bytes consistency: h2 bidi initial_data Content-Type dispatch
//

/// Shared fixture for the dispatch tests: a bidi model whose `on_open`
/// reports how the worker dispatched the initial_data (raw bytes vs parsed
/// JSON), so the test can assert the Rust/Python dispatch agreement.
#[cfg(unix)]
async fn start_h2_bidi_ct_server(tag: &str) -> (String, RunningServer) {
    let dir = TestDir::with_label(tag);
    let repo = dir.join("repo");
    write_h2_bidi_model(&repo);
    let server = ServerConfig::new(&repo)
        .threads(2)
        .load_models(&["h2bidi"])
        .start_in(dir)
        .await;
    server.wait_model_ready("h2bidi").await;
    let base = server.http_url();
    (base, server)
}

/// POST a single LPM BidiOpen frame with a static body (frame + END_STREAM)
/// and the given Content-Type; returns the raw response.
#[cfg(unix)]
async fn h2_bidi_open(base: &str, ct: &str, initial_data: &'static [u8]) -> reqwest::Response {
    use lite_server::proto::liteserver as pb;
    use lite_server::streaming::lpm;
    let frame = lpm::encode_frame(&pb::BidiChunk {
        stream_id: String::new(),
        payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
            initial_data: bytes::Bytes::from_static(initial_data),
            ..Default::default()
        })),
    });
    reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .unwrap()
        .post(format!("{}/v2/models/h2bidi/bidi", base))
        .header("content-type", ct)
        .body(frame)
        .send()
        .await
        .expect("h2 bidi POST failed")
}

/// Read the first Data frame payload from an accepted bidi response.
#[cfg(unix)]
async fn h2_bidi_first_data(resp: reqwest::Response) -> Vec<u8> {
    use futures::StreamExt;
    use lite_server::proto::liteserver as pb;
    use lite_server::streaming::lpm;
    let mut stream = resp.bytes_stream();
    let mut buf = bytes::BytesMut::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(Some(c)) = lpm::try_decode_frame(&mut buf) {
            match c.payload {
                Some(pb::bidi_chunk::Payload::Data(d)) => return d.data.to_vec(),
                other => panic!("expected on_open Data frame, got {other:?}"),
            }
        }
        let next = tokio::time::timeout_at(deadline, stream.next())
            .await
            .expect("timed out waiting for LPM frame")
            .expect("response stream ended before frame");
        buf.extend_from_slice(&next.expect("response stream error"));
    }
}

/// JSON Content-Type + malformed initial_data → 400 before the
/// worker stream opens (a committed 200 would prove the worker opened).
#[cfg(unix)]
#[tokio::test]
async fn test_h2_bidi_initial_data_invalid_json_ct_400() {
    let (base, _server) = start_h2_bidi_ct_server("badjson").await;

    let resp = h2_bidi_open(&base, "application/json", b"{not-json").await;
    assert_eq!(
        resp.status(),
        400,
        "malformed JSON initial_data must be rejected at the edge"
    );
    let body: Value = resp.json().await.unwrap();
    let msg = body["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("invalid JSON in BidiOpen initial_data"),
        "error must name the initial_data validation, got: {msg}"
    );
}

/// Pin: the framing Content-Type is treated as absent (JSON
/// default), so malformed JSON under application/x-lite-bidi must ALSO 400 —
/// without the mirror rule this would slip through as "raw".
#[cfg(unix)]
#[tokio::test]
async fn test_h2_bidi_initial_data_framing_ct_invalid_json_400() {
    let (base, _server) = start_h2_bidi_ct_server("framing").await;

    let resp = h2_bidi_open(&base, "application/x-lite-bidi", b"\xff\xfe garbage").await;
    assert_eq!(
        resp.status(),
        400,
        "framing CT must keep JSON-default dispatch, got {}",
        resp.status()
    );
}

/// Application/octet-stream + arbitrary bytes → no validation, the
/// worker receives raw bytes (Python raw branch).
#[cfg(unix)]
#[tokio::test]
async fn test_h2_bidi_initial_data_octet_stream_raw_passthrough() {
    let (base, _server) = start_h2_bidi_ct_server("raw").await;

    let resp = h2_bidi_open(&base, "application/octet-stream", b"\x00\x01\x02").await;
    assert_eq!(resp.status(), 200, "raw CT must skip JSON validation");
    let data = h2_bidi_first_data(resp).await;
    let v: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(
        v["kind"], "bytes",
        "worker must receive raw bytes, got: {v}"
    );
    assert_eq!(v["len"], 3, "all 3 bytes must arrive, got: {v}");

    unload_model(&base, "h2bidi", "1").await;
}

/// Pin: empty initial_data with a JSON Content-Type is legal —
/// Python maps it to {} — and must not be rejected by the Rust validation.
#[cfg(unix)]
#[tokio::test]
async fn test_h2_bidi_initial_data_empty_skips_validation() {
    let (base, _server) = start_h2_bidi_ct_server("empty").await;

    let resp = h2_bidi_open(&base, "application/json", b"").await;
    assert_eq!(
        resp.status(),
        200,
        "empty initial_data must skip validation, got {}",
        resp.status()
    );
    let data = h2_bidi_first_data(resp).await;
    let v: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(
        v["kind"], "json",
        "Python must map empty payload to {{}} (json branch), got: {v}"
    );
    assert_eq!(v["value"], json!({}), "empty payload maps to empty object");

    unload_model(&base, "h2bidi", "1").await;
}

/// gRPC bidi parity: a bidi stream whose
/// client never sends the opening message must be recovered instead of
/// hanging the handler unbounded. The first-message wait is bounded by a
/// CLIENT-specified deadline only (server.timeout must not cut bidi, same
/// gating as stream_deadline); a silent client is reclaimed by the always-on
/// decoupled idle budget. With `decoupled_idle_timeout_secs: 2.0`,
/// `server.timeout: 30.0` (must NOT fire) and no client `grpc-timeout`, the
/// RPC fails with `DeadlineExceeded` at ~2s.
#[tokio::test]
async fn test_grpc_bidi_first_message_timeout() {
    use lite_server::proto::liteserver as pb;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    let dir = TestDir::with_label("bidi");
    let marker = dir.join("fmto.marker");
    let repo = dir.join("repo");
    write_bidi_model(&repo, &marker);
    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .extra_server_yaml("  decoupled_idle_timeout_secs: 2.0\n")
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "bidi_model", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    // Withhold the opening message: the client never sends BidiOpen, so the
    // server's handler blocks on `stream.message()` until the deadline fires.
    let (_withhold_tx, req_rx) = tokio::sync::mpsc::channel::<pb::BidiChunk>(8);
    let started = std::time::Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        client.bidi_stream(tonic::Request::new(
            tokio_stream::wrappers::ReceiverStream::new(req_rx),
        )),
    )
    .await
    .expect("bidi_stream RPC did not resolve within 10s");
    let elapsed = started.elapsed();
    let status = outcome.expect_err(
        "bidi_stream must fail with DeadlineExceeded when the opening message is withheld",
    );
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "expected DeadlineExceeded, got: {status}"
    );
    assert!(
        elapsed >= Duration::from_millis(1500) && elapsed <= Duration::from_secs(6),
        "first-message timeout should fire ~2s after the RPC, got {elapsed:?}"
    );
}

/// WebSocket parity: a WebSocket client that upgrades but never sends
/// the first message must be closed after `server.timeout`, not held open
/// forever. With `server.timeout: 2.0`, the server's first-message recv is
/// bounded by the idle budget and the socket is closed.
#[tokio::test]
async fn test_ws_first_message_timeout() {
    use futures::StreamExt;
    let dir = TestDir::with_label("wsfmto");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .timeout(2.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "test_model", "1").await;

    let ws_url = server.ws_url("/v2/models/test_model/stream");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WS connect failed");
    // Withhold the first message: the server must close the socket after the
    // ~2s first-message idle budget fires.
    let started = std::time::Instant::now();
    let outcome = tokio::time::timeout(Duration::from_secs(8), ws.next()).await;
    let elapsed = started.elapsed();
    // ws.next() resolves (None / Close / Error) once the server closes.
    assert!(
        outcome.is_ok(),
        "server should close the idle WS within 8s (first-message timeout)"
    );
    assert!(
        elapsed >= Duration::from_millis(1500) && elapsed <= Duration::from_secs(6),
        "first-message timeout should fire ~2s after upgrade, got {elapsed:?}"
    );
}

/// Feature gating: with the route-gated features off, the corresponding
/// routes are unmounted (404 via route_fallback), while always-on routes stay up.
#[tokio::test]
async fn test_feature_toggles_unmount_routes() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .extra_yaml("features:\n  timeline: false\n  alerts: false\n  version_compare: false\n  streaming: false\n  sse: false\n  websocket_streaming: false\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "test_model", "1").await;

    let client = reqwest::Client::new();
    // Sanity: an always-on route still answers (server is up and routing).
    assert_eq!(
        client
            .get(format!("{}/health", base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // timeline / alerts / version_compare unmounted → 404.
    assert_eq!(
        client
            .get(format!("{}/metrics/timeline", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{}/metrics/timeline/test_model", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{}/metrics/alerts", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{}/v2/models/test_model/compare", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    // streaming off → SSE + WS routes unmounted → 404.
    assert_eq!(
        client
            .post(format!("{}/v2/models/test_model/events", base))
            .json(&json!({"input": 1}))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{}/v2/models/test_model/stream", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
}

/// grpc_streaming gating: with grpc_streaming off, the three streaming
/// RPCs return UNIMPLEMENTED before admission. stream_infer is exercised here;
/// batch_infer (unary) is ungated and unaffected.
#[tokio::test]
async fn test_grpc_streaming_disabled_returns_unimplemented() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::StreamInferRequest;
    use std::collections::HashMap;
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .extra_yaml("features:\n  grpc_streaming: false\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, MODEL, "1").await;

    let mut client = LiteServerClient::connect(server.grpc_url())
        .await
        .expect("gRPC client must connect");

    let req = StreamInferRequest {
        model_name: MODEL.to_string(),
        version: "1".to_string(),
        data: bytes::Bytes::from(serde_json::to_vec(&json!({"input": 2})).unwrap()),
        headers: HashMap::new(),
        ..Default::default()
    };
    let status = client
        .stream_infer(req)
        .await
        .expect_err("stream_infer must return Unimplemented when grpc_streaming=false");
    assert_eq!(
        status.code(),
        tonic::Code::Unimplemented,
        "expected Unimplemented, got: {status}"
    );
}

/// cache_registry: on graceful shutdown the registry snapshot is written;
/// on restart it is consumed. Boot a server with `cache_registry: true`, load +
/// activate a version, SIGTERM, assert the snapshot file pins the version, then
/// restart and confirm the server boots cleanly (restore ran).
#[cfg(unix)]
#[tokio::test]
async fn test_cache_registry_snapshots_and_restores() {
    let dir = TestDir::with_label("cache");
    let repo = dir.join("repo");
    write_model(
        &repo,
        "cm",
        "1",
        "from lite_server import LitAPI\nclass A(LitAPI):\n  def setup(self, d): pass\n  def decode_request(self, r): return r\n  def predict(self, x): return {\"out\": x}\n  def encode_response(self, o): return o\n",
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    );

    // --- Boot #1: load + activate, then graceful SIGTERM. ---
    let mut server = ServerConfig::new(&repo)
        .extra_server_yaml("  cache_registry: true\n")
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "cm", "1").await;
    // Explicitly activate so an active-version pin is recorded before shutdown.
    let activate = reqwest::Client::new()
        .post(format!("{}/v2/models/cm/versions/1/activate", base))
        .send()
        .await
        .expect("activate request failed");
    assert_eq!(activate.status(), 200, "activate failed");

    send_signal(&server, libc::SIGTERM);
    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(30))
        .await
        .expect("server did not exit on SIGTERM");
    assert!(
        status.success(),
        "cache_registry shutdown must exit cleanly"
    );
    let dir = server.into_dir();

    // --- The snapshot file must exist and pin cm → 1. ---
    let snap_path = repo.join(".lite-server-registry.json");
    let snap: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&snap_path).expect("snapshot file written"))
            .expect("snapshot is valid JSON");
    assert_eq!(
        snap["active_versions"]["cm"].as_str(),
        Some("1"),
        "snapshot must pin the active version: {snap}"
    );
    assert!(
        snap["models"]["cm"].is_object(),
        "snapshot must include the model strategy: {snap}"
    );

    // --- Boot #2 (restart): restore consumes the snapshot; server boots clean. ---
    let server2 = ServerConfig::new(&repo)
        .extra_server_yaml("  cache_registry: true\n")
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let health = reqwest::Client::new()
        .get(format!("{}/health", server2.http_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200, "server must boot after restore");
}

/// cache_registry regression: with `cache_registry` on, a pinned
/// (previously active) version that fails to load on restart suppresses
/// reconcile's auto-activate fallback. Boot #1 pins cm → v1; v1's model.py is
/// broken before boot #2. Observed defect: v2 loads fine but is never
/// activated, so the model cannot serve — while a cache_registry-less restart
/// auto-activates v2 and recovers by itself.
#[cfg(unix)]
#[tokio::test]
async fn test_cache_registry_stale_pin_blocks_auto_activation() {
    // Model cm with two healthy versions: v1 (to be pinned) and v2.
    let dir = TestDir::with_label("cachepin");
    let repo = dir.join("repo");
    let healthy_model = "from lite_server import LitAPI\nclass A(LitAPI):\n  def setup(self, d): pass\n  def decode_request(self, r): return r\n  def predict(self, x): return {\"out\": x}\n  def encode_response(self, o): return o\n";
    let model_config = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
    for v in ["1", "2"] {
        write_model(&repo, "cm", v, healthy_model, model_config);
    }

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .unwrap();

    // Poll /v2/models/cm until reconcile has loaded the given versions as Ready.
    async fn wait_versions(
        client: &reqwest::Client,
        base: &str,
        ready: &[&str],
        timeout_secs: u64,
    ) -> serde_json::Value {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
        loop {
            let resp = client
                .get(format!("{}/v2/models/cm/versions", base))
                .send()
                .await
                .unwrap();
            if resp.status() == 200 {
                let v: serde_json::Value = resp.json().await.unwrap();
                let versions = v["versions"].as_array().cloned().unwrap_or_default();
                let ready_ok = ready.iter().all(|want| {
                    versions
                        .iter()
                        .any(|x| x["version"] == *want && x["status"] == "ready")
                });
                if ready_ok {
                    return v;
                }
            }
            if std::time::Instant::now() > deadline {
                return client
                    .get(format!("{}/v2/models/cm/versions", base))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }

    // --- Boot #1: both versions healthy; activate v1; SIGTERM → snapshot pins cm → 1. ---
    let mut server = ServerConfig::new(&repo)
        .extra_server_yaml("  cache_registry: true\n")
        .grpc(true)
        .control_mode("all")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    wait_versions(&client, &base, &["1", "2"], 30).await;
    let activate = client
        .post(format!("{}/v2/models/cm/versions/1/activate", base))
        .send()
        .await
        .expect("activate request failed");
    assert_eq!(activate.status(), 200, "activate failed");
    send_signal(&server, libc::SIGTERM);
    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(30))
        .await
        .expect("server did not exit on SIGTERM");
    assert!(
        status.success(),
        "cache_registry shutdown must exit cleanly"
    );
    let dir = server.into_dir();

    // --- Break v1: the pinned version must fail to load on restart. ---
    std::fs::write(
        repo.join("cm").join("1").join("model.py"),
        "def setup(:", // SyntaxError → the worker fails at import.
    )
    .unwrap();

    // --- Boot #2: restore pins cm → 1; v1 load fails; v2 loads fine. ---
    let server2 = ServerConfig::new(&repo)
        .extra_server_yaml("  cache_registry: true\n")
        .grpc(true)
        .control_mode("all")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server2.http_url();
    let info = wait_versions(&client, &base, &["2"], 30).await;

    // The seeded pin points at the broken v1, but reconcile's auto-activate
    // fallback must still promote the healthy v2 — otherwise the model is
    // stuck unusable after a restart (the defect this test pins down).
    let v1 = info["versions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["version"] == "1")
        .expect("v1 registered after the failed load");
    assert_eq!(
        v1["status"], "failed",
        "v1 must be broken after the failed load"
    );
    assert_eq!(
        info["active_version"].as_str(),
        Some("2"),
        "auto-activate fallback must promote the healthy v2 (defect: stale pin blocks it)"
    );
    let infer = client
        .post(format!("{}/v2/models/cm/infer", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        infer.status(),
        200,
        "model must serve via the auto-activated healthy v2 (defect: routes to broken pin)"
    );
    let dir = server2.into_dir();

    // --- Contrast: the same repo without cache_registry auto-activates v2. ---
    let server3 = ServerConfig::new(&repo)
        .grpc(true)
        .control_mode("all")
        .threads(2)
        .start_in(dir)
        .await;
    let base2 = server3.http_url();
    let info3 = wait_versions(&client, &base2, &["2"], 30).await;
    assert_eq!(
        info3["active_version"].as_str(),
        Some("2"),
        "without cache_registry the restart must auto-activate the healthy v2"
    );
    let infer3 = client
        .post(format!("{}/v2/models/cm/infer", base2))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(infer3.status(), 200, "recovered model must serve");
}

// ===========================================================================
// Multi-platform / multi-version regression tests
// ===========================================================================

/// A gRPC port already taken at startup must fail fast with a startup error,
/// NOT wedge the server. With a model already loaded, `run()` unwinds on the
/// EADDRINUSE and the tokio Runtime drop deadlocks against the in-flight ZMQ
/// blocking task (the worker handshake poll): the process then lives on
/// forever with no error output and health never serving.
///
/// Reproduced manually: hog port 8001 + a loaded model → the server logs
/// "Starting gRPC", then neither exits nor serves; `sample` shows
/// lite-server-main stuck in `Runtime::drop → BlockingPool::shutdown` while a
/// tokio-rt-worker sits in `WorkerZmqClient::new → zmq_poll`.
#[tokio::test]
async fn test_grpc_port_conflict_fails_fast_not_wedge() {
    // Hold a real listener on an OS-assigned port so the gRPC bind conflicts
    // deterministically without releasing and rebinding a guessed port.
    let hog = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let grpc_port = hog.local_addr().unwrap().port();

    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let mut server = ServerConfig::new(&repo)
        .grpc_port(grpc_port)
        .load_models(&["test_model"])
        .orchestration_extra("  models:\n    - name: test_model\n      load_policy: all\n")
        .threads(2)
        .spawn_in(dir)
        .await;

    // The server must exit with a startup error inside the deadline instead of
    // deadlocking Runtime drop against the in-flight ZMQ handshake task.
    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(50))
        .await
        .expect(
            "server wedged on a gRPC port conflict: neither exited with an error \
             nor started serving — the Runtime drop deadlocked on the ZMQ \
             blocking task (port-conflict startup must fail fast)",
        );
    assert!(
        !status.success(),
        "server must exit non-zero on a gRPC port conflict; got {status:?}"
    );

    drop(hog);
}

/// Worker spawn must not depend on a `python` alias on PATH: Debian/Ubuntu
/// installs and many container base images ship only `python3` (no
/// `python-is-python3`). The interpreter is resolved by
/// `worker/launch.rs::python_launch_spec` via `resolve_python_interpreter`,
/// which prefers `python3`; a hardcoded `python` makes models fail to load.
#[cfg(unix)]
#[tokio::test]
async fn test_worker_spawn_works_with_python3_only_path() {
    use std::os::unix::fs::PermissionsExt;

    // A PATH that has `python3` but no `python`. We expose the host's python3
    // through a wrapper script rather than a symlink: CPython locates its venv
    // `pyvenv.cfg` from argv[0]'s directory, so a symlink placed in this temp
    // bin_dir would skip the venv (argv[0] = bin_dir/python3 → no pyvenv.cfg
    // nearby) and the worker would import-fail on `google.protobuf` for reasons
    // unrelated to the interpreter-name fallback under test. The wrapper execs
    // the real interpreter, so argv[0] points at it and site-packages load.
    let py_dir = TestDir::with_label("py3bin");
    let bin_dir = py_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let real_python = python_bin();
    let wrapper = bin_dir.join("python3");
    std::fs::write(
        &wrapper,
        format!("#!/bin/sh\nexec {} \"$@\"\n", real_python.display()),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&wrapper).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&wrapper, perms).unwrap();
    assert!(
        !bin_dir.join("python").exists(),
        "test setup broken: PATH dir must not provide a `python` alias"
    );

    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo)
        .load_models(&["test_model"])
        .orchestration_extra("  models:\n    - name: test_model\n      load_policy: all\n")
        .env("PATH", &bin_dir)
        .env("LITESERVER_PYTHON", &wrapper)
        // Worker imports resolve via the crate's python dir, exactly like
        // find_python_module_path sets PYTHONPATH in production.
        .env("PYTHONPATH", project_root().join("python"))
        .threads(2)
        .start_in(dir)
        .await;

    let base = server.http_url();
    assert!(
        wait_model_ready(&base, MODEL, 20).await,
        "model must become ready with only `python3` on PATH — the worker \
         spawn must not hardcode the `python` alias (Debian/Ubuntu ship no \
         python-is-python3)"
    );
}

/// `--log-level warning` — the spelling the benchmark harness uses
/// (benchmarks/scripts/run_liteserver.py) — must not break the server's own
/// log filter. tracing's EnvFilter accepts `warn`, not `warning`: the
/// lite_server directive is dropped with an "ignoring ... error parsing level
/// filter" line and the server's WARN logs go silent.
#[tokio::test]
async fn test_log_level_warning_is_accepted() {
    let dir = TestDir::with_label("loglvl");
    let repo = dir.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let mut server = ServerConfig::new(&repo)
        .arg("--log-level")
        .arg("warning")
        .threads(2)
        .start_in(dir)
        .await;

    // The filter parse happens at logging init, well inside this window.
    sleep(Duration::from_secs(6)).await;
    server.guard_mut().force_kill();

    let stderr = server.log_tail(50);
    assert!(
        !stderr.contains("error parsing level filter"),
        "`--log-level warning` must be accepted by the server log filter; \
         stderr contained: {}",
        stderr.lines().next().unwrap_or("(empty)")
    );
}

// — Strategy 1 e2e: after a health-check kill + respawn, the worker's
// bound ZMQ PAIR socket is REUSED (respawn does not create a new client).
//
// Decisive assertion routes through `get_zmq_clients` (a custom @route): under
// the pre-fix code the respawn replaces zmq_clients[key][0] with a fresh
// client whose `bind` collides (EEXIST) on the stable endpoint and dies, so
// the custom route errors; under Strategy 1 the slot keeps the original
// client whose bound socket accepts the new worker's reconnect, so the route
// succeeds. Unary /infer is routed via the inference_queue snapshot and would
// pass under both codes (the snapshot's client stays bound), so it is only a
// sanity check here — NOT decisive on its own.
#[cfg(unix)]
#[tokio::test]
async fn test_worker_respawn_after_health_check_kill_reuses_client() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);

    let server = ServerConfig::new(&repo)
        .metrics(true)
        .arg("--health-check-interval")
        .arg("0.5")
        .arg("--health-check-timeout")
        .arg("0.1")
        .arg("--health-check-kill-threshold")
        .arg("2")
        .arg("--ejection-error-threshold")
        .arg("1")
        .arg("--ejection-max-percent")
        .arg("100")
        .threads(2)
        .start_in(dir)
        .await;
    let server_repo = server.repo().to_path_buf();

    let base = server.http_url();
    load_model(&base, "route_model", "1").await;

    let client = reqwest::Client::new();

    // Freeze the worker. SIGSTOP (not SIGKILL) keeps the process alive so the
    // server's monitor does NOT observe a natural exit — the health-check
    // probe path must drive the kill + respawn via RespawnSignal, which is the
    // exact path under test.
    let original_pid =
        wait_for_repo_worker_pid(&server_repo, "route_model", Duration::from_secs(10))
            .await
            .expect("route_model worker must spawn");
    let _ = unsafe { libc::kill(original_pid, libc::SIGSTOP) };

    // Wait for the server to kill the frozen worker and respawn a replacement:
    // the respawns counter bumps (after mark_ready) and the original pid dies.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let body = match client
            .get(format!("{}/metrics", server.metrics_url().unwrap()))
            .send()
            .await
        {
            Ok(r) => r.text().await.unwrap_or_default(),
            Err(_) => String::new(),
        };
        let respawned = body.contains("liteserver_worker_respawns_total")
            && body.contains("reason=\"health_check\"");
        let gone = unsafe { libc::kill(original_pid, 0) } != 0;
        if respawned && gone {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "health-check kill+respawn did not occur within 30s \
                 (respawned={respawned}, original_pid_gone={gone})"
            );
        }
        sleep(Duration::from_millis(200)).await;
    }

    // A replacement worker with a different pid must come up.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let new_pid = loop {
        if let Some(p) = repo_worker_pid(&server_repo, "route_model") {
            if p != original_pid {
                break p;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("replacement route_model worker pid did not appear");
        }
        sleep(Duration::from_millis(200)).await;
    };
    assert_ne!(new_pid, original_pid);
    // Let the reused client + new connection settle.
    sleep(Duration::from_millis(300)).await;

    // DECISIVE — custom route dispatches via get_zmq_clients (the zmq_clients
    // map), not the inference_queue snapshot:
    // Pre-fix → slot holds the colliding/dead replacement client → non-200
    //   Strategy 1 → slot holds the reused original client → 200
    let resp = client
        .get(format!("{}/v2/models/route_model/status", base))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .expect("status route request failed");
    assert_eq!(
        resp.status(),
        200,
        "custom route (get_zmq_clients path) failed after respawn — \
         the worker client was not reused"
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model_loaded"], true);

    // SANITY — unary inference (inference_queue snapshot path).
    let resp = client
        .post(format!("{}/v2/models/route_model/infer", base))
        .json(&json!({"input": 5}))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .expect("infer request failed");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 10);
}

//
// Unary binary passthrough (media_type non-JSON → data verbatim)
//

/// A model that declares media_type=application/octet-stream and returns raw
/// bytes must have those bytes forwarded verbatim. Before the unary Ok
/// path JSON-parsed every response and collapsed non-JSON payloads to `{}`.
#[tokio::test]
async fn test_unary_binary_media_type_passthrough() {
    let server = boot_core_server(&["bin_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/bin_model/infer", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let ct = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap_or("").to_string())
        .unwrap_or_default();
    assert!(
        ct.starts_with("application/octet-stream"),
        "content-type should be application/octet-stream, got {ct:?}"
    );

    let body = resp.bytes().await.unwrap();
    let expected: Vec<u8> = (0u8..=255).collect();
    assert_eq!(
        body.as_ref(),
        expected.as_slice(),
        "binary payload must arrive byte-identical (0x00..0xFF)"
    );
}

/// Guard: the JSON path (media_type empty) must stay byte-identical,
/// including serde_json's sorted-key re-encode. Pins ord_model's response so
/// the passthrough change cannot silently alter the JSON path.
#[tokio::test]
async fn test_unary_json_response_byte_identical() {
    let server = boot_core_server(&["ord_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/ord_model/infer", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.unwrap();
    assert_eq!(
        text, r#"{"a":2,"z":1}"#,
        "JSON path must stay byte-identical"
    );
}

//
// tensor/bytes request (0.8.3) — Content-Type dispatch, error semantics
//

/// End-to-end: POST raw bytes (application/octet-stream) → worker receives
/// raw bytes → echoes length back. Proves the Content-Type dispatch chain
/// (ApiBody → do_infer → ZMQ → Python worker) is byte-native end-to-end.
#[tokio::test]
async fn test_unary_raw_bytes_request_passthrough() {
    let server = boot_core_server(&["raw_echo_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let raw_body: Vec<u8> = (0u8..=255).collect();
    let resp = client
        .post(format!("{}/v2/models/raw_echo_model/infer", base))
        .header("content-type", "application/octet-stream")
        .body(raw_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "raw bytes request must succeed");

    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["raw_len"], 256,
        "worker must receive all 256 raw bytes unchanged"
    );
}

/// Backward compat: missing Content-Type → default JSON. Uses the same
/// raw_echo_model but omits the content-type header.
#[tokio::test]
async fn test_unary_missing_content_type_defaults_json() {
    let server = boot_core_server(&["raw_echo_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/raw_echo_model/infer", base))
        .json(&json!({"input": 42}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        200,
        "JSON request without content-type must succeed"
    );
}

/// Content-Encoding on any inference route → 415.
#[tokio::test]
async fn test_unary_415_content_encoding() {
    let server = boot_core_server(&["raw_echo_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v2/models/raw_echo_model/infer", base))
        .header("content-type", "application/json")
        .header("content-encoding", "gzip")
        .body(r#"{"input": 1}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 415, "Content-Encoding must return 415");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "unsupported_media_type");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Content-Encoding"));
}

/// 8 MB JSON payload (> old 2 MB default) → 200 with new 64 MiB default.
#[tokio::test]
async fn test_unary_large_json_payload_8mb() {
    let server = boot_core_server(&["raw_echo_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Build an 8 MB JSON object.
    let mut large = String::from(r#"{"data":["#);
    // Each entry is ~8 bytes: "X,". We need ~1M entries for 8 MB.
    let entries = 1_000_000usize;
    large.reserve(entries * 8 + 10);
    for i in 0..entries {
        if i > 0 {
            large.push(',');
        }
        large.push_str(&i.to_string());
    }
    large.push_str("]}");

    let resp = client
        .post(format!("{}/v2/models/raw_echo_model/infer", base))
        .header("content-type", "application/json")
        .body(large)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        200,
        "8 MB JSON must succeed with new 64 MiB default body limit"
    );
}

/// Metrics endpoint must expose `lite_server_http_request_body_bytes`
/// with `content_type="json"` and `content_type="raw"` labels.
#[tokio::test]
async fn test_unary_metrics_body_bytes() {
    let server = boot_core_server(&["raw_echo_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Send one JSON request and one raw-bytes request.
    let _ = client
        .post(format!("{}/v2/models/raw_echo_model/infer", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();

    let raw_body: Vec<u8> = (0u8..=255).collect();
    let _ = client
        .post(format!("{}/v2/models/raw_echo_model/infer", base))
        .header("content-type", "application/octet-stream")
        .body(raw_body)
        .send()
        .await
        .unwrap();

    // Scrape metrics endpoint.
    let metrics_resp = client
        .get(format!("{}/metrics", base))
        .send()
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), 200);
    let metrics_text = metrics_resp.text().await.unwrap();

    // Histogram must be present.
    assert!(
        metrics_text.contains("lite_server_http_request_body_bytes"),
        "metrics must expose lite_server_http_request_body_bytes histogram\n{}",
        metrics_text.lines().take(5).collect::<Vec<_>>().join("\n")
    );
    // Both content_type labels must appear.
    assert!(
        metrics_text.contains(r#"content_type="json""#),
        "metrics must include json label"
    );
    assert!(
        metrics_text.contains(r#"content_type="raw""#),
        "metrics must include raw label"
    );
}

/// test_ensemble_accepts_json: HTTP ensemble + JSON walks the DAG
/// (parallel recall_a ∥ recall_b → serial merge; {x:5} → {out:10}). The
/// ensemble branch materializes Value from the validated JSON bytes — the
/// DAG must behave exactly as before the Content-Type dispatch change.
#[cfg(unix)]
#[tokio::test]
async fn test_ensemble_accepts_json() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_submodel(
        &repo,
        "echo",
        r#"        return {"out": x.get("x", 0) if isinstance(x, dict) else x}"#,
    );
    write_submodel(
        &repo,
        "summer",
        "        a = x.get(\"a\", 0)\n        b = x.get(\"b\", 0)\n        return {\"out\": a + b}",
    );
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: recall_a
      model: echo
      version: "1"
      inputs:
        x: "$request.x"
    - name: recall_b
      model: echo
      version: "1"
      inputs:
        x: "$request.x"
    - name: merge
      model: summer
      version: "1"
      inputs:
        a: "$recall_a.out"
        b: "$recall_b.out"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "echo", "1").await;
    load_model(&base, "summer", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/ensemble_model/infer", base))
        .json(&json!({"x": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "ensemble + JSON must succeed");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["out"], 10, "DAG merge must produce out=10, got {body}");
}

/// test_ensemble_binary_root_field_access_400: HTTP ensemble
/// + non-JSON Content-Type is now accepted as binary root input
/// (relaxed). However, field-level access (`$request.x`) on binary data is
/// rejected because bytes carry no field semantics.
#[cfg(unix)]
#[tokio::test]
async fn test_ensemble_binary_root_field_access_400() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_submodel(&repo, "echo", r#"        return {"out": x}"#);
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: only
      model: echo
      version: "1"
      inputs:
        x: "$request.x"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "echo", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/ensemble_model/infer", base))
        .header("content-type", "application/octet-stream")
        .body(vec![0u8, 1, 2, 3])
        .send()
        .await
        .unwrap();
    // Binary root input is accepted (relaxed), but field access
    // ($request.x) on binary → 400 (no field semantics on bytes).
    assert_eq!(
        resp.status(),
        400,
        "field access on binary root must be 400"
    );
    let body: Value = resp.json().await.unwrap();
    let msg = body["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("field"),
        "error must mention field extraction from binary, got: {msg}"
    );
}

/// Egress (inference.rs): a final-step binary output whose
/// media_type is not a valid HTTP header value must NOT panic the request
/// handler. The unary binary passthrough this egress mirrors
/// (crates/transport-http/src/http/handlers/inference.rs) builds the response with
/// `.body(...).map_err(AppError::Internal)`; the ensemble egress calls
/// `.unwrap()` on the same builder, so a worker-controlled media_type
/// containing CR/LF turns into a handler panic and the connection drops
/// without any response. Correct behavior (unary parity): a 500 response.
#[cfg(unix)]
#[tokio::test]
async fn test_audit_ensemble_binary_egress_invalid_media_type() {
    let test_dir = TestDir::with_label("repo");
    let repo = test_dir.join("repo");
    // Submodel declares a non-JSON media_type containing CR/LF (invalid in an
    // HTTP header value). Content is raw bytes, so the step output becomes
    // EnsembleValue::Binary and reaches the HTTP egress.
    let dir = repo.join("badmt/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.response import Response


class BadMtAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return b"payload"

    def encode_response(self, output):
        return Response(content=output, media_type="text/plain\r\nX-Injected: 1")
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: only
      model: badmt
      version: "1"
      inputs:
        x: "$request.x"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(test_dir).await;
    let base = server.http_url();
    load_model(&base, "badmt", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let client = reqwest::Client::new();
    let result = client
        .post(format!("{}/v2/models/ensemble_model/infer", base))
        .json(&json!({"x": 1}))
        .send()
        .await;
    let resp =
        result.expect("handler must not panic on invalid media_type — a response must come back");
    assert_eq!(
        resp.status(),
        500,
        "invalid media_type must map to 500 (unary passthrough parity), got {}",
        resp.status()
    );
}

/// Option A, full chain: image bytes → ensemble root (Binary) →
/// first layer receives raw bytes → JSON features → final layer → JSON out.
/// Pins root→first-layer binary passthrough AND mid-DAG Json flow together.
#[cfg(unix)]
#[tokio::test]
async fn test_ensemble_binary_root_to_json_chain() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    // vision: reports whether it received raw bytes and how many.
    write_submodel(
        &repo,
        "vision",
        "        return {\"features\": [len(x)] if isinstance(x, (bytes, bytearray)) else [], \"was_bytes\": isinstance(x, (bytes, bytearray))}",
    );
    // classifier: consumes the JSON features.
    write_submodel(
        &repo,
        "classifier",
        "        return {\"label\": \"cat\", \"wb\": x.get(\"wb\"), \"n\": len(x.get(\"feats\", []))}",
    );
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: vision
      model: vision
      version: "1"
      inputs:
        img: "$request"
    - name: classifier
      model: classifier
      version: "1"
      inputs:
        feats: "$vision.features"
        wb: "$vision.was_bytes"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "vision", "1").await;
    load_model(&base, "classifier", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let image: Vec<u8> = (0u8..=255).collect();
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/ensemble_model/infer", base))
        .header("content-type", "application/octet-stream")
        .body(image.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "binary root chain must succeed");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["label"], "cat");
    assert_eq!(
        body["wb"], true,
        "first layer must have received raw bytes, got: {body}"
    );
    assert_eq!(body["n"], 1, "features list must flow through, got: {body}");
}

/// Boundary: a step's binary output referenced by a downstream
/// step → 400 (binary must not flow between internal DAG steps; Option A
/// scope). Regression pin for the Option-B slope.
#[cfg(unix)]
#[tokio::test]
async fn test_ensemble_step_binary_output_referenced_downstream_400() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_binary_submodel(&repo, "binout");
    write_submodel(&repo, "echo", r#"        return {"out": x}"#);
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: produce
      model: binout
      version: "1"
      inputs:
        x: "$request.x"
    - name: consume
      model: echo
      version: "1"
      inputs:
        x: "$produce"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "binout", "1").await;
    load_model(&base, "echo", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/ensemble_model/infer", base))
        .json(&json!({"x": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        400,
        "referencing a binary step output downstream must be 400, got {}",
        resp.status()
    );
    let body: Value = resp.json().await.unwrap();
    let msg = body["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("binary step output"),
        "error must name the binary-flow boundary, got: {msg}"
    );
}

/// Final-step binary output → HTTP response passes the bytes and
/// content-type through verbatim (mirrors the unary passthrough).
#[cfg(unix)]
#[tokio::test]
async fn test_ensemble_final_binary_output_http_passthrough() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_binary_submodel(&repo, "binout");
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: only
      model: binout
      version: "1"
      inputs:
        x: "$request.x"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "binout", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/ensemble_model/infer", base))
        .json(&json!({"x": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let ct = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap_or("").to_string())
        .unwrap_or_default();
    assert!(
        ct.starts_with("application/octet-stream"),
        "final binary output must pass its content-type through, got {ct:?}"
    );
    let body = resp.bytes().await.unwrap();
    let expected: Vec<u8> = (0u8..=255).collect();
    assert_eq!(
        body.as_ref(),
        expected.as_slice(),
        "final binary output must arrive byte-identical"
    );
}

/// Regression pin (crates/transport-grpc/src/grpc/rpc/infer.rs): gRPC ensemble with malformed-JSON
/// `data` falls back to Binary (opaque bytes reach the first layer) instead
/// of the old silent `Value::Null` swallow.
#[cfg(unix)]
#[tokio::test]
async fn test_grpc_ensemble_malformed_json_becomes_binary() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    // probe: reports whether it received raw bytes and how many.
    write_submodel(
        &repo,
        "probe",
        "        return {\"was_bytes\": isinstance(x, (bytes, bytearray)), \"len\": len(x) if isinstance(x, (bytes, bytearray)) else -1}",
    );
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: only
      model: probe
      version: "1"
      inputs:
        data: "$request"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo)
        .timeout(30.0)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "probe", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let payload = b"\xff\xfe not json";
    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    let resp = client
        .infer(InferRequest {
            model_name: "ensemble_model".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from_static(payload),
            headers: HashMap::new(),
            ..Default::default()
        })
        .await
        .expect("malformed JSON gRPC ensemble input must not error")
        .into_inner();

    let got: Value = serde_json::from_slice(&resp.data).expect("response must be JSON");
    assert_eq!(
        got["was_bytes"], true,
        "malformed JSON must reach the first layer as raw bytes, got: {got}"
    );
    assert_eq!(
        got["len"].as_u64(),
        Some(payload.len() as u64),
        "all raw bytes must arrive, got: {got}"
    );
}

/// test_sse_raw_bytes_input: SSE + application/octet-stream →
/// the worker receives raw bytes (zero-round-trip applies to the SSE
/// path too — confirmed sse_infer_impl never reads JSON fields).
/// (test_sse_json_input is already covered by test_sse_streaming.)
#[tokio::test]
async fn test_sse_raw_bytes_input() {
    let server = boot_core_server(&["raw_echo_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let raw_body: Vec<u8> = (0u8..=255).collect();
    let resp = client
        .post(format!("{}/v2/models/raw_echo_model/events", base))
        .header("content-type", "application/octet-stream")
        .body(raw_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "SSE raw bytes request must succeed");
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(ct.contains("text/event-stream"), "expected SSE, got: {ct}");

    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE body did not close within 15s")
        .unwrap();
    assert!(
        body.contains("\"raw_len\": 256") || body.contains("\"raw_len\":256"),
        "worker must have received all 256 raw bytes; SSE body: {body}"
    );
}

/// test_unary_413_body_too_large (status assertion; structured
/// fields): a body over server.max_request_body_bytes → 413 with max_size,
/// and actual_size when Content-Length is known (e2e lock).
#[cfg(unix)]
#[tokio::test]
async fn test_unary_413_body_too_large() {
    let dir = TestDir::with_label("413");
    let repo = dir.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let server = ServerConfig::new(&repo)
        .extra_server_yaml("  max_request_body_bytes: 16\n")
        .threads(2)
        .start_in(dir)
        .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/whatever/infer", server.http_url()))
        .header("content-type", "application/octet-stream")
        .body(vec![b'x'; 64])
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        413,
        "body over the 16-byte limit must be 413"
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "payload_too_large");
    assert_eq!(body["error"]["max_size"], 16);
    assert_eq!(
        body["error"]["actual_size"], 64,
        "actual_size must be reported when Content-Length is known"
    );
}

//
// Triton Binary Tensor Data Extension
//

/// Ported from the kserve-master `test_infer_type.py:262` wire fixture (the same constant as
/// crates/transport-http/src/http/handlers/triton_binary_tests.rs): a 546B JSON header +
/// 14B binary tail, Σ binary_data_size = 8 + 6 = 14.
/// test_unary_triton_binary_e2e: a multi-tensor binary request → the worker-side
/// ctx.binary_data is split correctly in declaration order (the JSON-header dict goes into ctx.request).
#[cfg(unix)]
#[tokio::test]
async fn test_unary_triton_binary_e2e() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_triton_binary_split_model(&repo, "triton_split");

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "triton_split", "1").await;

    let mut body = KSERVE_E2E_HEAD.as_bytes().to_vec();
    body.extend_from_slice(KSERVE_E2E_TAIL);
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/triton_split/infer"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", "546")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "e2e 多 tensor 二进制必须成功");
    let v: Value = resp.json().await.unwrap();
    assert_eq!(
        v["binary_data"]["input2"],
        json!([4, 0, 0, 0, 116, 101, 115, 116]),
        "input2 = 4B 长度前缀 + \"test\""
    );
    assert_eq!(
        v["binary_data"]["input3"],
        json!([205, 60, 102, 64, 102, 66]),
        "input3 = 3×FP16 LE"
    );
    assert!(
        v["binary_data"].get("input1").is_none(),
        "JSON data 的 input 不进 binary_data"
    );
}

/// test_unary_triton_binary_byte_identical: end-to-end bytes are unchanged — the binary tail
/// concatenated in declaration order equals the original wire tail byte-for-byte (header byte
/// fidelity is locked by the extractor unit test /echo-bytes).
#[cfg(unix)]
#[tokio::test]
async fn test_unary_triton_binary_byte_identical() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_triton_binary_echo_model(&repo, "triton_echo");

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "triton_echo", "1").await;

    let mut body = KSERVE_E2E_HEAD.as_bytes().to_vec();
    body.extend_from_slice(KSERVE_E2E_TAIL);
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/triton_echo/infer"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", "546")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let echoed = resp.bytes().await.unwrap();
    assert_eq!(
        echoed.as_ref(),
        KSERVE_E2E_TAIL,
        "二进制尾(input2=8B + input3=6B,声明顺序)端到端逐字节不变"
    );
}

/// test_unary_triton_binary_metrics: content_type="triton_binary"
/// count +1.
#[cfg(unix)]
#[tokio::test]
async fn test_unary_triton_binary_metrics() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_triton_binary_echo_model(&repo, "triton_echo");

    let server = ServerConfig::new(&repo)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "triton_echo", "1").await;

    let mut body = KSERVE_E2E_HEAD.as_bytes().to_vec();
    body.extend_from_slice(KSERVE_E2E_TAIL);
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/triton_echo/infer"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", "546")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let scrape = client
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let count = body_bytes_count(&scrape, "triton_binary");
    assert_eq!(count, 1, "triton_binary count 必须 +1,metrics:\n{scrape}");
}

/// test_unary_triton_binary_400_mismatch: a Σ mismatch end-to-end → 400 +
/// structured error body.
#[cfg(unix)]
#[tokio::test]
async fn test_unary_triton_binary_400_mismatch() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_triton_binary_echo_model(&repo, "triton_echo");

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "triton_echo", "1").await;

    // Σ = 14, but the tail provides only 10 bytes
    let mut body = KSERVE_E2E_HEAD.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 10]);
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/triton_echo/infer"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", "546")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "Σ 不匹配必须 400");
    let v: Value = resp.json().await.unwrap();
    assert!(
        v["error"].is_string(),
        "Triton 客户端(IHCL header → Kserve)的错误体必须扁平: {v}"
    );
}

/// test_kserve_flat_worker_error_e2e: envelope JSON + worker error → flat
/// error body (dispatched through the protocol layer).
#[cfg(unix)]
#[tokio::test]
async fn test_kserve_flat_worker_error_e2e() {
    let test_dir = TestDir::with_label("repo");
    let repo = test_dir.join("repo");
    let dir = repo.join("boom/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.exceptions import BadRequestError


class BoomAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        raise BadRequestError("invalid input value")
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(test_dir).await;
    let base = server.http_url();
    load_model(&base, "boom", "1").await;

    let client = reqwest::Client::new();
    // Envelope request (hit) → Kserve mode → worker error is flat
    let resp = client
        .post(format!("{base}/v2/models/boom/infer"))
        .json(&json!({"inputs": [{"name": "a", "shape": [1], "datatype": "FP32", "data": [1.0]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "worker 错误必须 400");
    let v: Value = resp.json().await.unwrap();
    assert!(v["error"].is_string(), "信封请求的错误体必须扁平,got: {v}");

    // Non-envelope free JSON (same worker) → OpenAI shape (regression)
    let resp = client
        .post(format!("{base}/v2/models/boom/infer"))
        .json(&json!({"prompt": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let v: Value = resp.json().await.unwrap();
    assert!(
        v["error"].is_object(),
        "非信封请求保持 OpenAI 形状,got: {v}"
    );
}

/// test_binary_data_output_e2e: request carries the binary_data_output flag →
/// response JSON header + binary tail + Inference-Header-Content-Length; client reassembly
/// yields matching values.
#[cfg(unix)]
#[tokio::test]
async fn test_binary_data_output_e2e() {
    let test_dir = TestDir::with_label("repo");
    let repo = test_dir.join("repo");
    // The worker returns a KServe envelope (FP32 output)
    let dir = repo.join("env_model/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class EnvAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {"outputs": [{"name": "out", "shape": [2], "datatype": "FP32", "data": [1.0, 2.0]}]}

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

    let server = ServerConfig::new(&repo).threads(2).start_in(test_dir).await;
    let base = server.http_url();
    load_model(&base, "env_model", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/env_model/infer"))
        .json(&json!({
            "id": "r1",
            "inputs": [{"name": "a", "shape": [1], "datatype": "FP32", "data": [1.0]}],
            "parameters": {"binary_data_output": true},
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "application/octet-stream"
    );
    let head_len: usize = resp
        .headers()
        .get("inference-header-content-length")
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.len() - head_len, 8, "二进制尾 = 2 × FP32(4B)");
    // Client reassembly: JSON header + binary tail → matching values
    let head: Value = serde_json::from_slice(&body[..head_len]).unwrap();
    assert_eq!(head["id"], "r1", "id 回显");
    assert_eq!(head["outputs"][0]["parameters"]["binary_data_size"], 8);
    let mut vals = Vec::new();
    for chunk in body[head_len..].chunks_exact(4) {
        let mut b = [0u8; 4];
        b.copy_from_slice(chunk);
        vals.push(f32::from_le_bytes(b));
    }
    assert_eq!(vals, vec![1.0, 2.0], "客户端重组数值一致");

    // No flag → existing passthrough (JSON envelope verbatim)
    let resp = client
        .post(format!("{base}/v2/models/env_model/infer"))
        .json(&json!({
            "inputs": [{"name": "a", "shape": [1], "datatype": "FP32", "data": [1.0]}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("json"));
}

/// test_triton_binary_ensemble_rejects: ensemble + TritonBinary
/// → 400 with a clear message (container format must wait for Option B).
#[cfg(unix)]
#[tokio::test]
async fn test_triton_binary_ensemble_rejects() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_submodel(&repo, "echo", r#"        return {"out": x}"#);
    let ens_dir = repo.join("ensemble_model/1");
    std::fs::create_dir_all(&ens_dir).unwrap();
    std::fs::write(
        ens_dir.join("config.yaml"),
        r#"
ensemble:
  steps:
    - name: only
      model: echo
      version: "1"
      inputs:
        x: "$request.x"
"#,
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "echo", "1").await;
    load_model(&base, "ensemble_model", "1").await;

    let mut body = KSERVE_E2E_HEAD.as_bytes().to_vec();
    body.extend_from_slice(KSERVE_E2E_TAIL);
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/ensemble_model/infer"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", "546")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "ensemble 必须显式拒绝 TritonBinary");
    let v: Value = resp.json().await.unwrap();
    // Triton client (IHCL → Kserve) error body is flat
    let msg = v["error"].as_str().unwrap_or_default();
    assert!(
        msg.contains("Triton Binary"),
        "拒绝信息必须明确容器格式,got: {msg}"
    );
}

/// Reads the `lite_server_http_request_body_bytes_count{content_type=...}` counter from /metrics;
/// returns 0 when the series is missing.
fn body_bytes_count(body: &str, content_type: &str) -> u64 {
    let needle = format!("content_type=\"{content_type}\"");
    for line in body.lines() {
        if line.starts_with("lite_server_http_request_body_bytes_count{") && line.contains(&needle)
        {
            return line
                .rsplit_once(' ')
                .map(|(_, v)| v.trim().parse().unwrap_or(0))
                .unwrap_or(0);
        }
    }
    0
}

//
// KServe V2 management surface: /v2 metadata / health / model metadata / bare load
//

/// test_v2_server_metadata: /v2 → name/version/extensions including
/// binary_tensor_data.
#[tokio::test]
async fn test_v2_server_metadata() {
    let base = shared_base().await;
    let client = reqwest::Client::new();
    let resp = client.get(format!("{base}/v2")).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["name"], "lite-server");
    assert!(v["version"].as_str().is_some_and(|s| !s.is_empty()));
    let exts = v["extensions"].as_array().unwrap();
    assert!(
        exts.iter().any(|e| e == "binary_tensor_data"),
        "extensions 必须声明 binary_tensor_data: {v}"
    );
}

async fn fetch_json(
    client: &reqwest::Client,
    base: &str,
    path: &str,
) -> (reqwest::StatusCode, Value) {
    let resp = client.get(format!("{base}{path}")).send().await.unwrap();
    (resp.status(), resp.json().await.unwrap())
}

/// test_v2_health_paths: /v2/health/live and /v2/health/ready are **semantically identical**
/// to /livez and /readyz (alias routes to the same handler) — livez is always 200;
/// readyz's status and body match /readyz item by item (both are 503 when no model is loaded).
#[tokio::test]
async fn test_v2_health_paths() {
    let base = shared_base().await;
    let client = reqwest::Client::new();
    for path in ["/livez", "/v2/health/live"] {
        let resp = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), 200, "{path} must be 200");
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["status"], "alive", "{path} semantics == livez");
    }
    // Alias semantics: both the status code and body are identical (shared handler)
    let (s1, b1) = fetch_json(&client, &base, "/readyz").await;
    let (s2, b2) = fetch_json(&client, &base, "/v2/health/ready").await;
    assert_eq!(s1, s2, "/readyz 与 /v2/health/ready 状态码必须一致");
    assert_eq!(b1, b2, "/readyz 与 /v2/health/ready body 必须一致");
}

/// test_v2_model_metadata_spec_shape + versioned: spec shape —
/// name/platform/inputs/outputs are required, and there is no state field.
#[tokio::test]
async fn test_v2_model_metadata_spec_shape() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    for path in [
        format!("/v2/models/{MODEL}"),
        format!("/v2/models/{MODEL}/versions/1"),
    ] {
        let resp = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), 200, "{path} must be 200");
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["name"], MODEL);
        assert!(
            v["platform"].as_str().is_some_and(|p| !p.is_empty()),
            "platform 必填(兜底 custom 不空串): {v}"
        );
        assert!(v["inputs"].is_array(), "inputs 必填(可空数组): {v}");
        assert!(v["outputs"].is_array(), "outputs 必填(可空数组): {v}");
        assert!(
            v.get("state").is_none(),
            "state 不是 KServe 规范字段,不得返回: {v}"
        );
    }
    // Missing model → 404
    let resp = client
        .get(format!("{base}/v2/models/definitely-not-a-model"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

/// test_v2_bare_load_alias: bare load → loads the active version,
/// idempotent 200; no active → a clear error; response follows the KServe shape {"name","load":true}.
#[cfg(unix)]
#[tokio::test]
async fn test_v2_bare_load_alias() {
    let dir = TestDir::with_label("core");
    let repo = dir.join("repo");
    write_core_models(&repo);
    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // No active version → explicit error (404)
    let resp = client
        .post(format!("{base}/v2/repository/models/{MODEL}/load"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "无 active 版本必须明确报错");

    // After load + activate → idempotent 200 (repeated calls still 200, per KServe load semantics)
    load_model(&base, MODEL, "1").await;
    for _ in 0..2 {
        let resp = client
            .post(format!("{base}/v2/repository/models/{MODEL}/load"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "bare load 必须幂等 200");
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["name"], MODEL);
        assert_eq!(v["load"], true, "KServe 响应形状: {v}");
    }
}

/// test_new_routes_fallback_regression: after the new routes are registered, the original
/// fallback path behavior is locked — /v2/models/:m is now 200 (previously 404).
#[tokio::test]
async fn test_new_routes_fallback_regression() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    // The bare model path is no longer 404 (before registration it hit route_fallback)
    let resp = client
        .get(format!("{base}/v2/models/{MODEL}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "模型元数据路径必须已注册");
    // Bare path for a missing model → 404 (the route is registered, but the model does not exist)
    let resp = client
        .get(format!("{base}/v2/models/no-such-model"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

//
// Triton Generate extension
//

/// test_generate_unary_passthrough: /generate with the same request as /infer →
/// byte-identical response (alias semantics: unary is an infer alias with no gate).
#[tokio::test]
async fn test_generate_unary_passthrough() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    let body = json!({"input": 5});

    let infer = client
        .post(format!("{base}/v2/models/{MODEL}/infer"))
        .json(&body)
        .send()
        .await
        .unwrap();
    let generate = client
        .post(format!("{base}/v2/models/{MODEL}/generate"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(generate.status(), 200);
    assert_eq!(
        generate.bytes().await.unwrap(),
        infer.bytes().await.unwrap(),
        "/generate 必须与 /infer 响应 byte-identical(别名语义)"
    );
}

/// test_generate_stream_sse_envelope: each SSE event = data: <JSON>;
/// ending closes the connection (Generate style has no [DONE] — Triton behavior).
#[tokio::test]
async fn test_generate_stream_sse_envelope() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/{MODEL}/generate_stream"))
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "generate_stream 必须可开流");
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(ct.contains("text/event-stream"), "expected SSE, got {ct}");
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("generate_stream 响应必须在超时内关闭")
        .unwrap();
    assert!(body.contains("data:"), "SSE 事件必须存在: {body}");
    assert!(
        !body.contains("[DONE]"),
        "Generate 风格结束即连接关闭,无 [DONE] 标记: {body}"
    );
}

/// test_generate_stream_binary_flag_400: generate_stream + binary
/// flag → 400 (SSE text cannot carry binary; the same check as /events).
#[tokio::test]
async fn test_generate_stream_binary_flag_400() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/{MODEL}/generate_stream"))
        .json(&json!({
            "inputs": [{"name": "a", "shape": [1], "datatype": "FP32", "data": [1.0]}],
            "parameters": {"binary_data_output": true},
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "SSE 不能携带二进制输出");
    let v: Value = resp.json().await.unwrap();
    assert!(
        v["error"].is_object() || v["error"].is_string(),
        "结构化错误体必须存在: {v}"
    );
}

/// test_generate_stream_nonstream_worker + test_generate_stream_unary_untouched:
/// a non-streaming worker's generate_stream follows the same path and behavior as /events;
/// the non-streaming /infer response is a byte-identical regression check.
#[tokio::test]
async fn test_generate_stream_nonstream_worker_and_unary_untouched() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    let body = json!({"input": 3});

    // Non-streaming worker: generate_stream matches /events behavior (both 200 + SSE frames)
    let ev = client
        .post(format!("{base}/v2/models/{MODEL}/events"))
        .json(&body)
        .send()
        .await
        .unwrap();
    let gen = client
        .post(format!("{base}/v2/models/{MODEL}/generate_stream"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(ev.status(), 200, "/events 基线");
    assert_eq!(
        gen.status(),
        200,
        "非流式 worker 的 generate_stream 与 /events 同路径"
    );

    // Non-streaming /infer regression
    let infer = client
        .post(format!("{base}/v2/models/{MODEL}/infer"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(infer.status(), 200);
    let v: Value = infer.json().await.unwrap();
    assert_eq!(v["output"], 6, "非流式 /infer 必须不受 generate 影响");
}

/// test_generate_stream_legacy_events_untouched: /events' own format
/// regression — data: chunk + data: [DONE] (coexists with generate_stream, with a different frame format).
#[tokio::test]
async fn test_generate_stream_legacy_events_untouched() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/{MODEL}/events"))
        .json(&json!({"input": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("events 响应必须在超时内关闭")
        .unwrap();
    assert!(body.contains("data:"), "/events 帧必须存在: {body}");
    assert!(
        body.contains("[DONE]"),
        "/events 自有格式保持 [DONE] 终止: {body}"
    );
}

/// test_generate_stream_triton_binary_request: streaming + multi-tensor
/// Binary request combination — allowed (the Triton generate request schema is
/// model-defined; the server keeps its pass-through philosophy and worker semantics stay in the worker).
#[tokio::test]
async fn test_generate_stream_triton_binary_request() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();
    let head = r#"{"id":"g1","inputs":[{"name":"a","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":8}}]}"#;
    let mut body_bytes = head.as_bytes().to_vec();
    body_bytes.extend_from_slice(&[0u8, 1, 2, 3, 4, 5, 6, 7]);
    let resp = client
        .post(format!("{base}/v2/models/{MODEL}/generate_stream"))
        .header("content-type", "application/octet-stream")
        .header("inference-header-content-length", head.len().to_string())
        .body(body_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        200,
        "TritonBinary 请求组合必须透传(透传哲学)"
    );
}

/// test_generate_stream_mid_stream_error: mid-stream error → subsequent
/// data: carries the error JSON (Triton behavior: the HTTP status code is fixed by the first SSE
/// response, so the client must check every event — this caveat is documented).
#[cfg(unix)]
#[tokio::test]
async fn test_generate_stream_mid_stream_error() {
    let test_dir = TestDir::with_label("repo");
    let repo = test_dir.join("repo");
    let dir = repo.join("gen_err/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class GenErrAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    async def stream_predict(self, request, ctx):
        yield {"token": "hello"}
        raise ValueError("mid-stream boom")
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(test_dir).await;
    let base = server.http_url();
    load_model(&base, "gen_err", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v2/models/gen_err/generate_stream"))
        .json(&json!({"prompt": "hi"}))
        .send()
        .await
        .unwrap();
    // The HTTP status code is fixed by the first SSE response (200); the error is in a subsequent event (Triton behavior)
    assert_eq!(resp.status(), 200, "流中途错误不改变已固定的 HTTP 状态码");
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("generate_stream 响应必须在超时内关闭")
        .unwrap();
    assert!(
        body.contains("data: {\"token\":\"hello\"}"),
        "首个 chunk 正常: {body}"
    );
    assert!(
        body.contains("\"error\""),
        "流中途错误必须携带在后续 data: 事件内(Triton 行为): {body}"
    );
}

//
// openai-compact: the 5 /v1 endpoints
//

/// test_chat_completions_unary: non-streaming /v1/chat/completions →
/// chat-shaped JSON (choices/message).
#[cfg(unix)]
#[tokio::test]
async fn test_chat_completions_unary() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_openai_compat_model(&repo, "chat", false);

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "chat", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["object"], "chat.completion");
    assert_eq!(v["model"], "chat");
    assert_eq!(v["choices"][0]["message"]["content"], "echo:hi");
    assert_eq!(v["choices"][0]["message"]["role"], "assistant");
}

/// openai-compact dedicated auth gate: `openai_compact.auth` locks only the
/// 5 /v1 endpoints — missing key → 401 (OpenAI shape), Bearer passes; a wrong key is rejected;
/// the SSE arm passes through the gate too; v2 infer and /health stay 200 without a key (zero side effects).
#[cfg(unix)]
#[tokio::test]
async fn test_v1_gate_scoped_to_openai_compact() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_openai_compat_model(&repo, "chat", false);

    let server = ServerConfig::new(&repo)
        .host("0.0.0.0")
        .extra_yaml("openai_compact:\n  auth:\n    mode: key\n    key: authorization\n    value: sk-integration-secret\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "chat", "1").await;

    let client = reqwest::Client::new();

    // 1. /v1/chat/completions: missing key → 401 OpenAI shape; Bearer → 200 echo.
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["error"]["type"], "authentication_error");
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("missing API key"),
        "缺 header 文案:{}",
        v["error"]["message"]
    );

    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .header("authorization", "Bearer sk-integration-secret")
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "echo:hi");

    // 2. Wrong key → 401; stream:true is also intercepted by the gate (before the worker).
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .header("authorization", "Bearer wrong")
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "错 key 必须拒绝");

    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": true,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "SSE 臂同样过门(worker 前拦截)");

    // 3. /v1/models missing key → 401 (the OpenAI SDK hits it first; the list endpoint has no
    // model context, so per-model policies.auth cannot cover it); with a key → 200 list.
    let resp = client
        .get(format!("{base}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "/v1/models 也要 key");
    let resp = client
        .get(format!("{base}/v1/models"))
        .header("authorization", "Bearer sk-integration-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["object"], "list");

    // 4. Boundary: non-/v1 endpoints are unaffected — v2 infer and /health stay 200 without a key.
    let resp = client
        .post(format!("{base}/v2/models/chat/infer"))
        .json(&json!({"input": 5}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "v2 infer 不受 openai_compact.auth 影响");
    let resp = client.get(format!("{base}/health")).send().await.unwrap();
    assert_eq!(resp.status(), 200, "health 不受影响");
}

/// test_chat_completions_sse: stream: true → data: {json} per chunk
/// + data: [DONE]; the connection terminates normally.
#[cfg(unix)]
#[tokio::test]
async fn test_chat_completions_sse() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_openai_compat_model(&repo, "chat", true);

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "chat", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": true,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(ct.contains("text/event-stream"), "expected SSE, got {ct}");
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE 响应必须在超时内关闭")
        .unwrap();
    assert!(
        body.contains("data: {\"id\""),
        "逐 chunk 帧必须存在: {body}"
    );
    assert!(
        body.contains("\"chat.completion.chunk\""),
        "chunk 对象形状: {body}"
    );
    assert!(
        body.contains("data: [DONE]"),
        "OpenAI SSE 以 [DONE] 终止: {body}"
    );
}

/// test_completions_echo + test_embeddings: /v1/completions and
/// /v1/embeddings pass through to the worker (the translation layer is on the worker side).
#[cfg(unix)]
#[tokio::test]
async fn test_completions_and_embeddings() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    write_openai_compat_model(&repo, "chat", false);

    let server = ServerConfig::new(&repo).threads(2).start_in(dir).await;
    let base = server.http_url();
    load_model(&base, "chat", "1").await;

    let client = reqwest::Client::new();
    // completions
    let resp = client
        .post(format!("{base}/v1/completions"))
        .json(&json!({"model": "chat", "prompt": "hi"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["object"], "text_completion");
    assert_eq!(v["choices"][0]["text"], "echo:hi");
    // embeddings
    let resp = client
        .post(format!("{base}/v1/embeddings"))
        .json(&json!({"model": "chat", "input": "hi"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["object"], "list");
    assert_eq!(v["data"][0]["embedding"], json!([0.1, 0.2]));
}

/// test_v1_models_list + test_v1_models_retrieve: /v1/models lists the registered
/// model names; /v1/models/{model} returns a single-model object; missing → 404 OpenAI shape.
#[tokio::test]
async fn test_v1_models_list_and_retrieve() {
    let server = boot_core_server(&["test_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{base}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["object"], "list");
    let ids: Vec<&str> = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(ids.contains(&MODEL), "/v1/models 必须含 {MODEL}: {v}");

    let resp = client
        .get(format!("{base}/v1/models/{MODEL}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["id"], MODEL);
    assert_eq!(v["object"], "model");

    // Missing → 404 OpenAI shape (dispatched through the protocol layer)
    let resp = client
        .get(format!("{base}/v1/models/no-such-model"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    let v: Value = resp.json().await.unwrap();
    assert!(v["error"].is_object(), "OpenAI 错误形状: {v}");
}

/// test_v1_404_model_not_found: missing model → 404 + OpenAI error shape.
#[tokio::test]
async fn test_v1_404_model_not_found() {
    let base = shared_base().await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "definitely-not-a-model",
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "不存在的模型必须 404");
    let v: Value = resp.json().await.unwrap();
    assert!(v["error"].is_object(), "OpenAI 错误形状: {v}");
}

/// test_v1_mid_stream_error: mid-stream error → subsequent data: carries error
/// JSON (OpenAI SSE convention).
#[cfg(unix)]
#[tokio::test]
async fn test_v1_mid_stream_error() {
    let test_dir = TestDir::with_label("repo");
    let repo = test_dir.join("repo");
    let dir = repo.join("chat/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.helpers.openai import build_chat_chunk


class ErrAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    async def stream_predict(self, x, ctx):
        yield build_chat_chunk("hel", model="chat")
        raise ValueError("mid-stream boom")
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    let server = ServerConfig::new(&repo).threads(2).start_in(test_dir).await;
    let base = server.http_url();
    load_model(&base, "chat", "1").await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/v1/chat/completions"))
        .json(&json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": true,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "HTTP 状态码由首个 SSE 响应固定");
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE 响应必须在超时内关闭")
        .unwrap();
    assert!(body.contains("data: {\"id\""), "首个 chunk 正常: {body}");
    assert!(
        body.contains("\"error\""),
        "流中途错误必须携带在后续 data: 事件内(OpenAI SSE 惯例): {body}"
    );
}

//
// feature=telemetry: traceparent end-to-end propagation + SIGTERM flush
//

#[cfg(all(unix, feature = "telemetry"))]
const TP_TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
#[cfg(all(unix, feature = "telemetry"))]
const TP_VALUE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// HTTP: for a request carrying traceparent, the RequestMeta.headers the worker receives must
/// contain a traceparent with the same trace-id (end-to-end evidence of the propagator
/// extract→inject chain). SIGTERM: with telemetry enabled the process must exit cleanly within the
/// window (force_flush is bounded, with no #2715 deadlock).
#[cfg(all(unix, feature = "telemetry"))]
#[tokio::test]
async fn test_telemetry_traceparent_e2e_and_sigterm_flush_http() {
    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    integration_models::write_tp_echo_repo(&repo);

    let mut server = ServerConfig::new(&repo)
        .timeout(10.0)
        .grpc(true)
        .extra_yaml("telemetry:\n  enabled: true\n  otlp_endpoint: \"http://127.0.0.1:4319\"\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "tp_echo", "1").await;

    // HTTP: traceparent header → the trace-id echoed by the worker must match.
    let resp = reqwest::Client::new()
        .post(format!("{}/v2/models/tp_echo/infer", base))
        .header("content-type", "application/json")
        .header("traceparent", TP_VALUE)
        .body(r#"{"x":1}"#)
        .send()
        .await
        .expect("http infer");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    let echoed = body["tp"].as_str().unwrap_or("");
    assert!(
        echoed.contains(TP_TRACE_ID),
        "worker 收到的 traceparent 须含入站 trace-id {TP_TRACE_ID}; got: {echoed:?}"
    );

    // SIGTERM: graceful exit with telemetry enabled (force_flush is bounded, no deadlock).
    send_signal(&server, libc::SIGTERM);
    let exited = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(15))
        .await
        .is_some();
    assert!(exited, "telemetry 开启时 SIGTERM 须有界退出(flush 不死锁)");
}

/// gRPC: metadata traceparent → the same propagation assertion.
#[cfg(all(unix, feature = "telemetry"))]
#[tokio::test]
async fn test_telemetry_traceparent_e2e_grpc() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let dir = TestDir::with_label("repo");
    let repo = dir.join("repo");
    integration_models::write_tp_echo_repo(&repo);

    let server = ServerConfig::new(&repo)
        .timeout(10.0)
        .grpc(true)
        .extra_yaml("telemetry:\n  enabled: true\n  otlp_endpoint: \"http://127.0.0.1:4319\"\n")
        .threads(2)
        .start_in(dir)
        .await;
    let base = server.http_url();
    load_model(&base, "tp_echo", "1").await;

    let channel = grpc_tcp_channel(&server.grpc_url()).await;
    let mut client = LiteServerClient::new(channel);
    let mut req = tonic::Request::new(InferRequest {
        model_name: "tp_echo".to_string(),
        version: "1".to_string(),
        data: bytes::Bytes::from(serde_json::to_vec(&json!({"x": 1})).unwrap()),
        headers: HashMap::new(),
        ..Default::default()
    });
    req.metadata_mut().insert(
        "traceparent",
        tonic::metadata::MetadataValue::from_static(TP_VALUE),
    );
    let resp = client.infer(req).await.expect("grpc infer").into_inner();
    let body: Value = serde_json::from_slice(&resp.data).unwrap();
    let echoed = body["tp"].as_str().unwrap_or("");
    assert!(
        echoed.contains(TP_TRACE_ID),
        "gRPC:worker 收到的 traceparent 须含入站 trace-id; got: {echoed:?}"
    );
}

//
// WorkerEof terminal frame
//

/// A worker dying mid-stream must reach the SSE client as an explicit error
/// frame — never a silent EOF indistinguishable from a normal [DONE] end
/// (recycle / health kill / unload all produce WorkerEof).
#[tokio::test]
async fn should_send_terminal_error_frame_when_worker_dies_mid_stream() {
    let server = boot_stream_server(&["eof_model"]).await;
    let base = server.http_url();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/eof_model/events", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // SIGKILL the worker mid-stream (the model yields a chunk every 0.2s for
    // 6s total, so the stream is in flight when the kill lands).
    kill_repo_worker(server.repo(), "eof_model");

    // The stream must terminate with an explicit error frame, bounded. Two
    // server paths can produce it, both correct: the forwarder's
    // WorkerEof arm ("worker exited mid-stream") when the dead peer is
    // detected as a channel close, or a synthesized worker Error frame when
    // a send to the dead worker fails first (EAGAIN) — the race between
    // them is inherent; what matters is the client never sees a silent EOF.
    let body = tokio::time::timeout(Duration::from_secs(20), resp.text())
        .await
        .expect("SSE body must close promptly after the worker dies")
        .unwrap();
    assert!(
        body.contains("\"error\""),
        "a killed worker must surface as an error frame, not a silent EOF: {body}"
    );
    assert!(
        !body.contains("[DONE]"),
        "a killed worker must not look like a normal completion: {body}"
    );
}

//
// Streams count toward max_requests + ensemble per-node counting
//

fn rolling_recycle_count(body: &str, model: &str) -> f64 {
    body.lines()
        .find(|l| l.starts_with(&format!(
            "liteserver_worker_respawns_total{{model=\"{model}\",reason=\"rolling_recycle\",version=\"1\"}}"
        )))
        .and_then(|l| l.rsplit_once(' '))
        .and_then(|(_, n)| n.parse::<f64>().ok())
        .unwrap_or(0.0)
}

/// Pure streaming load must roll-recycle a worker — streams count
/// toward max_requests at open. The sibling model with
/// count_streams_toward_max_requests: false proves the escape hatch keeps
/// legacy behavior. 5 sequential streams over 2 slots with threshold 2:
/// some slot opens ≥3 streams (pigeonhole) and crosses.
#[tokio::test]
async fn should_roll_recycle_on_pure_streaming_load() {
    let server = boot_stream_server(&["stream_counted", "stream_legacy"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    for model in ["stream_counted", "stream_legacy"] {
        for i in 0..5 {
            let resp = client
                .post(format!("{}/v2/models/{}/events", base, model))
                .json(&json!({"input": i}))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "{model} stream {i} must be served");
            let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
                .await
                .expect("stream body closes")
                .unwrap();
            assert!(
                body.contains("data:"),
                "{model} stream {i} has chunks: {body}"
            );
        }
    }

    // The counted model must have roll-recycled at least one worker.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut recycled = false;
    while tokio::time::Instant::now() < deadline {
        let body = client
            .get(format!("{}/metrics", server.metrics_url().unwrap()))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        if rolling_recycle_count(&body, "stream_counted") >= 1.0 {
            recycled = true;
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        recycled,
        "pure streaming load must trigger a rolling recycle"
    );

    // The escape-hatch model must NOT have recycled (the counted model's
    // recycle window above gave it ample time to prove the negative).
    let body = client
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(
        rolling_recycle_count(&body, "stream_legacy"),
        0.0,
        "count_streams_toward_max_requests: false must keep legacy behavior"
    );
}

/// Ensemble streams count toward the budget PER DAG NODE — the
/// streaming tail's workers roll-recycle on ensemble load alone.
#[tokio::test]
async fn should_count_ensemble_streams_per_dag_node_toward_max_requests() {
    let server = boot_stream_server(&["ens_pre", "ens_tail", "ens_budget_model"]).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // 5 sequential ensemble streams over 2 tail slots with threshold 2 —
    // pigeonhole forces some tail slot to open ≥3 node streams and cross.
    for i in 0..5 {
        let resp = client
            .post(format!("{}/v2/models/ens_budget_model/events", base))
            .json(&json!({"text": "a b"}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "ensemble stream {i} must be served");
        let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
            .await
            .expect("ensemble stream body closes")
            .unwrap();
        assert!(
            body.contains("data:"),
            "ensemble stream {i} has chunks: {body}"
        );
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut recycled = false;
    while tokio::time::Instant::now() < deadline {
        let body = client
            .get(format!("{}/metrics", server.metrics_url().unwrap()))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        if rolling_recycle_count(&body, "ens_tail") >= 1.0 {
            recycled = true;
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        recycled,
        "ensemble streams must count per DAG node — the tail must roll-recycle"
    );
}

//
// max_concurrent_streams
//

/// Over-cap stream opens are rejected 429 + Retry-After; a closing stream
/// re-admits. The model streams ~3s so two concurrent streams fill the cap
/// while a third is attempted.
#[tokio::test]
async fn should_reject_streams_over_max_concurrent_streams() {
    let server = boot_stream_server(&["cap_model"]).await;
    let base = server.http_url();

    let client = reqwest::Client::new();
    let open_stream = || {
        let client = client.clone();
        let base = base.clone();
        async move {
            client
                .post(format!("{}/v2/models/cap_model/events", base))
                .json(&json!({"input": 1}))
                .send()
                .await
                .unwrap()
        }
    };

    // Two concurrent streams fill the cap; confirm each is actually
    // streaming (first chunk arrived) before probing the cap.
    let mut s1 = open_stream().await;
    let mut s2 = open_stream().await;
    assert_eq!(s1.status(), 200);
    assert_eq!(s2.status(), 200);
    let _ = tokio::time::timeout(Duration::from_secs(10), s1.chunk())
        .await
        .expect("s1 first chunk")
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), s2.chunk())
        .await
        .expect("s2 first chunk")
        .unwrap();

    // Third concurrent open → 429 + Retry-After.
    let s3 = open_stream().await;
    assert_eq!(s3.status(), 429, "over-cap stream must be rejected");
    assert!(
        s3.headers().get("retry-after").is_some(),
        "a capacity rejection must tell the client to retry"
    );

    // Drain both streams to completion (natural end releases the permits),
    // then a new stream is admitted again.
    let _ = tokio::time::timeout(Duration::from_secs(20), s1.text())
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(20), s2.text())
        .await
        .unwrap();
    let s4 = open_stream().await;
    assert_eq!(s4.status(), 200, "a closed stream's permit must re-admit");
}

//
// Negotiated close on recycle eviction (grace cancel)
//

/// A long decoupled stream crossing a rolling recycle must NOT be cut with
/// an eviction error when the model cooperates: the grace cancel flags
/// `sender.closing`, the model pushes a final chunk and closes — the client
/// sees a normal [DONE], and the worker still recycles.
#[tokio::test]
async fn should_close_decoupled_stream_cleanly_within_recycle_grace() {
    let server = boot_stream_server(&["grace_model"]).await;
    let base = server.http_url();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v2/models/grace_model/decoupled", base))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // max_requests=1: this very stream crosses the budget at open → drain
    // (1s) times out → grace cancel (3s) → the model sees `closing`, pushes
    // {"final": true} and closes → the client ends with a normal [DONE].
    let body = tokio::time::timeout(Duration::from_secs(30), resp.text())
        .await
        .expect("stream closes within the grace window")
        .unwrap();
    assert!(
        body.contains("\"final\": true") || body.contains("\"final\":true"),
        "the model's wrap-up chunk must reach the client: {body}"
    );
    assert!(
        body.contains("[DONE]"),
        "a cooperative model ends the stream with a normal [DONE]: {body}"
    );
    assert!(
        !body.contains("worker recycling"),
        "a cooperative close must NOT surface the eviction error: {body}"
    );

    // The rolling recycle still happened (the worker is replaced afterwards).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut recycled = false;
    while tokio::time::Instant::now() < deadline {
        let body = client
            .get(format!("{}/metrics", server.metrics_url().unwrap()))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        if rolling_recycle_count(&body, "grace_model") >= 1.0 {
            recycled = true;
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        recycled,
        "the worker must still roll-recycle after the graceful close"
    );
}

//
// Shutdown contract: negotiated close for in-flight streams on server shutdown
//

/// Repo for the shutdown stream tests: one cooperative model and one that
/// ignores the grace cancel. `control_mode: all` loads both at boot.
#[cfg(unix)]
async fn boot_shutdown_stream_server(graceful_timeout: f32, grace_ms: u32) -> RunningServer {
    let dir = TestDir::with_label("shutdown");
    let repo = dir.join("repo");
    write_shutdown_stream_models(&repo);
    let server = ServerConfig::new(&repo)
        .metrics(true)
        .control_mode("all")
        .extra_server_yaml(format!(
            "  graceful_timeout: {graceful_timeout}\n  shutdown_stream_grace_ms: {grace_ms}\n"
        ))
        .threads(2)
        .start_in(dir)
        .await;
    server
        .wait_models_ready(&["shutdown_grace", "shutdown_slow"])
        .await;
    server
}

/// UDS variant of [`boot_shutdown_stream_server`]: the HTTP server binds a
/// Unix socket (`server.host: unix:<path>`); metrics and gRPC are off.
#[cfg(unix)]
async fn boot_shutdown_stream_uds_server(
    graceful_timeout: f32,
    grace_ms: u32,
) -> (RunningServer, PathBuf) {
    let dir = TestDir::with_label("udsshut");
    let sock = unique_uds_path(&dir, "http");
    let repo = dir.join("repo");
    write_shutdown_stream_models(&repo);
    let server = ServerConfig::new(&repo)
        .uds_http(&sock)
        .control_mode("all")
        .extra_server_yaml(format!(
            "  graceful_timeout: {graceful_timeout}\n  shutdown_stream_grace_ms: {grace_ms}\n"
        ))
        .threads(2)
        .start_in(dir)
        .await;
    server
        .wait_models_ready(&["shutdown_grace", "shutdown_slow"])
        .await;
    (server, sock)
}

/// UDS parity: the negotiated stream close also works over a Unix socket.
/// The UDS accept loop must drain in-flight connections on shutdown
/// (previously it abandoned them, which also killed the shutdown stream
/// closer before it could fire).
#[cfg(unix)]
#[tokio::test]
async fn uds_sigterm_grace_closes_in_flight_stream_with_done() {
    let (mut server, sock) = boot_shutdown_stream_uds_server(6.0, 2000).await;

    // Wait for the socket to accept connections.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        match tokio::net::UnixStream::connect(&sock).await {
            Ok(_) => break,
            Err(_) if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_millis(200)).await
            }
            Err(e) => panic!("UDS never came up at {}: {e}", sock.display()),
        }
    }

    let (body_task, first_rx) = uds_sse_post(
        &sock,
        "/v2/models/shutdown_grace/decoupled",
        r#"{"input": 1}"#,
    );
    tokio::time::timeout(Duration::from_secs(10), first_rx)
        .await
        .expect("first SSE chunk arrives")
        .unwrap();

    send_signal(&server, libc::SIGTERM);

    let body = tokio::time::timeout(Duration::from_secs(30), body_task)
        .await
        .expect("stream closes within the drain window")
        .unwrap();
    assert!(
        body.contains("\"final\": true") || body.contains("\"final\":true"),
        "the model's wrap-up chunk must reach the client: {body}"
    );
    assert!(
        body.contains("[DONE]"),
        "a cooperative model ends the stream with a normal [DONE]: {body}"
    );
    assert!(
        !body.contains("server shutting down"),
        "a cooperative close must NOT surface the eviction error: {body}"
    );

    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(25))
        .await
        .expect("server must exit within 25s of SIGTERM");
    assert!(
        status.success(),
        "UDS shutdown after a grace-closed stream must be a clean exit"
    );
}

/// A long decoupled stream crossing a server shutdown must close like it
/// does on a rolling recycle: near the end of the drain window the server
/// grace-cancels in-flight streams, the cooperative model pushes its wrap-up
/// chunk and closes — the client sees a normal [DONE] instead of a dropped
/// connection at the backstop.
#[cfg(unix)]
#[tokio::test]
async fn sigterm_grace_closes_in_flight_stream_with_done() {
    let mut server = boot_shutdown_stream_server(6.0, 2000).await;

    let client = reqwest::Client::new();
    let mut resp = client
        .post(format!(
            "{}/v2/models/shutdown_grace/decoupled",
            server.http_url()
        ))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // Confirm the stream is actually producing before signaling.
    let first = tokio::time::timeout(Duration::from_secs(10), resp.chunk())
        .await
        .expect("first chunk arrives")
        .unwrap();
    assert!(first.is_some(), "stream must be open before SIGTERM");

    send_signal(&server, libc::SIGTERM);

    let body = tokio::time::timeout(Duration::from_secs(30), resp.text())
        .await
        .expect("stream closes within the drain window")
        .unwrap();
    assert!(
        body.contains("\"final\": true") || body.contains("\"final\":true"),
        "the model's wrap-up chunk must reach the client: {body}"
    );
    assert!(
        body.contains("[DONE]"),
        "a cooperative model ends the stream with a normal [DONE]: {body}"
    );
    assert!(
        !body.contains("server shutting down"),
        "a cooperative close must NOT surface the eviction error: {body}"
    );

    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(25))
        .await
        .expect("server must exit within 25s of SIGTERM");
    assert!(
        status.success(),
        "shutdown after a grace-closed stream must be a clean exit"
    );
}

/// An uncooperative stream (ignores the grace cancel) is evicted at the end
/// of the grace window with a client-visible terminal error instead of a
/// silently dropped connection, and the shutdown metrics (draining gauge,
/// evicted counter) are scrapeable during the drain window.
#[cfg(unix)]
#[tokio::test]
async fn sigterm_evicts_uncooperative_stream_and_records_metrics() {
    let mut server = boot_shutdown_stream_server(8.0, 2000).await;
    let metrics_url = server.metrics_url().unwrap();

    let client = reqwest::Client::new();
    let mut resp = client
        .post(format!(
            "{}/v2/models/shutdown_slow/decoupled",
            server.http_url()
        ))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let first = tokio::time::timeout(Duration::from_secs(10), resp.chunk())
        .await
        .expect("first chunk arrives")
        .unwrap();
    assert!(first.is_some(), "stream must be open before SIGTERM");

    // Scrape metrics through the whole drain window until the server dies:
    // the evicted counter only appears in the last ~second of the window.
    let scrape = tokio::spawn(async move {
        let client = reqwest::Client::new();
        let mut saw_draining = false;
        let mut saw_evicted = false;
        // Poll until both counters are seen: the eviction counter appears at
        // the end of the grace window, and a transient refusal while the
        // process tears down must not end the loop early (20s bound).
        for _ in 0..1000 {
            if let Ok(r) = client.get(format!("{metrics_url}/metrics")).send().await {
                let body = r.text().await.unwrap_or_default();
                saw_draining |= body.contains("liteserver_draining 1");
                let evicted = body
                    .lines()
                    .find(|l| {
                        l.starts_with(
                            "liteserver_shutdown_streams_evicted_total{model=\"shutdown_slow\"",
                        )
                    })
                    .and_then(|l| l.rsplit_once(' '))
                    .and_then(|(_, n)| n.parse::<f64>().ok())
                    .unwrap_or(0.0);
                if evicted >= 1.0 {
                    saw_evicted = true;
                }
            }
            if saw_draining && saw_evicted {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        (saw_draining, saw_evicted)
    });

    sleep(Duration::from_millis(500)).await;
    send_signal(&server, libc::SIGTERM);

    let body = tokio::time::timeout(Duration::from_secs(30), resp.text())
        .await
        .expect("evicted stream terminates within the drain window")
        .unwrap();
    assert!(
        body.contains("server shutting down"),
        "an evicted stream must surface the terminal error, not a bare drop: {body}"
    );

    let (saw_draining, saw_evicted) = scrape.await.unwrap();
    assert!(
        saw_draining,
        "liteserver_draining must be 1 during the drain window"
    );
    assert!(
        saw_evicted,
        "the eviction must count toward liteserver_shutdown_streams_evicted_total"
    );

    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(30))
        .await
        .expect("server must exit within 30s of SIGTERM");
    assert!(
        status.success(),
        "shutdown after an eviction must still be a clean exit"
    );
}
