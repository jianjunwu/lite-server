// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end coverage for OS-assigned (port 0) listeners.
//!
//! Boots the real core with every listener on port 0 (or a UDS path) and
//! discovers the actual bound addresses through the opt-in
//! `LITESERVER_BOUND_FILE` announcement: a JSON file written atomically with
//! mode 0600 after all main listeners bind and before model loading. The
//! design rationale lives in
//! `.agents/notes/implemented/testing/2026-12-04-os-assigned-e2e-ports.md`.
//!
//! Unix-only because the UDS coverage requires a Unix socket. No fixed
//! numeric ports appear in this file: every configured port is 0 and every
//! asserted address comes from the announcement.

#![cfg(unix)]

mod common;

use common::process_guard::assert_no_repo_processes;
use common::server_harness::{ServerConfig, TestDir, uds_request, write_python_model};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use tokio::time::Duration;

const ROUTE_MODEL_PY: &str = r#"from lite_server import LitAPI, route


class DynAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return {"output": x.get("input", 0)}

    @route.get("/models")
    def models(self, ctx):
        # ctx.server reaches the hosting server over the worker loopback URL;
        # with HTTP on port 0 that URL must carry the resolved port.
        return {"loaded": ctx.server.registry.list_loaded()}
"#;

const UDS_MODEL_PY: &str = r#"from lite_server import LitAPI, route


class UdsAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return {"output": x.get("input", 0)}

    @route.get("/loopback")
    def loopback(self, ctx):
        # UDS hosting has no loopback HTTP, so ctx.server stays unset.
        return {"loopback_available": ctx.server is not None}
"#;

/// Names of the models the given model's /models route reports as loaded.
async fn route_loaded_models(base: &str, model: &str) -> Vec<String> {
    let resp = reqwest::Client::new()
        .get(format!("{base}/v2/models/{model}/models"))
        .send()
        .await
        .expect("custom route request");
    let status = resp.status();
    let body: Value = resp.json().await.expect("custom route JSON");
    assert_eq!(status, 200, "route must succeed: {body}");
    body["loaded"]
        .as_array()
        .unwrap_or_else(|| panic!("loaded must be an array: {body}"))
        .iter()
        .filter_map(|entry| entry["name"].as_str().map(str::to_owned))
        .collect()
}

#[tokio::test]
async fn port_zero_announces_distinct_listeners_and_serves_them() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .metrics(true)
        .threads(2)
        .start_in(dir)
        .await;

    let announcement = server.endpoints();
    assert_eq!(
        announcement.pid,
        server.pid(),
        "announcement must carry the core pid"
    );
    let http = announcement.http_addr();
    let grpc = announcement.grpc_addr().expect("gRPC announced");
    let metrics = announcement.metrics_addr().expect("metrics announced");
    let ports = [http.port(), grpc.port(), metrics.port()];
    let distinct: std::collections::HashSet<u16> = ports.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        3,
        "the three listeners must bind distinct OS-assigned ports: {ports:?}"
    );

    let bound = server.dir().join("bound.json");
    let mode = std::fs::metadata(&bound).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "bound file must be owner-only, got {mode:o}");

    let base = server.http_url();
    // The dedicated metrics listener serves on its own announced port.
    let resp = reqwest::Client::new()
        .get(format!("{}/metrics", server.metrics_url().unwrap()))
        .send()
        .await
        .expect("metrics request");
    assert_eq!(resp.status(), 200, "dedicated metrics must serve");

    // The announced gRPC address answers the standard health-check service.
    // No models are loaded, so the overall status is NOT_SERVING; the RPC
    // completing is what proves the announced address.
    let channel = tonic::transport::Endpoint::new(server.grpc_url())
        .expect("valid gRPC address")
        .connect()
        .await
        .expect("health channel must connect");
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    let resp = health
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check rpc")
        .into_inner();
    assert_eq!(
        resp.status(),
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    );

    // The config endpoint keeps reporting the configured values, not the
    // resolved ports.
    let body: Value = reqwest::Client::new()
        .get(format!("{base}/v2/server/config"))
        .send()
        .await
        .expect("server config request")
        .json()
        .await
        .expect("server config JSON");
    assert_eq!(body["config"]["server"]["http_port"], json!(0));
    assert_eq!(body["config"]["server"]["grpc_port"], json!(0));
    assert_eq!(body["config"]["server"]["metrics_port"], json!(0));

    drop(server);
}

#[tokio::test]
async fn port_zero_workers_receive_the_resolved_loopback_url() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    write_python_model(&repo, "dyn_a", ROUTE_MODEL_PY);
    // The initial load spawns dyn_a's worker during startup, when only the
    // resolved listener addresses can back its ctx.server URL.
    let server = ServerConfig::new(&repo)
        .threads(2)
        .load_models(&["dyn_a"])
        .start_in(dir)
        .await;
    server.wait_model_ready("dyn_a").await;
    let base = server.http_url();

    let loaded = route_loaded_models(&base, "dyn_a").await;
    assert!(
        loaded.iter().any(|name| name == "dyn_a"),
        "startup worker must reach the registry through the resolved URL: {loaded:?}"
    );

    // A model loaded after startup spawns its worker later; it must receive
    // the same resolved loopback URL.
    write_python_model(&repo, "dyn_b", ROUTE_MODEL_PY);
    let resp = reqwest::Client::new()
        .post(format!("{base}/v2/repository/models/dyn_b/versions/1/load"))
        .send()
        .await
        .expect("load request");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    server.wait_model_ready("dyn_b").await;

    let loaded = route_loaded_models(&base, "dyn_b").await;
    for model in ["dyn_a", "dyn_b"] {
        assert!(
            loaded.iter().any(|name| name == model),
            "post-startup worker must see {model}: {loaded:?}"
        );
    }
    // The startup worker sees the same live registry through its own route.
    let loaded = route_loaded_models(&base, "dyn_a").await;
    for model in ["dyn_a", "dyn_b"] {
        assert!(
            loaded.iter().any(|name| name == model),
            "startup worker must see {model} after the second load: {loaded:?}"
        );
    }

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn uds_announces_socket_path_and_disables_worker_loopback() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    write_python_model(&repo, "uds_model", UDS_MODEL_PY);
    let socket = dir.join("s.sock");
    let server = ServerConfig::new(&repo)
        .uds_http(&socket)
        .metrics(true)
        .threads(2)
        .load_models(&["uds_model"])
        .start_in(dir)
        .await;

    let announcement = server.endpoints();
    assert_eq!(
        announcement.http.as_deref(),
        Some(format!("unix:{}", socket.display()).as_str()),
        "UDS hosting must announce the socket path"
    );
    assert_eq!(announcement.grpc, None, "gRPC is disabled");
    let metrics = announcement.metrics_addr().expect("metrics announced");

    let (status, body) = uds_request(&socket, "GET", "/v2/models/uds_model/loopback")
        .await
        .expect("route request over UDS");
    assert_eq!(status, 200, "route must succeed: {body}");
    let body: Value = serde_json::from_str(&body).expect("route JSON");
    assert_eq!(
        body["loopback_available"],
        json!(false),
        "loopback HTTP must stay disabled under UDS: {body}"
    );

    // The dedicated metrics listener is independent TCP and discoverable.
    let resp = reqwest::Client::new()
        .get(format!("http://{metrics}/metrics"))
        .send()
        .await
        .expect("metrics request");
    assert_eq!(resp.status(), 200, "dedicated metrics must serve");

    drop(server);
    assert_no_repo_processes(&repo).await;
}

#[tokio::test]
async fn fixed_port_conflict_exits_nonzero_without_announcement() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    std::fs::create_dir(&repo).unwrap();
    // Hold a real listener so the configured fixed gRPC port cannot bind;
    // HTTP and metrics stay on port 0, so the failure is a partial one.
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold conflict port");
    let grpc_port = held.local_addr().unwrap().port();
    let mut server = ServerConfig::new(&repo)
        .grpc_port(grpc_port)
        .metrics(true)
        .threads(2)
        .spawn_in(dir)
        .await;

    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(30))
        .await
        .expect("core must exit on its own after the gRPC bind conflict");
    assert!(
        !status.success(),
        "bind conflict must exit nonzero, got {status:?}"
    );
    assert!(
        !server.dir().join("bound.json").exists(),
        "a partial bind failure must not announce: {}",
        server.dir().join("bound.json").display()
    );

    drop(server);
}
