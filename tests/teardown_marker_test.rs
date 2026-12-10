// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Decisive test: `LitAPI.teardown()` (and the `before_teardown`
//! `after_teardown` callbacks) must run on graceful server shutdown.
//!
//! Regression guard for the teardown dead zone: workers were terminated with
//! SIGKILL on every stop path, so the Python teardown (fired from the worker's
//! `finally`) never ran in production. The fix sends the worker an explicit
//! ZMQ stop message first, so the worker exits cleanly and runs teardown;
//! SIGKILL remains only as the hung-worker fallback.

mod common;

use common::server_harness::{write_python_model, ServerConfig, TestDir};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// A model whose `teardown()` + callbacks append ordered lines to the marker
/// file inside the per-test directory.
fn create_teardown_marker_repo(dir: &Path) -> (PathBuf, PathBuf) {
    let repo = dir.join("repo");
    let marker = dir.join("marker.txt");
    let model_py = format!(
        r#"from lite_server import LitAPI, Callback

MARKER = {marker:?}

class TeardownOrderCB(Callback):
    def before_teardown(self, lit_api):
        with open(MARKER, "a") as f:
            f.write("before_teardown\n")

    def after_teardown(self, lit_api):
        with open(MARKER, "a") as f:
            f.write("after_teardown\n")

class MarkerModel(LitAPI):
    callbacks = (TeardownOrderCB(),)

    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {{"output": x * 2}}

    def encode_response(self, output):
        return output

    def teardown(self):
        with open(MARKER, "a") as f:
            f.write("teardown\n")
"#,
        marker = marker.to_string_lossy()
    );
    write_python_model(&repo, "marker_model", &model_py);
    (repo, marker)
}

#[cfg(unix)]
#[tokio::test]
async fn test_teardown_runs_on_graceful_shutdown() {
    let dir = TestDir::new();
    let (repo, marker) = create_teardown_marker_repo(dir.path());

    let mut server = ServerConfig::new(&repo).start_in(dir).await;
    let base = server.http_url();

    // Load the model explicitly (repo-scan alone does not load), then wait
    // until it is fully ready — the worker's recv loop is live, so the
    // teardown under test happens against a serving worker.
    let client = reqwest::Client::new();
    let load_resp = client
        .post(format!(
            "{}/v2/repository/models/marker_model/versions/1/load",
            base
        ))
        .send()
        .await
        .expect("load request failed");
    assert_eq!(load_resp.status(), 200, "load failed");
    server.wait_model_ready("marker_model").await;

    // Graceful shutdown: SIGTERM to the server.
    unsafe { libc::kill(server.pid() as i32, libc::SIGTERM) };

    // The server must exit promptly (drain → stop workers → teardown).
    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(10))
        .await;
    assert!(status.is_some(), "server did not exit within 10s");

    // Decisive assertion: the marker must exist with the exact hook order.
    let content = std::fs::read_to_string(&marker)
        .unwrap_or_else(|_| panic!("teardown marker file missing: {}", marker.display()));
    assert_eq!(
        content, "before_teardown\nteardown\nafter_teardown\n",
        "teardown did not run (or ran out of order) on graceful shutdown"
    );
}
