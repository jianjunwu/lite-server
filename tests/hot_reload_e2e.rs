// Test code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

mod common;
#[path = "common/integration_models.rs"]
mod integration_models;

use common::server_harness::{ServerConfig, TestDir};
use integration_models::write_core_models;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

/// Overall budget for observing a hot reload. Generous on purpose: the
/// watcher debounces events and a reload restarts the Python worker, whose
/// import time is unpredictable on loaded CI runners.
const HOT_RELOAD_DEADLINE: Duration = Duration::from_secs(120);

/// Upper bound for one inference probe inside the hot-reload poll.
const HOT_RELOAD_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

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
/// budget: bounding each probe by the remaining budget keeps the deadline
/// meaningful. Without that bound the first probe waits out the full per-probe
/// timeout; without any timeout at all the poll hangs.
#[tokio::test]
async fn test_hot_reload_poll_is_bounded_by_budget() {
    // Accept connections but never answer, mimicking inference queued behind a
    // worker that is still restarting.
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

    // Enable hot reload in config. The debounce window is a server tunable
    // (default 2.5s); a model-level key would be ignored, so leave it at the
    // default and let the poll budget absorb the debounce plus the worker
    // restart.
    let config_yaml = repo_dst.join("test_model/1/config.yaml");
    tokio::fs::write(&config_yaml, "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\nhot_reload: true\n").await.unwrap();

    let model_py = repo_dst.join("test_model/1/model.py");
    tokio::fs::write(&model_py, original).await.unwrap();
    let server = ServerConfig::new(&repo_dst).threads(2).start_in(dir).await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // Load and verify initial behavior (x * 2).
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

    // Modify the model (x * 2 -> x * 3).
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

/// The model reads its multiplier from mult.txt at setup AND in its
/// on_file_changed hook. Changing mult.txt must change inference output while
/// the response's boot id stays constant, proving the worker process was NOT
/// restarted (a restart would re-import the module, producing a new boot id,
/// and would also produce the new output, so output alone cannot distinguish
/// the paths).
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

    // Change only the data file; the hook must pick it up in-process.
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
