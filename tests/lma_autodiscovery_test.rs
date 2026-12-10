// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

mod common;

use common::server_harness::{python_bin, RunningServer, ServerConfig, TestDir};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

fn pack_model_to(tmp_dir: &Path, name: &str, model_py: &str) -> PathBuf {
    let model_dir = tmp_dir.join(name);
    let v1_dir = model_dir.join("1");
    std::fs::create_dir_all(&v1_dir).unwrap();
    std::fs::write(v1_dir.join("model.py"), model_py).unwrap();
    std::fs::write(
        v1_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\n",
    )
    .unwrap();

    let output = Command::new(python_bin())
        .args([
            "-m",
            "lite_server.cli",
            "pack",
            model_dir.to_str().unwrap(),
            "--version",
            "1",
            "--output",
            tmp_dir.to_str().unwrap(),
        ])
        .output()
        .expect("failed to run lite-server pack");
    assert!(
        output.status.success(),
        "pack failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    tmp_dir.join(format!("{}_v1.lma", name))
}

async fn boot_all(repo: &Path, dir: TestDir) -> RunningServer {
    let server = ServerConfig::new(repo)
        .host("0.0.0.0")
        .control_mode("all")
        .start_in(dir)
        .await;
    server.wait_model_ready("my_model").await;
    server
}

/// Test that .lma files placed in the model repository are auto-discovered
/// and loaded on server startup.
#[tokio::test]
async fn test_lma_autodiscovery_on_startup() {
    let dir = TestDir::new();
    let model_py = r#"
from lite_server import LitAPI

class TestAPI(LitAPI):
    def setup(self, device):
        self.logger.info(f"device: {device}")
        self.model = lambda x: x * 2

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x, **kwargs):
        if isinstance(x, list):
            return [self.model(item) for item in x]
        return self.model(x)

    def encode_response(self, output):
        return {"result": output}
"#;
    let lma = pack_model_to(dir.path(), "my_model", model_py);
    assert!(lma.exists(), "lma file should exist after pack");

    let repo_dir = dir.join("model_repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::copy(&lma, repo_dir.join("my_model_v1.lma")).unwrap();

    let server = boot_all(&repo_dir, dir).await;
    let base = server.http_url();

    // Inference should work
    let resp = reqwest::Client::new()
        .post(format!("{}/v2/models/my_model/infer", base))
        .json(&json!({"input": 5}))
        .send()
        .await
        .expect("Failed to connect to infer endpoint");
    assert_eq!(
        resp.status(),
        200,
        "inference should succeed: {:?}",
        resp.text().await.unwrap_or_default()
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["result"], 10, "5 * 2 should be 10: {:?}", body);
}

/// After a restart, an up-to-date extracted directory must NOT be
/// re-unpacked (extractall would clobber local edits) — the artifact's
/// mtime is older than the directory it produced.
#[tokio::test]
async fn test_lma_restart_preserves_local_edits_when_artifact_older() {
    let dir = TestDir::new();
    let model_py = "from lite_server import LitAPI\n\nclass TestAPI(LitAPI):\n    def predict(self, x, **kwargs):\n        return x * 2\n";
    let lma = pack_model_to(dir.path(), "my_model", model_py);
    let repo_dir = dir.join("model_repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::copy(&lma, repo_dir.join("my_model_v1.lma")).unwrap();

    let server_a = boot_all(&repo_dir, dir).await;
    let dir = server_a.into_dir();

    // Local edit on the extracted tree.
    let extracted = repo_dir.join("my_model").join("1").join("model.py");
    let mut content = std::fs::read_to_string(&extracted).unwrap();
    content.push_str("\n# local edit\n");
    std::fs::write(&extracted, &content).unwrap();

    // Restart against the same repo.
    let server_b = boot_all(&repo_dir, dir).await;
    let after = std::fs::read_to_string(&extracted).unwrap();
    assert!(
        after.contains("# local edit"),
        "restart must not re-unpack over a fresh directory; local edit lost"
    );
    drop(server_b);
}

/// A replaced artifact (newer mtime) must re-unpack normally —
/// the updated content lands via staging + swap.
#[tokio::test]
async fn test_lma_restart_reunpacks_when_artifact_newer() {
    let dir = TestDir::new();
    let v1_py = "from lite_server import LitAPI\n\nclass TestAPI(LitAPI):\n    def predict(self, x, **kwargs):\n        return x * 2\n";
    let lma = pack_model_to(dir.path(), "my_model", v1_py);
    let repo_dir = dir.join("model_repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    std::fs::copy(&lma, repo_dir.join("my_model_v1.lma")).unwrap();

    let server_a = boot_all(&repo_dir, dir).await;
    let dir = server_a.into_dir();

    // Replace the artifact with a NEW pack (newer mtime; sleep past the
    // filesystem mtime granularity of the extracted dir).
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let v2_py = "from lite_server import LitAPI\n\nclass TestAPI(LitAPI):\n    def predict(self, x, **kwargs):\n        return x * 3\n";
    let _ = std::fs::remove_dir_all(dir.path().join("my_model"));
    let lma2 = pack_model_to(dir.path(), "my_model", v2_py);
    std::fs::copy(&lma2, repo_dir.join("my_model_v1.lma")).unwrap();

    let server_b = boot_all(&repo_dir, dir).await;
    let extracted = repo_dir.join("my_model").join("1").join("model.py");
    let after = std::fs::read_to_string(&extracted).unwrap();
    assert!(
        after.contains("x * 3"),
        "newer artifact must be re-unpacked; old content still on disk"
    );
    drop(server_b);
}
