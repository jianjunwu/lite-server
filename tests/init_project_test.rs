// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

mod common;

use common::server_harness::{python_bin, ServerConfig, TestDir};
use serde_json::json;
use std::process::Command;
use std::time::Duration;

/// Spawn the Python init generator to create a temporary project,
/// then start lite-server against it and assert the model is
/// auto-loaded, active, and inference works.
#[tokio::test]
async fn test_init_project_runs_end_to_end() {
    let dir = TestDir::new();

    // Generate project via Python CLI
    let output = Command::new(python_bin())
        .arg("-m")
        .arg("lite_server.cli")
        .arg("init")
        .arg("test_proj")
        .current_dir(dir.path())
        .output()
        .expect("failed to run lite-server init");

    assert!(
        output.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let project_dir = dir.join("test_proj");
    assert!(project_dir.exists(), "project directory not created");

    // Keep the generated config's relative ./model_repo resolution while
    // moving every listener off the template's fixed 8000/8001/8002 ports.
    let generated = std::fs::read_to_string(project_dir.join("server.yaml")).unwrap();
    let patched = generated
        .replace("http_port: 8000", "http_port: 0")
        .replace("grpc:\n  enabled: true", "grpc:\n  enabled: false")
        .replace("metrics:\n  enabled: true", "metrics:\n  enabled: false");
    assert!(
        !patched.contains("http_port: 8000"),
        "http_port patch missed"
    );
    assert!(
        !patched.contains("enabled: true"),
        "grpc/metrics patch missed"
    );
    let yaml = dir.join("server.yaml");
    std::fs::write(&yaml, patched).unwrap();

    let server = ServerConfig::new(project_dir.join("model_repo"))
        .working_dir(&project_dir)
        .config_file(&yaml)
        .start_in(dir)
        .await;
    let base = server.http_url();
    let client = reqwest::Client::new();

    // 1. Poll until model is ready (auto-loaded + active)
    let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut active_version: Option<String> = None;
    while tokio::time::Instant::now() < ready_deadline {
        if let Ok(resp) = client
            .get(format!("{}/v2/models/my_model/ready", base))
            .timeout(Duration::from_secs(2))
            .send()
            .await
        {
            if resp.status() == 200 {
                if let Ok(body) = resp.json::<serde_json::Value>().await {
                    if body["ready"] == true {
                        active_version = body["active_version"].as_str().map(|s| s.to_string());
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        active_version.is_some(),
        "model should be ready with active_version"
    );

    // 2. Inference should succeed
    let resp = client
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
