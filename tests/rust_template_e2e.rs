// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Build-and-run coverage for `lite-server init --template rust`.
//!
//! The generator's file contents are asserted in
//! python/tests/test_init_generator.py; this test proves the generated
//! project actually compiles against the in-repo `lite-server-worker` crate
//! and serves a unary request through the real core. The shipped template
//! keeps its crates.io version requirement — only the copy generated here is
//! rewritten to a path dependency, because the worker crate is not published
//! at the current version.

#![cfg(unix)]

use serde_json::{json, Value};
use serial_test::serial;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::time::sleep;

const MODEL: &str = "my_model";

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn lite_server_bin() -> PathBuf {
    project_root()
        .join("target")
        .join("debug")
        .join("lite-server-core")
}

/// Port block 20700-20799 (audit_ensemble_stream owns 20500-20699).
fn next_test_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(20700);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 20800, "template port range 20700-20799 exhausted");
    p
}

/// The generated project lives outside the repo, so rustup would resolve the
/// runner's default toolchain instead of the repo pin; read the pin rather
/// than restating it.
fn pinned_toolchain() -> Option<String> {
    let text = std::fs::read_to_string(project_root().join("rust-toolchain.toml")).ok()?;
    for line in text.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("channel") {
            let channel = rest.trim_start_matches([' ', '=']).trim().trim_matches('"');
            if !channel.is_empty() {
                return Some(channel.to_string());
            }
        }
    }
    None
}

fn generate_project(dir: &Path) -> PathBuf {
    let output = Command::new("python")
        .args([
            "-m",
            "lite_server.cli",
            "init",
            "tpl_proj",
            "--template",
            "rust",
        ])
        .current_dir(dir)
        .output()
        .expect("failed to run lite-server init --template rust");
    assert!(
        output.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    dir.join("tpl_proj")
}

/// Rewrite the generated manifest's crates.io requirement to the in-repo
/// crate and pin registry versions to the workspace lockfile, so the build
/// reuses the dependency artifacts the outer `cargo test`/`nextest` build
/// already compiled into the shared target dir.
fn point_worker_crate_at_repo(project: &Path) {
    let manifest = project.join("Cargo.toml");
    let text = std::fs::read_to_string(&manifest).unwrap();
    let worker_crate = project_root().join("facades").join("lite-server-worker");
    let mut rewritten = String::with_capacity(text.len());
    let mut replaced = false;
    for line in text.lines() {
        if line.trim_start().starts_with("lite-server-worker") {
            rewritten.push_str(&format!(
                "lite-server-worker = {{ path = \"{}\" }}\n",
                worker_crate.display()
            ));
            replaced = true;
        } else {
            rewritten.push_str(line);
            rewritten.push('\n');
        }
    }
    assert!(
        replaced,
        "template Cargo.toml lost its lite-server-worker dependency:\n{text}"
    );
    std::fs::write(&manifest, rewritten).unwrap();
    std::fs::copy(
        project_root().join("Cargo.lock"),
        project.join("Cargo.lock"),
    )
    .unwrap();
}

fn build_template(project: &Path) {
    let mut cmd = Command::new("cargo");
    cmd.arg("build")
        .current_dir(project)
        .env("CARGO_TARGET_DIR", project_root().join("target"));
    if let Some(toolchain) = pinned_toolchain() {
        cmd.env("RUSTUP_TOOLCHAIN", toolchain);
    }
    let output = cmd.output().expect("failed to cargo build the template");
    assert!(
        output.status.success(),
        "template cargo build failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The generated config expects the worker binary at
/// model_repo/<model>/1/bin/<model> (what the template Makefile's `build`
/// target produces).
fn install_worker_binary(project: &Path) {
    let built = project_root().join("target").join("debug").join(MODEL);
    assert!(
        built.is_file(),
        "missing built worker binary {}",
        built.display()
    );
    let destination = project
        .join("model_repo")
        .join(MODEL)
        .join("1")
        .join("bin")
        .join(MODEL);
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    std::fs::copy(&built, &destination).unwrap();
    let mut permissions = std::fs::metadata(&destination).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&destination, permissions).unwrap();
}

struct ServerGuard(Option<Child>);

impl ServerGuard {
    fn start(project: &Path, args: &[&str]) -> Self {
        let mut cmd = Command::new(lite_server_bin());
        cmd.arg("serve")
            .current_dir(project)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .env("LITESERVER_DIE_WITH_PARENT", "1");
        for arg in args {
            cmd.arg(arg);
        }
        Self(Some(cmd.spawn().expect("start server")))
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

async fn wait_for_server(port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/health");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client
            .get(&url)
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if resp.status() == 200 {
                return;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("server did not start");
}

async fn wait_model_ready(base: &str, model: &str) {
    let client = reqwest::Client::new();
    let url = format!("{base}/v2/models/{model}/ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client
            .get(&url)
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if let Ok(body) = resp.json::<Value>().await {
                if body["ready"].as_bool() == Some(true) {
                    return;
                }
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("model {model} did not become ready");
}

#[tokio::test]
#[serial]
async fn rust_template_builds_and_serves_a_unary_request() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-rust-template-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&tmp).unwrap();

    let project = generate_project(&tmp);
    point_worker_crate_at_repo(&project);
    build_template(&project);
    install_worker_binary(&project);

    let port = next_test_port();
    let server = ServerGuard::start(
        &project,
        &[
            "--config",
            &project.join("server.yaml").to_string_lossy(),
            "--port",
            &port.to_string(),
            "--no-metrics",
            "--no-grpc",
            "--log-level",
            "warn",
        ],
    );
    wait_for_server(port).await;
    let base = format!("http://127.0.0.1:{port}");

    // The generated server.yaml lists the model in orchestration.load_models,
    // so startup reconcile loads it; readiness proves the generated worker
    // completed the v2 handshake.
    wait_model_ready(&base, MODEL).await;

    // The template backend echoes its JSON input under "output".
    let resp = reqwest::Client::new()
        .post(format!("{base}/v2/models/{MODEL}/infer"))
        .json(&json!({"input": 5}))
        .send()
        .await
        .expect("infer request");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, json!({"output": {"input": 5}}), "{body}");

    drop(server);
    let _ = std::fs::remove_dir_all(&tmp);
}
