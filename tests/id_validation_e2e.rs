// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end identifier validation at both transport edges.
//!
//! `ModelId` / `VersionId` are validated inside the core, but the contract a
//! client observes is the transport one: malformed names are HTTP 400 / gRPC
//! `InvalidArgument`, while a well-formed name that is merely absent stays
//! HTTP 404 / gRPC `NotFound`. The wire itself keeps carrying plain strings.

use serde_json::json;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::time::sleep;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

fn project_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn lite_server_bin() -> std::path::PathBuf {
    project_root().join("target/debug/lite-server-core")
}

/// Per-process monotonic port allocator over block 21000-21099: no two tests
/// in this binary share a port, and the range is above the fixed ports and
/// below the ephemeral range.
fn next_test_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(21000);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 21100, "id validation port range 21000-21099 exhausted");
    p
}

fn kill_stale_on_port(port: u16) {
    let output = Command::new("lsof")
        .args(["-ti", &format!(":{}", port)])
        .output();
    let Ok(out) = output else { return };
    let pids = String::from_utf8_lossy(&out.stdout);
    for pid_str in pids.lines() {
        let Ok(pid) = pid_str.trim().parse::<i32>() else {
            continue;
        };
        let ps = Command::new("ps")
            .args(["-p", &pid.to_string(), "-o", "comm="])
            .output();
        if let Ok(ps_out) = ps {
            let comm = String::from_utf8_lossy(&ps_out.stdout);
            if comm.contains("lite-server") {
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }
}

struct ServerGuard(Child);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let pid = self.0.id() as i32;
            let _ = unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
        #[cfg(not(unix))]
        {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn start_server(args: &[&str]) -> ServerGuard {
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .current_dir(project_root())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .env("LITESERVER_DIE_WITH_PARENT", "1");
    for arg in args {
        cmd.arg(arg);
    }
    cmd.args(["--threads", "2"]);
    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    ServerGuard(cmd.spawn().expect("Failed to start server"))
}

async fn wait_for_server(port: u16, timeout_secs: u64) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{}/health", port);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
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
    panic!("Server did not start within {} seconds", timeout_secs);
}

async fn grpc_channel(port: u16) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", port))
        .expect("grpc endpoint")
        .connect()
        .await
        .expect("grpc connect")
}

/// A malformed name is rejected before any lookup; a well-formed but absent
/// name reaches the lookup and keeps its historical not-found status.
#[tokio::test]
async fn invalid_ids_are_rejected_at_http_and_grpc_edges() {
    use lite_server::proto::liteserver::admin_client::AdminClient;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::{InferRequest, LoadModelRequest, ModelReadyRequest};

    let http_port = next_test_port();
    let grpc_port = next_test_port();
    kill_stale_on_port(http_port);
    kill_stale_on_port(grpc_port);
    let tmp =
        std::env::temp_dir().join(format!("lite-server-id-validation-{}", std::process::id()));
    let repo = tmp.join("repo");
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&repo).unwrap();
    let server_yaml = tmp.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: {http_port}\n  grpc_port: {grpc_port}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: true\nmodel_repository:\n  path: {repo}\n",
            repo = repo.to_string_lossy()
        ),
    )
    .unwrap();

    let _guard = start_server(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(http_port, 30).await;

    let base = format!("http://127.0.0.1:{}", http_port);
    let client = reqwest::Client::new();
    let long = "x".repeat(65);

    // An empty model name or a bare `.`/`..` segment cannot reach the HTTP
    // handler: the URL stack normalizes it away before routing. Those shapes
    // are covered on the gRPC side below.
    for name in [
        "bad%20name".to_string(),
        long.clone(),
        "bad%2Fname".to_string(),
        "model.v1".to_string(),
    ] {
        let resp = client
            .post(format!("{}/v2/models/{}/infer", base, name))
            .json(&json!({"input": 1}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "invalid model name {name:?}");
    }

    for version in [
        ".1".to_string(),
        "1.".to_string(),
        "v1..v2".to_string(),
        long.clone(),
        "v%201".to_string(),
        "a%2Fb".to_string(),
    ] {
        let resp = client
            .post(format!(
                "{}/v2/models/mymodel/versions/{}/infer",
                base, version
            ))
            .json(&json!({"input": 1}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "invalid version {version:?}");
    }

    let resp = client
        .post(format!(
            "{}/v2/models/no_such_model/versions/1.0.0/infer",
            base
        ))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    // gRPC admin ingress validates both halves of the identifier.
    let channel = grpc_channel(grpc_port).await;
    let mut admin = AdminClient::new(channel.clone());
    for name in ["", long.as_str(), "..", "bad/name", "model.v1", "bad name"] {
        let err = admin
            .load_model(LoadModelRequest {
                model_name: name.to_string(),
                version: "1".to_string(),
            })
            .await
            .expect_err("invalid model name must be rejected");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "model name {name:?} must be InvalidArgument"
        );
    }
    for version in ["", long.as_str(), "..", "1/2", ".1", "1.", "bad version"] {
        let err = admin
            .load_model(LoadModelRequest {
                model_name: "no_such_model".to_string(),
                version: version.to_string(),
            })
            .await
            .expect_err("invalid version must be rejected");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "version {version:?} must be InvalidArgument"
        );
    }

    // Well-formed identifiers pass validation, so the absent model/version is
    // reported as not-ready rather than rejected.
    let ready = admin
        .model_ready(ModelReadyRequest {
            model_name: "no_such_model".to_string(),
            version: Some("1.0.0".to_string()),
        })
        .await
        .expect("valid ids must pass validation");
    assert!(!ready.into_inner().ready);

    // gRPC infer validates the model name at ingress.
    let mut infer = LiteServerClient::new(channel);
    for name in ["", long.as_str(), "..", "bad/name", "model.v1"] {
        let req = tonic::Request::new(InferRequest {
            model_name: name.to_string(),
            version: String::new(),
            data: br#"{"input":1}"#.to_vec().into(),
            ..Default::default()
        });
        let err = infer.infer(req).await.expect_err("invalid model");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "infer model {name:?}"
        );
    }
    let req = tonic::Request::new(InferRequest {
        model_name: "no_such_model".to_string(),
        version: String::new(),
        data: br#"{"input":1}"#.to_vec().into(),
        ..Default::default()
    });
    let err = infer.infer(req).await.expect_err("absent model");
    assert_eq!(err.code(), tonic::Code::NotFound);

    let _ = std::fs::remove_dir_all(&tmp);
}
