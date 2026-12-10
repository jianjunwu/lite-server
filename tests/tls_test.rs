// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! TLS/mTLS end-to-end: real `lite-server-core` binary, real
//! rustls handshakes, rcgen-generated PKI. Covers: HTTP one-way TLS /health +
//! infer, HTTP mTLS accept/reject, gRPC TLS Infer + Health, gRPC mTLS reject,
//! SIGHUP-driven hot rotation, and the single-rustls-version guard.

mod common;

use common::server_harness::{project_root, write_python_model, ServerConfig, TestDir};
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use tokio::time::sleep;

#[cfg(unix)]
fn established_tcp(pid: u32) -> usize {
    let out = Command::new("lsof")
        .args([
            "-nP",
            "-a",
            "-p",
            &pid.to_string(),
            "-iTCP",
            "-sTCP:ESTABLISHED",
        ])
        .output();
    match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .lines()
            .filter(|l| !l.starts_with("COMMAND"))
            .count(),
        _ => 0,
    }
}

const MODEL: &str = "test_model";

const MODEL_PY: &str = r#"from lite_server import LitAPI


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

//
// rcgen PKI helpers
//

struct TestPki {
    ca_cert: rcgen::Certificate,
    ca_key: rcgen::KeyPair,
    ca_pem: String,
}

impl TestPki {
    fn new(cn: &str) -> Self {
        let mut params = rcgen::CertificateParams::default();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Self {
            ca_pem: cert.pem(),
            ca_cert: cert,
            ca_key: key,
        }
    }

    /// Server cert usable for 127.0.0.1 and localhost.
    fn sign_server(&self) -> (String, String) {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        params.subject_alt_names = vec![
            rcgen::SanType::DnsName("localhost".try_into().unwrap()),
            rcgen::SanType::IpAddress(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
        ];
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.ca_cert, &self.ca_key).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    fn sign_client(&self, uri: &str) -> (String, String) {
        let mut params = rcgen::CertificateParams::default();
        params.subject_alt_names = vec![rcgen::SanType::URI(uri.try_into().unwrap())];
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.ca_cert, &self.ca_key).unwrap();
        (cert.pem(), key.serialize_pem())
    }
}

fn write_0600(dir: &Path, name: &str, content: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, content).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    path.to_string_lossy().to_string()
}

//
// HTTPS client helpers (reqwest + rustls against the rustls server)
//

fn https_client(ca_pem: &str, identity_pem: Option<&str>) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(ca_pem.as_bytes()).expect("CA pem"));
    if let Some(id) = identity_pem {
        builder = builder.identity(reqwest::Identity::from_pem(id.as_bytes()).expect("identity"));
    }
    builder.build().expect("reqwest client")
}

async fn load_model_https(client: &reqwest::Client, base: &str, model: &str, version: &str) {
    let resp = client
        .post(format!(
            "{}/v2/repository/models/{}/versions/{}/load",
            base, model, version
        ))
        .send()
        .await
        .expect("load request failed");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);

    let url = format!("{}/v2/models/{}/ready", base, model);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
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
    panic!("model {} did not become ready", model);
}

/// test_model doubles the input (21 -> 42) over HTTPS.
async fn assert_https_infer(client: &reqwest::Client, base: &str) {
    let resp = client
        .post(format!("{}/v2/models/{}/infer", base, MODEL))
        .json(&json!({"input": 21}))
        .send()
        .await
        .expect("HTTPS infer failed");
    assert_eq!(resp.status(), 200, "infer status: {:?}", resp.text().await);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 42, "21 * 2 = 42: {:?}", body);
}

//
// gRPC TLS channel helpers
//

fn grpc_tls_config(
    pki: &TestPki,
    client: Option<(String, String)>,
) -> tonic::transport::ClientTlsConfig {
    let mut cfg = tonic::transport::ClientTlsConfig::new()
        .ca_certificate(tonic::transport::Certificate::from_pem(&pki.ca_pem));
    if let Some((cert, key)) = client {
        cfg = cfg.identity(tonic::transport::Identity::from_pem(cert, key));
    }
    cfg
}

async fn grpc_channel(
    addr: std::net::SocketAddr,
    tls: tonic::transport::ClientTlsConfig,
) -> Result<tonic::transport::Channel, tonic::transport::Error> {
    tonic::transport::Endpoint::new(format!("https://{}", addr))
        .expect("grpc endpoint")
        .tls_config(tls)
        .expect("tls config")
        .connect()
        .await
}

/// Infer + Health over an established channel; test_model doubles 21 -> 42.
async fn assert_grpc_infer_and_health(channel: tonic::transport::Channel) {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    let mut health = tonic_health::pb::health_client::HealthClient::new(channel.clone());
    let hresp = health
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("Health.check over TLS must succeed")
        .into_inner();
    assert_eq!(hresp.status, tonic_health::ServingStatus::Serving as i32);

    let mut infer = LiteServerClient::new(channel);
    let resp = infer
        .infer(InferRequest {
            model_name: MODEL.to_string(),
            version: "1".to_string(),
            data: br#"{"input":21}"#.to_vec().into(),
            headers: HashMap::new(),
            sequence_id: None,
        })
        .await
        .expect("Infer over TLS must succeed")
        .into_inner();
    let body = String::from_utf8_lossy(&resp.data);
    assert!(
        body.contains("42"),
        "test_model doubles 21 -> 42; got: {}",
        body
    );
}

/// HTTP one-way TLS: /health + infer succeed; gRPC TLS Infer succeeds
/// (including grpc.health.v1). One server instance covers both sides, and
/// verifies that plaintext is no longer available.
#[tokio::test]
async fn test_tls_one_way_http_and_grpc() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    write_python_model(&repo, MODEL, MODEL_PY);
    let pki = TestPki::new("tls-e2e-ca");
    let (cert_pem, key_pem) = pki.sign_server();
    let cert = write_0600(dir.path(), "server.crt", &cert_pem);
    let key = write_0600(dir.path(), "server.key", &key_pem);

    let client = https_client(&pki.ca_pem, None);
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .tls(&cert, &key)
        .health_client(client.clone())
        .start_in(dir)
        .await;
    let base = server.http_url();

    // HTTP: health + infer over one-way TLS.
    load_model_https(&client, &base, MODEL, "1").await;
    assert_https_infer(&client, &base).await;

    // Plaintext HTTP against the TLS port must fail.
    let plaintext = reqwest::Client::new()
        .get(format!("http://{}/health", server.http_addr()))
        .timeout(Duration::from_secs(2))
        .send()
        .await;
    assert!(
        plaintext.is_err(),
        "plaintext must not work on the TLS port"
    );

    // gRPC: Infer + Health over one-way TLS.
    let channel = grpc_channel(server.grpc_addr(), grpc_tls_config(&pki, None))
        .await
        .expect("gRPC TLS connect");
    assert_grpc_infer_and_health(channel).await;
}

/// HTTP mTLS: succeeds with a valid certificate / rejected without one; gRPC
/// mTLS rejects the handshake without a client certificate and Infer succeeds
/// with one.
#[tokio::test]
async fn test_mtls_http_and_grpc() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    write_python_model(&repo, MODEL, MODEL_PY);
    let pki = TestPki::new("mtls-e2e-ca");
    let (cert_pem, key_pem) = pki.sign_server();
    let cert = write_0600(dir.path(), "server.crt", &cert_pem);
    let key = write_0600(dir.path(), "server.key", &key_pem);
    let ca = write_0600(dir.path(), "ca.crt", &pki.ca_pem);

    let (client_cert, client_key) = pki.sign_client("spiffe://e2e/client");
    let identity_pem = format!("{}{}", client_cert, client_key);
    let mtls_client = https_client(&pki.ca_pem, Some(&identity_pem));
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .tls(&cert, &key)
        .mtls_ca(&ca)
        .health_client(mtls_client.clone())
        .start_in(dir)
        .await;
    let base = server.http_url();

    // HTTP: no client certificate → handshake rejected.
    let no_cert = https_client(&pki.ca_pem, None);
    let rejected = no_cert
        .get(format!("{}/health", base))
        .timeout(Duration::from_secs(3))
        .send()
        .await;
    assert!(
        rejected.is_err(),
        "mTLS must reject a client without a certificate"
    );

    // HTTP: valid client certificate → health + infer.
    load_model_https(&mtls_client, &base, MODEL, "1").await;
    assert_https_infer(&mtls_client, &base).await;

    // gRPC: no client certificate → connection or first RPC must fail
    // (TLS 1.3 may surface the rejection at handshake or on first read).
    let no_cert_result = grpc_channel(server.grpc_addr(), grpc_tls_config(&pki, None)).await;
    match no_cert_result {
        Err(_) => {} // handshake-time rejection
        Ok(channel) => {
            let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
            let first_rpc = health
                .check(tonic_health::pb::HealthCheckRequest {
                    service: String::new(),
                })
                .await;
            assert!(
                first_rpc.is_err(),
                "mTLS must reject the first RPC without a client cert"
            );
        }
    }

    // gRPC: valid client certificate → Infer + Health.
    let channel = grpc_channel(
        server.grpc_addr(),
        grpc_tls_config(&pki, Some((client_cert, client_key))),
    )
    .await
    .expect("gRPC mTLS connect with client cert");
    assert_grpc_infer_and_health(channel).await;
}

/// SIGHUP triggers hot rotation — a client that trusts only the new CA fails
/// the handshake before rotation and succeeds after SIGHUP, with no restart.
#[cfg(unix)]
#[tokio::test]
async fn test_tls_cert_rotation_via_sighup() {
    let dir = TestDir::new();
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let old_pki = TestPki::new("rotation-old-ca");
    let new_pki = TestPki::new("rotation-new-ca");
    let (cert1, key1) = old_pki.sign_server();
    let cert = write_0600(dir.path(), "server.crt", &cert1);
    let key = write_0600(dir.path(), "server.key", &key1);

    let old_client = https_client(&old_pki.ca_pem, None);
    let server = ServerConfig::new(&repo)
        .tls(&cert, &key)
        .health_client(old_client)
        .start_in(dir)
        .await;
    let base = server.http_url();

    // A client trusting only the NEW CA is rejected before rotation.
    let new_client = https_client(&new_pki.ca_pem, None);
    let before = new_client
        .get(format!("{}/health", base))
        .timeout(Duration::from_secs(2))
        .send()
        .await;
    assert!(before.is_err(), "new-CA client must fail before rotation");

    // Swap cert files to the new CA's cert, then SIGHUP.
    let (cert2, key2) = new_pki.sign_server();
    std::fs::write(&cert, &cert2).unwrap();
    std::fs::write(&key, &key2).unwrap();
    unsafe {
        libc::kill(server.pid() as i32, libc::SIGHUP);
    }

    // The new cert must go live without a restart (reload is synchronous on
    // SIGHUP; poll briefly for the swap to land).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut rotated = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = new_client
            .get(format!("{}/health", base))
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if resp.status() == 200 {
                rotated = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        rotated,
        "SIGHUP must rotate the certificate without a restart"
    );

    // The old CA's client must now fail (the server switched chains). Build a
    // FRESH client: the pre-rotation one may hold a pooled keep-alive
    // connection, which legitimately survives rotation (rotation applies to
    // new handshakes only).
    let stale_client = https_client(&old_pki.ca_pem, None);
    let after = stale_client
        .get(format!("{}/health", base))
        .timeout(Duration::from_secs(2))
        .send()
        .await;
    assert!(after.is_err(), "old-CA client must fail after rotation");
}

/// Guard: exactly one rustls version may exist in the dependency tree (multiple
/// versions split the mTLS rustls::ServerConfig type between the tonic/axum-server paths).
#[test]
fn test_rustls_single_version_in_tree() {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let output = Command::new(cargo)
        .args(["tree", "-i", "rustls", "--prefix", "none"])
        .current_dir(project_root())
        .output()
        .expect("cargo tree must run");
    assert!(
        output.status.success(),
        "cargo tree -i rustls failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut versions: Vec<&str> = stdout
        .lines()
        .filter_map(|l| l.strip_prefix("rustls v"))
        .map(|v| v.split_whitespace().next().unwrap())
        .collect();
    versions.sort_unstable();
    versions.dedup();
    assert_eq!(
        versions.len(),
        1,
        "exactly one rustls version must exist in the dependency tree; found {:?}\n{}",
        versions,
        stdout
    );
}

/// Regression: the TLS serve path must complete graceful shutdown
/// promptly when idle. Observed: with 0 open connections and 0 pending
/// requests, `handle.graceful_shutdown(None)` never returns — `serve().await`
/// sits until the outer `server.graceful_timeout` force-abort backstop (default
/// 30s). The plaintext path exits immediately, so the http/mod.rs comment
/// claiming "graceful shutdown parity with the plaintext path" does not hold.
///
/// The config sets graceful_timeout=10 so the backstop is NOT what lets the
/// process exit inside the 3s assertion window — a prompt graceful shutdown is.
#[cfg(unix)]
#[tokio::test]
async fn test_tls_graceful_shutdown_completes_promptly_when_idle() {
    let dir = TestDir::new();
    let empty_repo = dir.join("empty_repo");
    std::fs::create_dir_all(&empty_repo).unwrap();
    let pki = TestPki::new("tls-grace-ca");
    let (cert_pem, key_pem) = pki.sign_server();
    let cert = write_0600(dir.path(), "server.crt", &cert_pem);
    let key = write_0600(dir.path(), "server.key", &key_pem);

    let client = https_client(&pki.ca_pem, None);
    let mut server = ServerConfig::new(&empty_repo)
        .extra_server_yaml("  graceful_timeout: 10.0")
        .tls(&cert, &key)
        .health_client(client.clone())
        .start_in(dir)
        .await;

    // The bug is with ZERO open connections — not an idle pooled keep-alive.
    // Drop both client handles so their pooled connection closes, then wait
    // for the server to see no established TCP connections at all.
    server.clear_health_client();
    drop(client);
    let close_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while established_tcp(server.pid()) > 0 {
        if tokio::time::Instant::now() > close_deadline {
            panic!("server connections did not close before SIGTERM");
        }
        sleep(Duration::from_millis(100)).await;
    }

    // SIGTERM, then wait for the process to exit within the 3s window.
    unsafe {
        libc::kill(server.pid() as i32, libc::SIGTERM);
    }
    let exited = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(3))
        .await
        .is_some();
    assert!(
        exited,
        "TLS HTTP server did not exit within 3s of SIGTERM with 0 open \
         connections and 0 pending requests — graceful shutdown must complete \
         promptly (observed: it waits out server.graceful_timeout instead)"
    );
}
