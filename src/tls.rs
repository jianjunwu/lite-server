//! HTTP and gRPC TLS termination adapters.
//!
//! The certificate store and rotation live in `transport-common::tls`; this
//! module owns the axum-server `Accept` implementation (mTLS principal
//! injection, handshake/connection gates) and the tonic incoming stream.

pub use crate::request_context::TlsClientPrincipal;
#[cfg(test)]
use engine::config::TlsSettings;
#[cfg(test)]
use rustls::pki_types::CertificateDer;
#[cfg(test)]
use rustls::RootCertStore;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use transport_common::tls::TLS_HANDSHAKE_TIMEOUT;
pub use transport_common::tls::{
    principal_from_cert, spawn_cert_reloader, TlsConfigStore, TlsProtocol,
};
pub use transport_http::tls::{CountedTlsStream, InjectPrincipal, RotatingTlsAcceptor};

/// gRPC-side TLS incoming stream (P5-1): accepts TCP, runs each handshake in
/// its own task (a stalled handshake never blocks new accepts), and yields
/// post-handshake `TlsStream<TcpStream>` items. tonic's blanket
/// `Connected for TlsStream<TcpStream>` impl then puts `TlsConnectInfo`
/// (remote addr + peer certs) into every request's extensions, so
/// `Request::remote_addr()` and the mTLS principal work unchanged.
///
/// The accept loop exits on `stop` (the server's shutdown signal) or when the
/// receiving end is dropped.
pub fn tls_incoming(
    listener: tokio::net::TcpListener,
    store: Arc<TlsConfigStore>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> impl tokio_stream::Stream<Item = io::Result<tokio_rustls::server::TlsStream<TcpStream>>> {
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    // Bound concurrent TLS handshakes so a slow-loris-style attacker cannot
    // pin unbounded tasks/connections in the handshake stage (the per-
    // connection `TLS_HANDSHAKE_TIMEOUT` bounds each one; this caps how many
    // run at once). The permit is acquired BEFORE accept so both in-flight
    // connections and handshakes are capped; it is held only for the handshake
    // duration and released when the spawned task ends.
    const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 1024;
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_TLS_HANDSHAKES));
    tokio::spawn(async move {
        tokio::pin!(stop);
        loop {
            let permit = tokio::select! {
                biased;
                _ = &mut stop => break,
                p = permits.clone().acquire_owned() => match p {
                    Ok(p) => p,
                    // Semaphore never closes (its Arc outlives the loop).
                    Err(_) => break,
                },
            };
            let accepted = tokio::select! {
                res = listener.accept() => res,
                _ = &mut stop => break,
            };
            let (stream, _peer) = match accepted {
                Ok(pair) => pair,
                Err(e) => {
                    // Transient accept failure (e.g. EMFILE): brief backoff,
                    // keep the listener alive (mirrors tonic's continue-on-
                    // transient accept-error policy). Release the permit first
                    // so the backoff doesn't hold a handshake slot.
                    tracing::debug!("TLS accept error: {}", e);
                    drop(permit);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let acceptor = store.acceptor();
            let tx = tx.clone();
            tokio::spawn(async move {
                let _permit = permit; // released when the task ends
                let result = match tokio::time::timeout(
                    TLS_HANDSHAKE_TIMEOUT,
                    acceptor.accept(stream),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "TLS handshake timed out",
                    )),
                };
                match result {
                    Ok(tls) => {
                        // Receiver gone → server is shutting down.
                        let _ = tx.send(Ok(tls)).await;
                    }
                    Err(e) => {
                        tracing::debug!("TLS handshake failed: {}", e);
                    }
                }
            });
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::ServerName;
    use std::net::{IpAddr, Ipv4Addr};
    use tokio_rustls::TlsConnector;

    // ----- rcgen test PKI -----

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

        fn sign_server(&self) -> (String, String) {
            let mut params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            params.subject_alt_names = vec![
                rcgen::SanType::DnsName("localhost".try_into().unwrap()),
                rcgen::SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ];
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &self.ca_cert, &self.ca_key).unwrap();
            (cert.pem(), key.serialize_pem())
        }

        fn sign_client(&self, sans: Vec<rcgen::SanType>, cn: Option<&str>) -> (String, String) {
            let mut params = rcgen::CertificateParams::default();
            params.subject_alt_names = sans;
            if let Some(cn) = cn {
                params
                    .distinguished_name
                    .push(rcgen::DnType::CommonName, cn);
            }
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &self.ca_cert, &self.ca_key).unwrap();
            (cert.pem(), key.serialize_pem())
        }
    }

    fn write_file(dir: &std::path::Path, name: &str, content: &str) -> String {
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        path.to_string_lossy().to_string()
    }

    fn tempdir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lite-server-tls-test-{}-{}",
            tag,
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn settings(cert: &str, key: &str, ca: Option<&str>) -> TlsSettings {
        TlsSettings {
            cert_path: cert.to_string(),
            key_path: key.to_string(),
            mtls_ca_path: ca.map(String::from),
            min_version: "1.2".to_string(),
        }
    }

    /// Set up a store + temp files; returns (store, paths of cert/key files).
    fn store_for(
        pki: &TestPki,
        protocol: TlsProtocol,
        mtls: bool,
        tag: &str,
    ) -> (Arc<TlsConfigStore>, std::path::PathBuf) {
        let dir = tempdir(tag);
        let (cert_pem, key_pem) = pki.sign_server();
        let cert = write_file(&dir, "server.crt", &cert_pem);
        let key = write_file(&dir, "server.key", &key_pem);
        let ca = if mtls {
            Some(write_file(&dir, "ca.crt", &pki.ca_pem))
        } else {
            None
        };
        let s = settings(&cert, &key, ca.as_deref());
        let store = TlsConfigStore::load(&s, protocol).expect("store load");
        (Arc::new(store), dir)
    }

    fn client_config(pki: &TestPki, client: Option<(String, String)>) -> rustls::ClientConfig {
        client_config_versions(
            pki,
            client,
            &[&rustls::version::TLS12, &rustls::version::TLS13],
        )
    }

    fn client_config_versions(
        pki: &TestPki,
        client: Option<(String, String)>,
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> rustls::ClientConfig {
        let mut roots = RootCertStore::empty();
        roots
            .add(
                rustls_pemfile::certs(&mut pki.ca_pem.as_bytes())
                    .next()
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
        let builder = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots);
        match client {
            Some((cert_pem, key_pem)) => {
                let certs: Vec<_> = rustls_pemfile::certs(&mut cert_pem.as_bytes())
                    .collect::<Result<_, _>>()
                    .unwrap();
                let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
                    .unwrap()
                    .unwrap();
                builder.with_client_auth_cert(certs, key).unwrap()
            }
            None => builder.with_no_client_auth(),
        }
    }

    /// Run one handshake: server accepts once on an ephemeral loopback port,
    /// client connects with `server_name`. Returns (server result, client result).
    async fn run_handshake(
        store: Arc<TlsConfigStore>,
        client_config: rustls::ClientConfig,
        server_name: &str,
    ) -> (
        io::Result<tokio_rustls::server::TlsStream<TcpStream>>,
        io::Result<tokio_rustls::client::TlsStream<TcpStream>>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            store.acceptor().accept(stream).await
        });
        let connector = TlsConnector::from(Arc::new(client_config));
        let client_stream = TcpStream::connect(addr).await.unwrap();
        let client_result = connector
            .connect(
                ServerName::try_from(server_name.to_string()).unwrap(),
                client_stream,
            )
            .await;
        let server_result = server_task.await.unwrap();
        (server_result, client_result)
    }

    /// The certificate the *server* presented, as seen by the client.
    fn server_cert_seen_by_client(
        tls: &tokio_rustls::client::TlsStream<TcpStream>,
    ) -> Option<CertificateDer<'static>> {
        tls.get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
            .cloned()
    }

    /// The certificate the *client* presented, as seen by the server (mTLS).
    fn client_cert_seen_by_server(
        tls: &tokio_rustls::server::TlsStream<TcpStream>,
    ) -> Option<CertificateDer<'static>> {
        tls.get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
            .cloned()
    }

    fn pem_first_der(pem: &str) -> CertificateDer<'static> {
        rustls_pemfile::certs(&mut pem.as_bytes())
            .next()
            .unwrap()
            .unwrap()
    }

    // ----- store load validation -----

    #[test]
    fn load_rejects_bad_cert_pem() {
        let dir = tempdir("badcert");
        let cert = write_file(&dir, "server.crt", "not a pem");
        let key = write_file(&dir, "server.key", "also not a pem");
        let err = TlsConfigStore::load(&settings(&cert, &key, None), TlsProtocol::Http)
            .err()
            .expect("load must fail");
        assert!(err.to_string().contains("no certificates"), "{err}");
    }

    #[test]
    fn load_rejects_mismatched_key() {
        let pki = TestPki::new("ca");
        let dir = tempdir("mismatch");
        let (cert_pem, _key) = pki.sign_server();
        let (_c2, key2) = pki.sign_server(); // different keypair
        let cert = write_file(&dir, "server.crt", &cert_pem);
        let key = write_file(&dir, "server.key", &key2);
        let err = TlsConfigStore::load(&settings(&cert, &key, None), TlsProtocol::Http)
            .err()
            .expect("load must fail");
        assert!(err.to_string().contains("certificate/key"), "{err}");
    }

    #[test]
    fn load_rejects_empty_ca_bundle() {
        let pki = TestPki::new("ca");
        let dir = tempdir("emptyca");
        let (cert_pem, key_pem) = pki.sign_server();
        let cert = write_file(&dir, "server.crt", &cert_pem);
        let key = write_file(&dir, "server.key", &key_pem);
        let ca = write_file(&dir, "ca.crt", "");
        let err = TlsConfigStore::load(&settings(&cert, &key, Some(&ca)), TlsProtocol::Http)
            .err()
            .expect("load must fail");
        assert!(err.to_string().contains("no certificates"), "{err}");
    }

    // ----- handshakes: one-way TLS / mTLS accept & reject -----

    #[tokio::test]
    async fn one_way_tls_handshake_works_with_h2_alpn() {
        let pki = TestPki::new("ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, false, "oneway");
        let mut cfg = client_config(&pki, None);
        cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let (server, client) = run_handshake(store, cfg, "localhost").await;
        let server = server.expect("server handshake");
        let client = client.expect("client handshake");
        assert_eq!(client.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
        assert!(
            client_cert_seen_by_server(&server).is_none(),
            "one-way TLS has no client cert"
        );
    }

    #[tokio::test]
    async fn http_alpn_falls_back_to_http11_for_h1_only_clients() {
        let pki = TestPki::new("ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, false, "alpn11");
        let mut cfg = client_config(&pki, None);
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let (server, client) = run_handshake(store, cfg, "localhost").await;
        server.expect("server handshake");
        let client = client.expect("client handshake");
        assert_eq!(
            client.get_ref().1.alpn_protocol(),
            Some(b"http/1.1".as_slice())
        );
    }

    #[tokio::test]
    async fn mtls_accepts_client_cert_signed_by_ca() {
        let pki = TestPki::new("ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Grpc, true, "mtlsok");
        let client_cert = pki.sign_client(
            vec![rcgen::SanType::URI("spiffe://ns/svc".try_into().unwrap())],
            None,
        );
        let (server, client) = run_handshake(
            store,
            client_config(&pki, Some(client_cert.clone())),
            "localhost",
        )
        .await;
        let server = server.expect("server handshake");
        client.expect("client handshake");
        let peer = client_cert_seen_by_server(&server).expect("client cert must be presented");
        assert_eq!(peer, pem_first_der(&client_cert.0));
    }

    #[tokio::test]
    async fn mtls_rejects_client_without_certificate() {
        // 蓝图测试项：mTLS 无客户端证书握手拒绝。
        let pki = TestPki::new("ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Grpc, true, "mtlsno");
        let (server, _client) = run_handshake(store, client_config(&pki, None), "localhost").await;
        assert!(
            server.is_err(),
            "server must abort when the client sends no certificate"
        );
    }

    #[tokio::test]
    async fn mtls_rejects_client_cert_from_foreign_ca() {
        let pki = TestPki::new("ca");
        let foreign = TestPki::new("foreign-ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, true, "mtlsbad");
        let foreign_client = foreign.sign_client(
            vec![rcgen::SanType::DnsName("evil".try_into().unwrap())],
            None,
        );
        // Client trusts our CA (so it completes its side), but presents a cert
        // signed by a foreign CA → server must reject.
        let (server, _client) = run_handshake(
            store,
            client_config(&pki, Some(foreign_client)),
            "localhost",
        )
        .await;
        assert!(
            server.is_err(),
            "server must reject a client cert from an unknown CA"
        );
    }

    #[tokio::test]
    async fn tls13_only_store_rejects_tls12_client() {
        let pki = TestPki::new("ca");
        let dir = tempdir("tls13");
        let (cert_pem, key_pem) = pki.sign_server();
        let cert = write_file(&dir, "server.crt", &cert_pem);
        let key = write_file(&dir, "server.key", &key_pem);
        let mut s = settings(&cert, &key, None);
        s.min_version = "1.3".to_string();
        let store = Arc::new(TlsConfigStore::load(&s, TlsProtocol::Grpc).unwrap());

        // TLS 1.2-only client → version alert.
        let cfg12 = client_config_versions(&pki, None, &[&rustls::version::TLS12]);
        let (server, _c) = run_handshake(store.clone(), cfg12, "localhost").await;
        assert!(
            server.is_err(),
            "TLS 1.2 client must be rejected by a 1.3-only server"
        );

        // TLS 1.3 client → ok.
        let cfg13 = client_config_versions(&pki, None, &[&rustls::version::TLS13]);
        let (server, client) = run_handshake(store, cfg13, "localhost").await;
        server.expect("1.3 server handshake");
        client.expect("1.3 client handshake");
    }

    // ----- principal extraction -----

    #[test]
    fn principal_prefers_uri_san() {
        let pki = TestPki::new("ca");
        let (cert_pem, _) = pki.sign_client(
            vec![
                rcgen::SanType::DnsName("fallback.example".try_into().unwrap()),
                rcgen::SanType::URI("spiffe://ns/svc".try_into().unwrap()),
            ],
            Some("cn-client"),
        );
        assert_eq!(
            principal_from_cert(&pem_first_der(&cert_pem)),
            "spiffe://ns/svc"
        );
    }

    #[test]
    fn principal_falls_back_to_dns_san_then_dn() {
        let pki = TestPki::new("ca");
        let (dns_cert, _) = pki.sign_client(
            vec![rcgen::SanType::DnsName(
                "client.example".try_into().unwrap(),
            )],
            Some("cn-client"),
        );
        assert_eq!(
            principal_from_cert(&pem_first_der(&dns_cert)),
            "client.example"
        );

        let (dn_cert, _) = pki.sign_client(vec![], Some("dn-client"));
        let principal = principal_from_cert(&pem_first_der(&dn_cert));
        assert!(
            principal.contains("CN=dn-client"),
            "DN principal: {principal}"
        );
    }

    // ----- hot rotation -----

    #[tokio::test]
    async fn reload_rotates_certificate_for_new_connections() {
        let pki = TestPki::new("ca");
        let dir = tempdir("rotate");
        let (cert1_pem, key1_pem) = pki.sign_server();
        let cert = write_file(&dir, "server.crt", &cert1_pem);
        let key = write_file(&dir, "server.key", &key1_pem);
        let store = Arc::new(
            TlsConfigStore::load(&settings(&cert, &key, None), TlsProtocol::Http).unwrap(),
        );

        // Unchanged files → no-op.
        assert!(!store.reload().unwrap());

        let (_, client) =
            run_handshake(store.clone(), client_config(&pki, None), "localhost").await;
        assert_eq!(
            server_cert_seen_by_client(&client.unwrap()),
            Some(pem_first_der(&cert1_pem)),
            "first handshake serves cert1"
        );

        // Swap in cert2 → reload rotates; new handshakes see cert2.
        let (cert2_pem, key2_pem) = pki.sign_server();
        std::fs::write(&cert, &cert2_pem).unwrap();
        std::fs::write(&key, &key2_pem).unwrap();
        assert!(store.reload().unwrap(), "changed files must rotate");

        let (_, client) =
            run_handshake(store.clone(), client_config(&pki, None), "localhost").await;
        assert_eq!(
            server_cert_seen_by_client(&client.unwrap()),
            Some(pem_first_der(&cert2_pem)),
            "post-reload handshake must serve cert2"
        );
    }

    #[tokio::test]
    async fn failed_reload_keeps_previous_certificate() {
        let pki = TestPki::new("ca");
        let dir = tempdir("reloadfail");
        let (cert_pem, key_pem) = pki.sign_server();
        let cert = write_file(&dir, "server.crt", &cert_pem);
        let key = write_file(&dir, "server.key", &key_pem);
        let store = Arc::new(
            TlsConfigStore::load(&settings(&cert, &key, None), TlsProtocol::Http).unwrap(),
        );

        // Corrupt the cert file mid-rotation → reload errors, old cert serves.
        std::fs::write(&cert, "garbage").unwrap();
        assert!(store.reload().is_err());
        let (_, client) = run_handshake(store, client_config(&pki, None), "localhost").await;
        assert_eq!(
            server_cert_seen_by_client(&client.unwrap()),
            Some(pem_first_der(&cert_pem)),
            "failed reload must keep the previous certificate"
        );
    }

    // ----- tls_incoming -----

    #[tokio::test]
    async fn tls_incoming_yields_handshaken_streams_and_stops() {
        use tokio_stream::StreamExt;
        let pki = TestPki::new("ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Grpc, false, "incoming");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let mut incoming = Box::pin(tls_incoming(listener, store, async {
            let _ = stop_rx.await;
        }));

        let connector = TlsConnector::from(Arc::new(client_config(&pki, None)));
        let client = TcpStream::connect(addr).await.unwrap();
        let client_task = tokio::spawn(async move {
            connector
                .connect(
                    ServerName::try_from("localhost".to_string()).unwrap(),
                    client,
                )
                .await
        });
        let server_tls = incoming
            .next()
            .await
            .expect("one connection")
            .expect("handshake ok");
        assert_eq!(
            server_tls.get_ref().1.alpn_protocol(),
            None,
            "client offered no ALPN in this test"
        );
        client_task.await.unwrap().expect("client handshake");
        let _ = stop_tx.send(());
    }
}
