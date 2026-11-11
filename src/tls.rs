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

/// axum-server `Accept` that terminates TLS with the store's current config
/// and tags each connection's service with the client principal.
#[derive(Clone)]
pub struct RotatingTlsAcceptor {
    store: Arc<TlsConfigStore>,
    /// RN-1: bound concurrent handshakes — the gRPC side (tls_incoming below)
    /// has had this gate since P5-1; the HTTP side was missing it, leaving a
    /// slow-loris opening (one spawned task + TCP connection per attempt,
    /// unbounded).
    handshake_permits: Arc<Semaphore>,
    /// D7: hard connection cap (0 = off). The counter is incremented at
    /// accept and decremented by CountedTlsStream's Drop.
    max_connections: usize,
    open_connections: Arc<std::sync::atomic::AtomicUsize>,
}

/// RN-1: matches the gRPC-side gate in tls_incoming.
const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 1024;

impl RotatingTlsAcceptor {
    pub fn new(store: Arc<TlsConfigStore>) -> Self {
        Self::with_handshake_limit(store, MAX_CONCURRENT_TLS_HANDSHAKES)
    }

    /// RN-1 test hook: a custom limit so gate exhaustion is observable
    /// without opening 1024 connections.
    pub fn with_handshake_limit(store: Arc<TlsConfigStore>, limit: usize) -> Self {
        Self {
            store,
            handshake_permits: Arc::new(Semaphore::new(limit)),
            max_connections: 0,
            open_connections: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// D7: install the hard connection cap (server.max_connections; 0 = off).
    pub fn with_connection_limit(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections;
        self
    }
}

/// L4: wraps the post-handshake TLS stream so the
/// `liteserver_http_connections{transport="tls"}` gauge is held for exactly
/// the connection's lifetime (inc at accept, dec when hyper drops the stream
/// at connection end). Pure delegation otherwise. Unpin: `TlsStream<TcpStream>`
/// is Unpin, so plain field access suffices (no pin-project — it forbids a
/// Drop impl).
pub struct CountedTlsStream {
    inner: tokio_rustls::server::TlsStream<TcpStream>,
    /// D7: the acceptor's open-connection counter (decremented on drop).
    open_connections: Arc<std::sync::atomic::AtomicUsize>,
}

impl CountedTlsStream {
    fn new(
        inner: tokio_rustls::server::TlsStream<TcpStream>,
        open_connections: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        crate::metrics::prometheus::record_http_connection_open("tls");
        Self {
            inner,
            open_connections,
        }
    }
}

impl Unpin for CountedTlsStream {}

/// D7 leak fix: compensates the accept-time `open_connections.fetch_add`
/// unless disarmed. CountedTlsStream — the usual decrement owner — is only
/// constructed after a successful handshake, so every failure branch
/// (handshake permit refused / handshake error / handshake timeout) used to
/// leak a permanent +1 and drift the D7 cap counter upward until
/// max_connections refused ALL TLS connections. The guard is created right
/// after the increment, and disarmed only when CountedTlsStream takes over
/// the decrement duty.
struct ConnectionCountGuard {
    open_connections: Arc<std::sync::atomic::AtomicUsize>,
    armed: bool,
}

impl ConnectionCountGuard {
    fn new(open_connections: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        Self {
            open_connections,
            armed: true,
        }
    }

    /// Hand over the decrement duty to CountedTlsStream (handshake succeeded).
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for ConnectionCountGuard {
    fn drop(&mut self) {
        if self.armed {
            self.open_connections
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

impl Drop for CountedTlsStream {
    fn drop(&mut self) {
        crate::metrics::prometheus::record_http_connection_close("tls");
        self.open_connections
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

impl tokio::io::AsyncRead for CountedTlsStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for CountedTlsStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

impl<S> axum_server::accept::Accept<TcpStream, S> for RotatingTlsAcceptor
where
    S: Clone + Send + 'static,
{
    type Stream = CountedTlsStream;
    type Service = InjectPrincipal<S>;
    type Future =
        std::pin::Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Self::Service)>> + Send>>;

    fn accept(&self, stream: TcpStream, service: S) -> Self::Future {
        let acceptor = self.store.acceptor();
        // D7: refuse over-cap connections at accept (no channel to answer on
        // before the connection exists).
        if self.max_connections > 0
            && self
                .open_connections
                .load(std::sync::atomic::Ordering::Acquire)
                >= self.max_connections
        {
            return Box::pin(async {
                Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "max_connections reached",
                ))
            });
        }
        self.open_connections
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        // D7 leak fix: any early return from here on (permit refusal,
        // handshake error/timeout, dropped future) must return the +1.
        let guard = ConnectionCountGuard::new(self.open_connections.clone());
        let open_connections = self.open_connections.clone();
        // L5: OS-level keepalive on the accepted socket (plaintext path
        // parity — serve_tcp does the same).
        crate::net::set_tcp_keepalive(&stream);
        // RN-1: refuse over-limit handshakes immediately (try_acquire, never
        // queue) — queueing would hold the TCP connection + task unbounded,
        // which is exactly the resource this gate protects.
        let permit = match self.handshake_permits.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                return Box::pin(async {
                    Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "too many concurrent TLS handshakes",
                    ))
                });
            }
        };
        Box::pin(async move {
            let _permit = permit; // held for the handshake duration
            let tls =
                match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                    Ok(res) => res?,
                    Err(_) => {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "TLS handshake timed out",
                        ))
                    }
                };
            let principal = tls
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .map(principal_from_cert);
            // Handshake succeeded: CountedTlsStream owns the decrement from
            // here (its Drop), so the guard must stand down.
            guard.disarm();
            Ok((
                CountedTlsStream::new(tls, open_connections),
                InjectPrincipal {
                    inner: service,
                    principal,
                },
            ))
        })
    }
}

/// Per-connection service wrapper that stamps the mTLS principal onto every
/// request's extensions (the accept-time handshake result is the only source;
/// headers must never set this).
#[derive(Clone)]
pub struct InjectPrincipal<S> {
    inner: S,
    principal: Option<String>,
}

impl<S, ReqBody> tower_service::Service<http::Request<ReqBody>> for InjectPrincipal<S>
where
    S: tower_service::Service<http::Request<ReqBody>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        req.extensions_mut()
            .insert(TlsClientPrincipal(self.principal.clone()));
        self.inner.call(req)
    }
}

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

    /// RN-1 (resource-leak-plan): the HTTP TLS acceptor must bound concurrent
    /// handshakes (slow-loris gate; the gRPC side has had one since P5-1).
    /// With the limit exhausted, a new accept must be refused IMMEDIATELY —
    /// queueing would hold the connection + task unbounded, the exact
    /// resource the gate protects.
    #[tokio::test]
    async fn test_rn1_http_tls_handshake_gate_refuses_over_limit() {
        use axum_server::accept::Accept as _;

        let pki = TestPki::new("rn1-ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, false, "rn1");
        let acceptor = RotatingTlsAcceptor::with_handshake_limit(store, 1);

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let c1 = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (s1, _) = listener.accept().await.unwrap();
        let c2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (s2, _) = listener.accept().await.unwrap();

        // The first accept takes the only permit synchronously (held for the
        // handshake duration; the client never speaks TLS, so the handshake
        // stalls inside the future).
        let first = acceptor.accept(s1, ());
        // The second must be refused immediately — not queued.
        let refused = match tokio::time::timeout(
            std::time::Duration::from_millis(500),
            acceptor.accept(s2, ()),
        )
        .await
        .expect("gate refusal must be immediate")
        {
            Ok(_) => panic!("over-limit handshake must be refused"),
            Err(e) => e,
        };
        assert_eq!(refused.kind(), std::io::ErrorKind::ConnectionRefused);
        assert!(
            refused
                .to_string()
                .contains("too many concurrent TLS handshakes"),
            "unexpected refusal: {refused}"
        );
        drop(first);
        drop(c1);
        drop(c2);
    }

    /// D7 leak fix: the open-connection counter is incremented at accept but
    /// was only decremented by CountedTlsStream's Drop — which is constructed
    /// solely on handshake success. Every refused/failed/timed-out handshake
    /// leaked a permanent +1, drifting the D7 cap counter upward until
    /// max_connections refused ALL TLS connections. These three tests pin the
    /// compensating decrement on each failure branch.
    #[tokio::test]
    async fn d7_counter_released_when_handshake_gate_refuses() {
        use axum_server::accept::Accept as _;
        use std::sync::atomic::Ordering;

        let pki = TestPki::new("d7-gate-ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, false, "d7-gate");
        let acceptor = RotatingTlsAcceptor::with_handshake_limit(store, 1);

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let c1 = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (s1, _) = listener.accept().await.unwrap();
        let c2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (s2, _) = listener.accept().await.unwrap();

        // First accept takes the only permit and stalls (client never speaks
        // TLS); its +1 is legitimately held for the test's duration.
        let first = acceptor.accept(s1, ());
        assert_eq!(acceptor.open_connections.load(Ordering::Acquire), 1);

        // The refused accept must return its +1 immediately.
        let refused = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            acceptor.accept(s2, ()),
        )
        .await
        .expect("gate refusal must be immediate");
        assert!(refused.is_err());
        assert_eq!(
            acceptor.open_connections.load(Ordering::Acquire),
            1,
            "refused handshake must not leak the D7 counter"
        );

        drop(first);
        drop(c1);
        drop(c2);
    }

    #[tokio::test]
    async fn d7_counter_released_when_handshake_fails() {
        use axum_server::accept::Accept as _;
        use std::sync::atomic::Ordering;

        let pki = TestPki::new("d7-fail-ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, false, "d7-fail");
        let acceptor = RotatingTlsAcceptor::new(store);

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();

        // Client drops immediately → rustls accept errors out fast (EOF).
        drop(client);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            acceptor.accept(server, ()),
        )
        .await
        .expect("failed handshake must resolve promptly");
        assert!(result.is_err());
        assert_eq!(
            acceptor.open_connections.load(Ordering::Acquire),
            0,
            "failed handshake must not leak the D7 counter"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn d7_counter_released_when_handshake_times_out() {
        use axum_server::accept::Accept as _;
        use std::sync::atomic::Ordering;

        let pki = TestPki::new("d7-timeout-ca");
        let (store, _dir) = store_for(&pki, TlsProtocol::Http, false, "d7-timeout");
        let acceptor = RotatingTlsAcceptor::new(store);

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        // Client connects but never speaks TLS; paused time auto-advances to
        // the TLS_HANDSHAKE_TIMEOUT timer once the runtime idles.
        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();

        let result = acceptor.accept(server, ()).await;
        let err = match result {
            Ok(_) => panic!("stalled handshake must time out"),
            Err(e) => e,
        };
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            acceptor.open_connections.load(Ordering::Acquire),
            0,
            "timed-out handshake must not leak the D7 counter"
        );
    }
}
