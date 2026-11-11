//! HTTP TLS termination: the axum-server `Accept` implementation with mTLS
//! principal injection plus the handshake and connection gates.
//!
//! The certificate store and rotation live in `transport-common::tls`.

pub use engine::request_context::TlsClientPrincipal;
use std::future::Future;
use std::io;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use transport_common::tls::TLS_HANDSHAKE_TIMEOUT;
pub use transport_common::tls::{principal_from_cert, TlsConfigStore, TlsProtocol};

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

#[cfg(test)]
mod tests {
    use super::*;
    use engine::config::TlsSettings;
    use std::net::{IpAddr, Ipv4Addr};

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
