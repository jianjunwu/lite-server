//! TLS/mTLS certificate store and hot rotation.
//!
//! `TlsConfigStore` holds the current `rustls::ServerConfig` behind an
//! `ArcSwap`; every new connection reads its acceptor from the swap, so a
//! rotation applies to the next handshake while in-flight sessions keep the
//! one they negotiated. The transport adapters (axum-server accept and tonic
//! incoming) live in the transport crates; this module is protocol-neutral.
//!
//! Rotation triggers: SIGHUP (unix) or a content-hash poll
//! (`spawn_cert_reloader`) — the poll also covers k8s secret-volume symlink
//! swaps, which per-file `notify` watches miss. A failed reload keeps serving
//! the previous certificate and logs an error; the next poll retries.
//!
//! Deliberate policy: no CRL/OCSP revocation checks (documented out of scope);
//! ring is the only crypto provider in the build graph and every config is
//! built via `builder_with_provider`, so the `builder()` ambiguity cannot
//! occur.

use arc_swap::ArcSwap;
use engine::config::TlsSettings;
use engine::error::AppError;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;
use tokio_rustls::TlsAcceptor;

/// Which protocol a TLS listener terminates; drives the ALPN advertisement.
/// gRPC is HTTP/2-only; HTTP offers h2 with an http/1.1 fallback so probes and
/// simple clients (Prometheus scrape, curl) keep working (with TLS enabled,
/// health probes and internal clients go over https).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsProtocol {
    Http,
    Grpc,
}

/// TLS handshake budget per accepted connection — bounds slow-loris exposure
/// on the accept path.
pub const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

static TLS_VERSIONS_12_UP: &[&rustls::SupportedProtocolVersion] =
    &[&rustls::version::TLS12, &rustls::version::TLS13];
static TLS_VERSIONS_13_ONLY: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS13];

/// Atomic (hash + config) pair so a rotation never exposes a mismatched view.
struct TlsState {
    content_hash: u64,
    config: Arc<ServerConfig>,
}

/// The rotating TLS configuration for one listener side (HTTP or gRPC).
/// Cheap to clone (Arc inside) — the reload driver and the server acceptor
/// share one instance.
pub struct TlsConfigStore {
    settings: TlsSettings,
    protocol: TlsProtocol,
    /// HTTP listener advertises only http/1.1 (ka <= 0). See
    /// load_with_h1_only.
    h1_only: bool,
    state: ArcSwap<TlsState>,
}

impl TlsConfigStore {
    /// Load and fully validate the PEM files at startup (fail fast): unreadable
    /// files, empty/invalid PEM, a key that does not match the certificate, or
    /// an mTLS CA bundle with no usable certificate are all startup errors.
    ///
    /// # Errors
    /// Returns `AppError::Config` when a PEM file cannot be read or parsed,
    /// the certificate file has no certificates, the key file has no private
    /// key, the key does not match the leaf certificate, or an mTLS CA bundle
    /// is missing or yields no usable root.
    pub fn load(settings: &TlsSettings, protocol: TlsProtocol) -> Result<Self, AppError> {
        Self::load_with_h1_only(settings, protocol, false)
    }

    /// `h1_only` restricts the HTTP ALPN
    /// advertisement to http/1.1 — the only honest way to disable keep-alive
    /// on the TLS path, since `Connection: close` has no h2 equivalent and
    /// hyper-util's auto builder sniffs h2 regardless of http1_only(). The
    /// flag is stored so cert rotation rebuilds keep the restriction.
    ///
    /// # Errors
    /// Same conditions as [`Self::load`].
    pub fn load_with_h1_only(
        settings: &TlsSettings,
        protocol: TlsProtocol,
        h1_only: bool,
    ) -> Result<Self, AppError> {
        let pem = read_pem_files(settings)?;
        let config = build_server_config(settings, protocol, h1_only, &pem)?;
        warn_if_key_world_readable(&settings.key_path);
        Ok(Self {
            settings: settings.clone(),
            protocol,
            h1_only,
            state: ArcSwap::from_pointee(TlsState {
                content_hash: pem.content_hash(),
                config: Arc::new(config),
            }),
        })
    }

    /// Acceptor snapshot for new connections. Cheap (Arc clone); each accepted
    /// connection takes a fresh snapshot so a rotation applies to the NEXT
    /// handshake while in-flight connections keep their negotiated session.
    pub fn acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(self.state.load().config.clone())
    }

    /// Re-read the PEM files; rebuild and swap the config only when the
    /// content changed. Returns whether a rotation happened. On any error the
    /// previous configuration keeps serving (rotation is retried by the next
    /// poll/SIGHUP).
    ///
    /// # Errors
    /// Returns `AppError::Config` under the same conditions as
    /// [`Self::load`]; the previously loaded configuration stays active.
    pub fn reload(&self) -> Result<bool, AppError> {
        let pem = read_pem_files(&self.settings)?;
        self.apply_pem(pem)
    }

    /// Async reload for the background driver. PEM reads go through
    /// `tokio::fs` so a slow or stalled filesystem cannot block a runtime
    /// worker (a current-thread runtime would otherwise stall every task).
    ///
    /// # Errors
    /// Same conditions as [`Self::load`]; the previously loaded configuration
    /// stays active.
    pub async fn reload_async(&self) -> Result<bool, AppError> {
        let pem = read_pem_files_async(&self.settings).await?;
        self.apply_pem(pem)
    }

    /// Rebuild and swap the config from already-read PEM bytes, only when the
    /// content changed. On a parse/build error the previous store is untouched.
    fn apply_pem(&self, pem: PemFiles) -> Result<bool, AppError> {
        let hash = pem.content_hash();
        if self.state.load().content_hash == hash {
            return Ok(false);
        }
        let config = build_server_config(&self.settings, self.protocol, self.h1_only, &pem)?;
        self.state.store(Arc::new(TlsState {
            content_hash: hash,
            config: Arc::new(config),
        }));
        Ok(true)
    }

    /// File group description for reload logs.
    pub fn describe(&self) -> String {
        format!("cert={}", self.settings.cert_path)
    }
}

struct PemFiles {
    cert: Vec<u8>,
    key: Vec<u8>,
    ca: Option<Vec<u8>>,
}

impl PemFiles {
    fn content_hash(&self) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.cert.hash(&mut h);
        self.key.hash(&mut h);
        self.ca.hash(&mut h);
        h.finish()
    }
}

fn read_pem_files(settings: &TlsSettings) -> Result<PemFiles, AppError> {
    let read = |path: &str| {
        std::fs::read(path)
            .map_err(|e| AppError::Config(format!("failed to read TLS file {}: {}", path, e)))
    };
    Ok(PemFiles {
        cert: read(&settings.cert_path)?,
        key: read(&settings.key_path)?,
        ca: match &settings.mtls_ca_path {
            Some(p) => Some(read(p)?),
            None => None,
        },
    })
}

/// Async sibling of [`read_pem_files`] for the reload driver. `tokio::fs`
/// dispatches the blocking read to the blocking pool, keeping the runtime
/// worker free while a slow filesystem (or a hung network mount) is read.
async fn read_pem_files_async(settings: &TlsSettings) -> Result<PemFiles, AppError> {
    async fn read(path: &str) -> Result<Vec<u8>, AppError> {
        tokio::fs::read(path)
            .await
            .map_err(|e| AppError::Config(format!("failed to read TLS file {}: {}", path, e)))
    }
    Ok(PemFiles {
        cert: read(&settings.cert_path).await?,
        key: read(&settings.key_path).await?,
        ca: match &settings.mtls_ca_path {
            Some(p) => Some(read(p).await?),
            None => None,
        },
    })
}

/// Warn (not fail) when the private key is group/world-readable — 0o600 is the
/// recommendation, but group-readable deployments (0o640 with a service
/// group) are legitimate, so this stays a warning.
fn warn_if_key_world_readable(key_path: &str) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(key_path) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                tracing::warn!(
                    "TLS private key {} has mode {:o} — group/world-readable; recommend chmod 0600",
                    key_path,
                    mode
                );
            }
        }
    }
    #[cfg(not(unix))]
    let _ = key_path;
}

fn build_server_config(
    settings: &TlsSettings,
    protocol: TlsProtocol,
    h1_only: bool,
    pem: &PemFiles,
) -> Result<ServerConfig, AppError> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &pem.cert[..])
        .collect::<Result<_, _>>()
        .map_err(|e| {
            AppError::Config(format!(
                "failed to parse TLS certificate {}: {}",
                settings.cert_path, e
            ))
        })?;
    if certs.is_empty() {
        return Err(AppError::Config(format!(
            "TLS certificate file {} contains no certificates",
            settings.cert_path
        )));
    }
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut &pem.key[..])
        .map_err(|e| {
            AppError::Config(format!(
                "failed to parse TLS private key {}: {}",
                settings.key_path, e
            ))
        })?
        .ok_or_else(|| {
            AppError::Config(format!(
                "TLS private key file {} contains no private key",
                settings.key_path
            ))
        })?;

    let versions = match settings.min_version.as_str() {
        "1.3" => TLS_VERSIONS_13_ONLY,
        _ => TLS_VERSIONS_12_UP, // values gated by Config::validate
    };
    let builder =
        ServerConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
            .with_protocol_versions(versions)
            .map_err(|e| AppError::Config(format!("TLS protocol version setup failed: {}", e)))?;

    let builder = match &pem.ca {
        Some(ca_pem) => {
            let mut roots = RootCertStore::empty();
            let mut added = 0usize;
            for cert in rustls_pemfile::certs(&mut &ca_pem[..]) {
                let cert = cert.map_err(|e| {
                    AppError::Config(format!("failed to parse mTLS CA bundle: {}", e))
                })?;
                roots.add(cert).map_err(|e| {
                    AppError::Config(format!("invalid CA certificate in mTLS bundle: {}", e))
                })?;
                added += 1;
            }
            if added == 0 {
                return Err(AppError::Config(
                    "mTLS CA bundle contains no certificates".to_string(),
                ));
            }
            // mTLS: a client certificate is REQUIRED. webpki verifies chain +
            // clientAuth EKU against these roots; CRL/OCSP is out of scope.
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| AppError::Config(format!("failed to build mTLS verifier: {}", e)))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };

    // with_single_cert also rejects a key that does not match the leaf cert.
    let mut config = builder.with_single_cert(certs, key).map_err(|e| {
        AppError::Config(format!(
            "TLS certificate/key load failed ({} / {}): {}",
            settings.cert_path, settings.key_path, e
        ))
    })?;
    config.alpn_protocols = match protocol {
        TlsProtocol::Grpc => vec![b"h2".to_vec()],
        // h1_only (ka <= 0) drops the h2 offer entirely.
        TlsProtocol::Http if h1_only => vec![b"http/1.1".to_vec()],
        TlsProtocol::Http => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
    };
    Ok(config)
}

/// mTLS client principal (`RequestContext.principal`): URI SAN (SPIFFE-style)
/// first, then DNS SAN, then the subject DN; a cert that fails to parse falls
/// back to its SHA-256 fingerprint. The certificate was already chain-verified
/// by the TLS handshake — this is extraction only.
pub fn principal_from_cert(der: &CertificateDer<'_>) -> String {
    use x509_parser::nom::AsBytes;
    if let Ok((_, cert)) = x509_parser::parse_x509_certificate(der.as_bytes()) {
        if let Ok(Some(san)) = cert.subject_alternative_name() {
            let mut dns = None;
            for name in &san.value.general_names {
                match name {
                    x509_parser::extensions::GeneralName::URI(uri) => return uri.to_string(),
                    x509_parser::extensions::GeneralName::DNSName(d) if dns.is_none() => {
                        dns = Some(d.to_string())
                    }
                    _ => {}
                }
            }
            if let Some(dns) = dns {
                return dns;
            }
        }
        let dn = cert.subject().to_string();
        if !dn.is_empty() {
            return dn;
        }
    }
    sha256_fingerprint(der.as_bytes())
}

fn sha256_fingerprint(der: &[u8]) -> String {
    use sha2::Digest;
    use std::fmt::Write as _;
    let digest = sha2::Sha256::digest(der);
    let mut s = String::with_capacity(7 + 64);
    s.push_str("sha256:");
    for b in digest {
        let _ = write!(s, "{:02x}", b);
    }
    s
}

/// Reload driver: fires on SIGHUP (unix) and on a fixed content-hash poll.
/// The poll reads through symlinks, so k8s secret-volume rotations (atomic
/// symlink swap) are covered without `notify`. Rotation applies to new
/// connections only; established sessions are untouched. Returns the task
/// handle so the server's shutdown path can abort it — an uncoordinated
/// reloader kept its SIGHUP handler armed through the drain window.
pub fn spawn_cert_reloader(
    stores: Vec<Arc<TlsConfigStore>>,
    poll_interval: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    if stores.is_empty() {
        return None;
    }
    Some(tokio::spawn(async move {
        #[cfg(unix)]
        let mut sighup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::warn!(
                    "failed to install SIGHUP handler; TLS reload is poll-only: {}",
                    e
                );
                None
            }
        };
        let mut tick = tokio::time::interval(poll_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            #[cfg(unix)]
            tokio::select! {
                _ = tick.tick() => {}
                _ = async {
                    match sighup.as_mut() {
                        Some(s) => s.recv().await,
                        None => std::future::pending::<Option<()>>().await,
                    }
                } => {
                    tracing::info!("SIGHUP received, reloading TLS certificates");
                }
            }
            #[cfg(not(unix))]
            tick.tick().await;

            for store in &stores {
                match store.reload_async().await {
                    Ok(true) => tracing::info!("TLS certificate rotated ({})", store.describe()),
                    Ok(false) => {}
                    Err(e) => tracing::error!(
                        "TLS certificate reload failed for {} — keeping previous certificate: {}",
                        store.describe(),
                        e
                    ),
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn self_signed_pem() -> PemFiles {
        let key = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        let cert = params.self_signed(&key).unwrap();
        PemFiles {
            cert: cert.pem().into_bytes(),
            key: key.serialize_pem().into_bytes(),
            ca: None,
        }
    }

    /// Unique temp dir removed on drop (including on panic).
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "lite-server-tls-{tag}-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn write(&self, name: &str, bytes: &[u8]) -> String {
            let path = self.0.join(name);
            std::fs::write(&path, bytes).unwrap();
            path.to_string_lossy().into_owned()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn settings(cert: String, key: String) -> TlsSettings {
        TlsSettings {
            cert_path: cert,
            key_path: key,
            mtls_ca_path: None,
            min_version: "1.2".to_string(),
        }
    }

    /// The async reload driver must read files off the runtime worker and keep
    /// the previous store when the new PEM does not parse.
    #[tokio::test]
    async fn reload_async_rotates_and_keeps_previous_on_parse_error() {
        let dir = TempDir::new("reload");
        let first = self_signed_pem();
        let cert = dir.write("server.crt", &first.cert);
        let key = dir.write("server.key", &first.key);
        let store = TlsConfigStore::load(&settings(cert.clone(), key.clone()), TlsProtocol::Http)
            .expect("initial load");

        assert!(
            !store.reload_async().await.expect("unchanged files reload"),
            "an unchanged content hash must not rotate"
        );

        let second = self_signed_pem();
        std::fs::write(&cert, &second.cert).unwrap();
        std::fs::write(&key, &second.key).unwrap();
        assert!(
            store.reload_async().await.expect("changed files reload"),
            "changed files must rotate"
        );
        let good_hash = store.state.load().content_hash;

        std::fs::write(&key, b"not a private key").unwrap();
        assert!(
            store.reload_async().await.is_err(),
            "an unparseable key must surface a reload error"
        );
        assert_eq!(
            store.state.load().content_hash,
            good_hash,
            "a failed reload must keep the previous certificate"
        );
        // The old store is still usable for new handshakes.
        let _ = store.acceptor();
    }

    /// The pure byte->store helper swaps only on a content change and leaves
    /// the working store untouched when construction fails.
    #[test]
    fn apply_pem_swaps_only_on_change_and_keeps_previous_on_error() {
        let dir = TempDir::new("apply");
        let first = self_signed_pem();
        let cert = dir.write("server.crt", &first.cert);
        let key = dir.write("server.key", &first.key);
        let store = TlsConfigStore::load(&settings(cert, key), TlsProtocol::Http).expect("load");

        let second = self_signed_pem();
        let same = PemFiles {
            cert: second.cert.clone(),
            key: second.key.clone(),
            ca: None,
        };
        assert!(
            store.apply_pem(second).expect("valid new pem rotates"),
            "new content must rotate"
        );
        let rotated_hash = store.state.load().content_hash;
        assert!(
            !store.apply_pem(same).expect("identical pem"),
            "identical content must not rotate"
        );
        assert!(store
            .apply_pem(PemFiles {
                cert: b"garbage".to_vec(),
                key: b"garbage".to_vec(),
                ca: None,
            })
            .is_err());
        assert_eq!(
            store.state.load().content_hash,
            rotated_hash,
            "a failed rebuild must keep the previous store"
        );
    }

    /// h1_only must restrict the HTTP ALPN
    /// advertisement to http/1.1 (ka <= 0 on the TLS path); the default keeps
    /// the h2 + http/1.1 offer.
    #[test]
    fn k2_h1_only_alpn_advertises_only_http11() {
        let pem = self_signed_pem();
        // cert/key paths only appear in error messages here.
        let s = TlsSettings {
            cert_path: "cert".to_string(),
            key_path: "key".to_string(),
            mtls_ca_path: None,
            min_version: "1.2".to_string(),
        };
        let cfg = build_server_config(&s, TlsProtocol::Http, true, &pem).expect("config");
        assert_eq!(cfg.alpn_protocols, vec![b"http/1.1".to_vec()]);
        let cfg = build_server_config(&s, TlsProtocol::Http, false, &pem).expect("config");
        assert_eq!(
            cfg.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
    }
}
