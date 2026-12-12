//! Additive builder for [`ServerConfig`].
//!
//! `ServerConfig` keeps its public fields and `Default`; this builder is the
//! opt-in checked construction path. `build()` runs the same structural
//! checks `Config::validate` applies to the server side (TLS pairing, mTLS
//! prerequisites, UDS exclusivity, minimum version, trusted-proxy CIDRs) and
//! never reads TLS files — PEM contents are validated when the TLS store
//! loads them at startup.

use super::unix_socket_path;
use super::{tls::validate_tls_side, ConfigResult, CorsPolicy, ServerConfig};

/// Builder for [`ServerConfig`].
///
/// Starts from [`ServerConfig::default`] (or a caller-supplied value via
/// [`ServerConfigBuilder::from_config`]); every setter replaces one field and
/// returns the builder. [`ServerConfigBuilder::build`] validates the result.
#[derive(Debug, Clone, Default)]
#[must_use]
pub struct ServerConfigBuilder {
    config: ServerConfig,
}

macro_rules! setters {
    ($($field:ident : $ty:ty),* $(,)?) => {
        $(
            #[doc = concat!("Set [`ServerConfig::", stringify!($field), "`].")]
            #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
            pub fn $field(mut self, value: $ty) -> Self {
                self.config.$field = value;
                self
            }
        )*
    };
}

impl ServerConfigBuilder {
    /// Start from [`ServerConfig::default`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Start from an existing config, keeping every field it already carries.
    pub fn from_config(config: ServerConfig) -> Self {
        Self { config }
    }

    setters! {
        http_port: u16,
        grpc_port: u16,
        metrics_port: u16,
        host: String,
        timeout: f32,
        threads: Option<usize>,
        cache_registry: bool,
        graceful_timeout: f32,
        shutdown_stream_grace_ms: u32,
        keepalive_timeout: f32,
        stream_keepalive_interval_secs: f32,
        stream_channel_size: usize,
        request_body_timeout_secs: f32,
        http2_keepalive_interval_secs: Option<f32>,
        http2_keepalive_timeout_secs: Option<f32>,
        socket_mode: u32,
        compression: bool,
        request_decompression: bool,
        tls_cert_path: Option<String>,
        tls_key_path: Option<String>,
        mtls_ca_path: Option<String>,
        tls_min_version: Option<String>,
        trusted_origins: Vec<String>,
        sequence_ttl_secs: f32,
        max_sequences: usize,
        balance_abs_threshold: u32,
        balance_rel_threshold: f32,
        decoupled_idle_timeout_secs: f32,
        stream_first_chunk_timeout_secs: f32,
        max_concurrent_streaming_dags: usize,
        max_inflight: usize,
        max_connections: usize,
        max_request_body_bytes: Option<usize>,
        max_upload_bytes: Option<u64>,
        trusted_proxies: Vec<String>,
        cors: Option<CorsPolicy>,
    }

    /// Validate and produce the config.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`](super::ConfigError) under the same
    /// conditions as `Config::validate` for the server side: a TLS cert/key
    /// pair set on only one side, `mtls_ca_path` without the pair, TLS
    /// combined with a `unix:` host, a `tls_min_version` other than "1.2" or
    /// "1.3", or a `trusted_proxies` entry that is neither a CIDR network nor
    /// an IP address. TLS file contents are not read here.
    pub fn build(self) -> ConfigResult<ServerConfig> {
        validate_tls_side(
            "server",
            self.config.tls_cert_path.as_deref(),
            self.config.tls_key_path.as_deref(),
            self.config.mtls_ca_path.as_deref(),
            self.config.tls_min_version.as_deref(),
            unix_socket_path(&self.config.host).is_some(),
        )?;
        self.config.trusted_networks()?;
        Ok(self.config)
    }
}

impl ServerConfig {
    /// Start a builder initialized to [`ServerConfig::default`].
    pub fn builder() -> ServerConfigBuilder {
        ServerConfigBuilder::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_without_setters_is_default() {
        let built = ServerConfig::builder().build().unwrap();
        assert_eq!(built, ServerConfig::default());
    }

    #[test]
    fn from_config_preserves_existing_fields() {
        let base = ServerConfig {
            http_port: 9100,
            compression: true,
            ..ServerConfig::default()
        };
        let built = ServerConfigBuilder::from_config(base.clone())
            .build()
            .unwrap();
        assert_eq!(built, base);
    }

    #[test]
    fn every_setter_lands_on_its_field() {
        let cors = CorsPolicy::default();
        let built = ServerConfig::builder()
            .http_port(9000)
            .grpc_port(9001)
            .metrics_port(9002)
            .host("127.0.0.1".to_string())
            .timeout(12.5)
            .threads(Some(4))
            .cache_registry(true)
            .graceful_timeout(11.0)
            .shutdown_stream_grace_ms(1500)
            .keepalive_timeout(7.5)
            .stream_keepalive_interval_secs(15.0)
            .stream_channel_size(128)
            .request_body_timeout_secs(2.5)
            .http2_keepalive_interval_secs(Some(30.0))
            .http2_keepalive_timeout_secs(Some(10.0))
            .socket_mode(0o600)
            .compression(true)
            .request_decompression(true)
            .tls_cert_path(Some("cert.pem".to_string()))
            .tls_key_path(Some("key.pem".to_string()))
            .mtls_ca_path(Some("ca.pem".to_string()))
            .tls_min_version(Some("1.3".to_string()))
            .trusted_origins(vec!["https://console.example".to_string()])
            .sequence_ttl_secs(60.0)
            .max_sequences(1024)
            .balance_abs_threshold(3)
            .balance_rel_threshold(2.0)
            .decoupled_idle_timeout_secs(45.0)
            .stream_first_chunk_timeout_secs(12.5)
            .max_concurrent_streaming_dags(16)
            .max_inflight(512)
            .max_connections(4096)
            .max_request_body_bytes(Some(1024))
            .max_upload_bytes(Some(2048))
            .trusted_proxies(vec!["10.0.0.0/8".to_string()])
            .cors(Some(cors.clone()))
            .build()
            .unwrap();

        assert_eq!(built.http_port, 9000);
        assert_eq!(built.grpc_port, 9001);
        assert_eq!(built.metrics_port, 9002);
        assert_eq!(built.host, "127.0.0.1");
        assert_eq!(built.timeout, 12.5);
        assert_eq!(built.threads, Some(4));
        assert!(built.cache_registry);
        assert_eq!(built.graceful_timeout, 11.0);
        assert_eq!(built.shutdown_stream_grace_ms, 1500);
        assert_eq!(built.keepalive_timeout, 7.5);
        assert_eq!(built.stream_keepalive_interval_secs, 15.0);
        assert_eq!(built.stream_channel_size, 128);
        assert_eq!(built.request_body_timeout_secs, 2.5);
        assert_eq!(built.http2_keepalive_interval_secs, Some(30.0));
        assert_eq!(built.http2_keepalive_timeout_secs, Some(10.0));
        assert_eq!(built.socket_mode, 0o600);
        assert!(built.compression);
        assert!(built.request_decompression);
        assert_eq!(built.tls_cert_path.as_deref(), Some("cert.pem"));
        assert_eq!(built.tls_key_path.as_deref(), Some("key.pem"));
        assert_eq!(built.mtls_ca_path.as_deref(), Some("ca.pem"));
        assert_eq!(built.tls_min_version.as_deref(), Some("1.3"));
        assert_eq!(built.trusted_origins, vec!["https://console.example"]);
        assert_eq!(built.sequence_ttl_secs, 60.0);
        assert_eq!(built.max_sequences, 1024);
        assert_eq!(built.balance_abs_threshold, 3);
        assert_eq!(built.balance_rel_threshold, 2.0);
        assert_eq!(built.decoupled_idle_timeout_secs, 45.0);
        assert_eq!(built.stream_first_chunk_timeout_secs, 12.5);
        assert_eq!(built.max_concurrent_streaming_dags, 16);
        assert_eq!(built.max_inflight, 512);
        assert_eq!(built.max_connections, 4096);
        assert_eq!(built.max_request_body_bytes, Some(1024));
        assert_eq!(built.max_upload_bytes, Some(2048));
        assert_eq!(built.trusted_proxies, vec!["10.0.0.0/8"]);
        assert_eq!(built.cors, Some(cors));
    }

    #[test]
    fn invalid_cidr_is_rejected() {
        let err = ServerConfig::builder()
            .trusted_proxies(vec!["not-a-network".to_string()])
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("not-a-network"), "{err}");
    }

    #[test]
    fn missing_tls_key_is_rejected() {
        let err = ServerConfig::builder()
            .tls_cert_path(Some("cert.pem".to_string()))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("tls_key_path"), "{err}");
    }

    #[test]
    fn missing_tls_cert_is_rejected() {
        let err = ServerConfig::builder()
            .tls_key_path(Some("key.pem".to_string()))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("tls_cert_path"), "{err}");
    }

    #[test]
    fn mtls_without_a_server_pair_is_rejected() {
        let err = ServerConfig::builder()
            .mtls_ca_path(Some("ca.pem".to_string()))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("mtls_ca_path"), "{err}");
    }

    #[test]
    fn invalid_min_version_is_rejected() {
        let err = ServerConfig::builder()
            .tls_cert_path(Some("cert.pem".to_string()))
            .tls_key_path(Some("key.pem".to_string()))
            .tls_min_version(Some("1.1".to_string()))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("tls_min_version"), "{err}");
    }

    #[test]
    fn tls_on_a_uds_host_is_rejected() {
        let err = ServerConfig::builder()
            .host("unix:/tmp/lite-server.sock".to_string())
            .tls_cert_path(Some("cert.pem".to_string()))
            .tls_key_path(Some("key.pem".to_string()))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("UDS"), "{err}");
    }
}
