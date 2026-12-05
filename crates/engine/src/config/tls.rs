//! TLS structural validation and settings resolution.
//!
//! Kept out of `config.rs` so the config module does not grow past the
//! file-size ratchet. The checks here are structural only (pairing, mTLS
//! prerequisites, UDS exclusivity, minimum version); file contents are
//! checked later when the TLS store loads the PEMs.

use super::{ConfigError, ConfigResult, GrpcConfig, ServerConfig};

/// Resolved TLS file group for one side (HTTP or gRPC). Produced by
/// `tls_settings()` only when cert+key are both set (pair consistency is
/// enforced by `Config::validate`, which runs before this is consulted).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsSettings {
    pub cert_path: String,
    pub key_path: String,
    pub mtls_ca_path: Option<String>,
    /// "1.2" (default) or "1.3" — validated values only.
    pub min_version: String,
}

impl ServerConfig {
    /// TLS is enabled iff cert+key are both set.
    pub fn tls_settings(&self) -> Option<TlsSettings> {
        tls_settings_from(
            self.tls_cert_path.as_deref(),
            self.tls_key_path.as_deref(),
            self.mtls_ca_path.as_deref(),
            self.tls_min_version.as_deref(),
        )
    }
}

impl GrpcConfig {
    /// TLS is enabled iff cert+key are both set.
    pub fn tls_settings(&self) -> Option<TlsSettings> {
        tls_settings_from(
            self.tls_cert_path.as_deref(),
            self.tls_key_path.as_deref(),
            self.mtls_ca_path.as_deref(),
            self.tls_min_version.as_deref(),
        )
    }
}

fn tls_settings_from(
    cert: Option<&str>,
    key: Option<&str>,
    ca: Option<&str>,
    min_version: Option<&str>,
) -> Option<TlsSettings> {
    match (cert, key) {
        (Some(c), Some(k)) => Some(TlsSettings {
            cert_path: c.to_string(),
            key_path: k.to_string(),
            mtls_ca_path: ca.map(String::from),
            min_version: min_version.unwrap_or("1.2").to_string(),
        }),
        _ => None,
    }
}

/// Shared per-side TLS structural checks. `side` is "server" or "grpc"
/// for error messages that name the exact YAML path.
pub(super) fn validate_tls_side(
    side: &str,
    cert: Option<&str>,
    key: Option<&str>,
    ca: Option<&str>,
    min_version: Option<&str>,
    is_uds: bool,
) -> ConfigResult<()> {
    match (cert, key) {
        (Some(_), None) => {
            return Err(ConfigError::invalid(format!(
                "{side}.tls_cert_path is set but {side}.tls_key_path is not — TLS requires both"
            )))
        }
        (None, Some(_)) => {
            return Err(ConfigError::invalid(format!(
                "{side}.tls_key_path is set but {side}.tls_cert_path is not — TLS requires both"
            )))
        }
        _ => {}
    }
    let tls_enabled = cert.is_some() && key.is_some();
    if ca.is_some() && !tls_enabled {
        return Err(ConfigError::invalid(format!(
            "{side}.mtls_ca_path requires {side}.tls_cert_path and {side}.tls_key_path (mTLS without a server certificate is meaningless)"
        )));
    }
    if tls_enabled && is_uds {
        return Err(ConfigError::invalid(format!(
            "{side} TLS is mutually exclusive with a UDS bind — a Unix socket is already peer-credentialed; remove the unix: host or the TLS settings"
        )));
    }
    if let Some(v) = min_version {
        if v != "1.2" && v != "1.3" {
            return Err(ConfigError::invalid(format!(
                "{side}.tls_min_version must be \"1.2\" or \"1.3\", got \"{v}\""
            )));
        }
    }
    Ok(())
}
