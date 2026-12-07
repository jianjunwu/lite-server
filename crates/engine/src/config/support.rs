//! Small config-derived helpers shared by the engine and the transport
//! adapters. Kept out of `config.rs` so the config module does not grow past
//! the file-size ratchet.

/// Default Rust worker executable relative to the version directory. The
/// suffix follows the host that launches the binary.
pub fn default_backend_executable(model_name: &str) -> String {
    format!("bin/{model_name}{}", std::env::consts::EXE_SUFFIX)
}

impl super::ModelConfig {
    /// Resolve the configured Rust executable or the conventional model binary.
    pub fn rust_backend_executable(&self, model_name: &str) -> String {
        self.backend_executable
            .clone()
            .unwrap_or_else(|| default_backend_executable(model_name))
    }
}

/// Returns the Unix socket path if `host` starts with `unix:`, otherwise `None`.
pub fn unix_socket_path(host: &str) -> Option<&str> {
    host.strip_prefix("unix:")
}

/// Resolve the gRPC bind target: `grpc.host` when set, otherwise follow
/// `server.host` unless that is a Unix socket — gRPC cannot share the HTTP UDS,
/// so it falls back to loopback TCP.
pub fn resolve_grpc_host(grpc_host: Option<&str>, server_host: &str) -> String {
    match grpc_host {
        Some(h) => h.to_string(),
        None => match unix_socket_path(server_host) {
            Some(_) => "127.0.0.1".to_string(),
            None => server_host.to_string(),
        },
    }
}

/// First 16 hex chars of the file content SHA-256 — changes iff the file
/// content changes (mtime-only etags would miss same-size rewrites within the
/// same second).
pub fn content_etag(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- gRPC host resolution (TCP follow / UDS fallback / explicit unix:) ---

    #[test]
    fn resolve_grpc_host_follows_server_host_when_unset() {
        // grpc.host None + server.host TCP → follow server.host.
        assert_eq!(resolve_grpc_host(None, "0.0.0.0"), "0.0.0.0".to_string());
    }

    #[test]
    fn resolve_grpc_host_falls_back_to_loopback_when_server_is_uds() {
        // grpc.host None + server.host is a UDS → gRPC cannot share the socket,
        // fall back to loopback TCP.
        assert_eq!(
            resolve_grpc_host(None, "unix:/tmp/x.sock"),
            "127.0.0.1".to_string()
        );
    }

    #[test]
    fn resolve_grpc_host_explicit_unix_takes_uds() {
        // Explicit grpc.host = unix:/path → gRPC listens on that UDS.
        assert_eq!(
            resolve_grpc_host(Some("unix:/run/lite.sock"), "0.0.0.0"),
            "unix:/run/lite.sock".to_string()
        );
    }

    #[test]
    fn resolve_grpc_host_explicit_tcp_takes_that_host() {
        // Explicit grpc.host = a plain host overrides server.host.
        assert_eq!(
            resolve_grpc_host(Some("10.0.0.5"), "0.0.0.0"),
            "10.0.0.5".to_string()
        );
    }
}
