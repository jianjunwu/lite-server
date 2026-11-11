//! Small config-derived helpers shared by the engine and the transport
//! adapters. Kept out of `config.rs` so the config module does not grow past
//! the file-size ratchet.

/// Returns the Unix socket path if `host` starts with `unix:`, otherwise `None`.
pub fn unix_socket_path(host: &str) -> Option<&str> {
    host.strip_prefix("unix:")
}

/// Resolve the gRPC bind target (P4-1): `grpc.host` when set, otherwise follow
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
