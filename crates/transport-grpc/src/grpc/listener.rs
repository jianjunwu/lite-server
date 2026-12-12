//! Pre-bound gRPC listeners.
//!
//! The composition root binds the main listener before the initial model
//! load so the actual address — including an OS-assigned port from a
//! configured port 0 — is known before any worker spawns. The accept loop
//! still starts only when `start_grpc_server` runs, so binding early never
//! serves early. The separate `grpc.admin_bind` listener binds through the
//! same helper but only at serve time (dynamic admin binding is out of
//! scope).

use crate::error::AppError;

/// A bound gRPC listener: TCP, or (unix) a unix socket with its path kept
/// for logging.
pub enum GrpcListener {
    Tcp(tokio::net::TcpListener),
    #[cfg(unix)]
    Uds {
        listener: tokio::net::UnixListener,
        path: String,
    },
}

impl GrpcListener {
    /// The actual bound TCP address (including an OS-assigned port); None
    /// on the unix-socket path.
    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        match self {
            Self::Tcp(listener) => listener.local_addr().ok(),
            #[cfg(unix)]
            Self::Uds { .. } => None,
        }
    }

    /// The address string for the opt-in bound-address announcement
    /// (`LITESERVER_BOUND_FILE`): the actual bound TCP address (port 0
    /// already resolved), or `unix:<path>` on the unix-socket path. Unlike
    /// `local_addr`, a failed address lookup is an error — the announcement
    /// must never silently fall back to configured values.
    ///
    /// # Errors
    /// Returns `AppError::Io` when the bound TCP address cannot be read.
    pub fn announce_addr(&self) -> Result<String, AppError> {
        match self {
            Self::Tcp(listener) => listener
                .local_addr()
                .map(|addr| addr.to_string())
                .map_err(AppError::Io),
            #[cfg(unix)]
            Self::Uds { path, .. } => Ok(format!("unix:{path}")),
        }
    }
}

/// Bind a gRPC target (`unix:/path`, or TCP `host`:`port`). All UDS
/// handling — stale-socket cleanup guarded by the shared ownership/liveness
/// check, exact-mode chmod, and the optional owner-only enforcement for the
/// fail-closed admin surface — lives here so every bind goes through one
/// implementation.
///
/// # Errors
/// Returns `AppError::Config` for an unparseable address, a unix target on
/// a platform without unix sockets, an existing socket path that cannot be
/// safely cleaned (live listener, foreign owner, symlink or non-socket file),
/// or a failed chmod/owner-only check; `AppError::Io` when the TCP bind
/// fails.
pub async fn bind_grpc_listener(
    host: &str,
    port: u16,
    socket_mode: u32,
    owner_only: bool,
    label: &str,
) -> Result<GrpcListener, AppError> {
    if let Some(path) = crate::config::unix_socket_path(host) {
        #[cfg(unix)]
        {
            // Only clear our OWN stale socket from an unclean exit; a live
            // endpoint, a foreign owner, a symlink or a non-socket file aborts
            // startup instead of being deleted.
            transport_common::uds::remove_stale_uds(path, label).await?;
            let listener = tokio::net::UnixListener::bind(path).map_err(|e| {
                AppError::Config(format!("failed to bind {} UDS {}: {}", label, path, e))
            })?;
            super::chmod_uds(path, socket_mode, label)?;
            if owner_only {
                super::enforce_owner_only_uds(path, label)?;
            }
            Ok(GrpcListener::Uds {
                listener,
                path: path.to_string(),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (socket_mode, owner_only);
            Err(AppError::Config(format!(
                "{} host '{}' requires Unix domain sockets, which are not supported on this \
                 platform; set it to a TCP host:port instead",
                label, host
            )))
        }
    } else {
        let addr: std::net::SocketAddr = format!("{}:{}", host, port)
            .parse()
            .map_err(|e| AppError::Config(format!("invalid {} address: {}", label, e)))?;
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(AppError::Io)?;
        Ok(GrpcListener::Tcp(listener))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A configured port 0 must resolve to a real, nonzero OS-assigned port
    /// at bind time — the composition root reports it to server-start
    /// callbacks and (later) the test bound-address file.
    #[tokio::test]
    async fn port_zero_bind_reports_the_actual_nonzero_port() {
        let listener = bind_grpc_listener("127.0.0.1", 0, 0o600, false, "gRPC")
            .await
            .expect("port 0 bind must succeed");
        let addr = listener.local_addr().expect("TCP bind has an address");
        assert_ne!(addr.port(), 0, "the OS assigns a nonzero port");
    }

    /// A fixed-port conflict must fail at bind time, before any worker
    /// loads — the pre-bind exists precisely to surface this early.
    #[tokio::test]
    async fn fixed_port_conflict_fails_the_bind() {
        let held = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("hold a port");
        let port = held.local_addr().expect("local_addr").port();
        let result = bind_grpc_listener("127.0.0.1", port, 0o600, false, "gRPC").await;
        assert!(result.is_err(), "binding a held port must fail");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_bind_applies_socket_mode() {
        let dir = std::env::temp_dir().join(format!("lite-grpc-listener-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let sock = dir.join("grpc.sock");
        let host = format!("unix:{}", sock.display());
        let listener = bind_grpc_listener(&host, 0, 0o600, false, "gRPC")
            .await
            .expect("UDS bind");
        assert!(listener.local_addr().is_none());
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&sock)
            .expect("socket file exists")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "socket_mode must be applied exactly");
        drop(listener);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
