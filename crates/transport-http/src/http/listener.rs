//! Pre-bound main HTTP listener.
//!
//! The composition root binds the listener before the initial model load so
//! the actual address — including an OS-assigned port from a configured
//! port 0 — is known before any worker spawns (workers receive the resolved
//! loopback URL). The accept loop still starts only when
//! `start_http_server` runs, so binding early never serves early.

use crate::config::{unix_socket_path, ServerConfig};
use crate::error::AppError;
use std::net::SocketAddr;

/// A bound main HTTP listener: TCP, or (unix) a unix socket with its path
/// kept for logging and permission setup.
pub enum HttpListener {
    Tcp(tokio::net::TcpListener),
    #[cfg(unix)]
    Uds {
        listener: tokio::net::UnixListener,
        path: String,
    },
}

impl HttpListener {
    /// Bind the configured `server.host` / `server.http_port` target. The
    /// unix-socket permission setup (`server.socket_mode`) lives here so
    /// every bind — fixed or port 0 — goes through one implementation.
    ///
    /// # Errors
    /// Returns `AppError::Config` for an unparseable address, a unix target
    /// on a platform without unix sockets, or a pre-existing socket path that
    /// cannot be safely cleaned (live listener, foreign owner, symlink or
    /// non-socket file); `AppError::Io` when the bind or the socket permission
    /// setup fails.
    pub async fn bind(server: &ServerConfig) -> Result<Self, AppError> {
        if let Some(path) = unix_socket_path(&server.host) {
            #[cfg(unix)]
            {
                // Only clear our OWN stale socket from an unclean exit; a live
                // endpoint, a foreign owner, a symlink or a non-socket file
                // aborts startup instead of being deleted.
                transport_common::uds::remove_stale_uds(path, "HTTP").await?;
                let listener = tokio::net::UnixListener::bind(path).map_err(AppError::Io)?;
                {
                    use std::os::unix::fs::PermissionsExt;
                    let metadata = std::fs::metadata(path).map_err(AppError::Io)?;
                    let mut permissions = metadata.permissions();
                    // Configurable via `server.socket_mode` (default 0o666). The
                    // HTTP UDS serves admin too — tighten to 0o600 on
                    // multi-tenant hosts.
                    permissions.set_mode(server.socket_mode);
                    std::fs::set_permissions(path, permissions).map_err(AppError::Io)?;
                }
                Ok(Self::Uds {
                    listener,
                    path: path.to_string(),
                })
            }
            #[cfg(not(unix))]
            {
                let _ = server;
                Err(AppError::Config(
                    "Unix domain sockets are not supported on this platform".to_string(),
                ))
            }
        } else {
            let addr: SocketAddr = format!("{}:{}", server.host, server.http_port)
                .parse()
                .map_err(|e| AppError::Config(format!("invalid address: {}", e)))?;
            let listener = tokio::net::TcpListener::bind(addr)
                .await
                .map_err(AppError::Io)?;
            Ok(Self::Tcp(listener))
        }
    }

    /// The actual bound TCP address (including an OS-assigned port); None
    /// on the unix-socket path.
    pub fn local_addr(&self) -> Option<SocketAddr> {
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

    /// Loopback HTTP base URL handed to workers as --server-http so @route
    /// handlers can reach this server via ctx.server. Wildcard binds
    /// collapse to 127.0.0.1; unix-socket HTTP has no TCP loopback and
    /// yields None (ctx.server stays None in that deployment). SocketAddr's
    /// Display brackets IPv6 literals, so a v6 bind stays a valid URL.
    pub fn loopback_base(&self) -> Option<String> {
        let addr = self.local_addr()?;
        let ip = if addr.ip().is_unspecified() {
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        } else {
            addr.ip()
        };
        Some(format!("http://{}", SocketAddr::new(ip, addr.port())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tcp_config(host: &str, port: u16) -> ServerConfig {
        ServerConfig {
            host: host.to_string(),
            http_port: port,
            ..ServerConfig::default()
        }
    }

    /// A configured port 0 must resolve to a real, nonzero OS-assigned port
    /// at bind time — that value feeds the worker loopback URL and the
    /// server-start callbacks.
    #[tokio::test]
    async fn port_zero_bind_reports_the_actual_nonzero_port() {
        let listener = HttpListener::bind(&tcp_config("127.0.0.1", 0))
            .await
            .expect("port 0 bind must succeed");
        let addr = listener.local_addr().expect("TCP bind has an address");
        assert_ne!(addr.port(), 0, "the OS assigns a nonzero port");
        assert_eq!(
            listener.loopback_base().as_deref(),
            Some(format!("http://127.0.0.1:{}", addr.port()).as_str())
        );
    }

    /// A wildcard bind is reachable on loopback, so the worker-facing URL
    /// collapses to 127.0.0.1 (a worker cannot dial 0.0.0.0).
    #[tokio::test]
    async fn wildcard_bind_collapses_loopback_to_127_0_0_1() {
        let listener = HttpListener::bind(&tcp_config("0.0.0.0", 0))
            .await
            .expect("wildcard bind must succeed");
        let port = listener
            .local_addr()
            .expect("TCP bind has an address")
            .port();
        assert_eq!(
            listener.loopback_base().as_deref(),
            Some(format!("http://127.0.0.1:{}", port).as_str())
        );
    }

    /// A fixed-port conflict must fail at bind time, before any worker
    /// loads — the pre-bind exists precisely to surface this early.
    #[tokio::test]
    async fn fixed_port_conflict_fails_the_bind() {
        let held = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("hold a port");
        let port = held.local_addr().expect("local_addr").port();
        let result = HttpListener::bind(&tcp_config("127.0.0.1", port)).await;
        assert!(result.is_err(), "binding a held port must fail");
    }

    /// A short socket path under the temp dir: `sun_path` is limited to
    /// ~104 bytes, so nested UUID directories can exceed it on macOS.
    #[cfg(unix)]
    fn unix_temp_sock(tag: &str) -> (std::path::PathBuf, String) {
        let short = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let sock =
            std::env::temp_dir().join(format!("lh-{}-{}-{}.sock", tag, std::process::id(), short));
        let host = format!("unix:{}", sock.display());
        (sock, host)
    }

    /// A live listener at the configured path must never be removed: a second
    /// instance would otherwise silently steal the active endpoint. Startup
    /// must fail and leave the socket in place.
    #[cfg(unix)]
    #[tokio::test]
    async fn unix_bind_refuses_a_live_socket() {
        let (sock_path, host) = unix_temp_sock("live");
        let held = std::os::unix::net::UnixListener::bind(&sock_path).expect("hold live socket");

        let config = tcp_config(&host, 0);
        let result = HttpListener::bind(&config).await;
        let err = match result {
            Ok(_) => panic!("binding over a live socket must fail"),
            Err(e) => e,
        };
        assert!(
            matches!(err, AppError::Config(_)),
            "a live socket must be a Config error, got {err:?}"
        );
        assert!(sock_path.exists(), "the live socket must not be removed");

        drop(held);
        let _ = std::fs::remove_file(&sock_path);
    }

    /// Cleanup must not follow a symbolic link and delete its target: a
    /// symlink at the socket path aborts startup instead.
    #[cfg(unix)]
    #[tokio::test]
    async fn unix_bind_refuses_a_symlink() {
        let (sock_path, host) = unix_temp_sock("symlink");
        let target = sock_path.with_extension("target");
        std::fs::write(&target, b"do not delete").expect("write target");
        std::os::unix::fs::symlink(&target, &sock_path).expect("create symlink");

        let config = tcp_config(&host, 0);
        let result = HttpListener::bind(&config).await;
        assert!(result.is_err(), "a symlink at the socket path must fail");
        assert!(target.exists(), "the symlink target must never be deleted");
        assert!(
            std::fs::symlink_metadata(&sock_path).is_ok(),
            "the symlink itself must be left in place"
        );

        let _ = std::fs::remove_file(&sock_path);
        let _ = std::fs::remove_file(&target);
    }

    /// A non-socket file at the path belongs to someone else; refuse to delete
    /// it rather than clobbering unrelated data.
    #[cfg(unix)]
    #[tokio::test]
    async fn unix_bind_refuses_a_regular_file() {
        let (sock_path, host) = unix_temp_sock("regular");
        std::fs::write(&sock_path, b"unrelated").expect("write file");

        let config = tcp_config(&host, 0);
        let result = HttpListener::bind(&config).await;
        assert!(
            result.is_err(),
            "a regular file at the socket path must fail"
        );
        assert_eq!(
            std::fs::read(&sock_path).expect("file must remain"),
            b"unrelated",
            "a non-socket file must not be deleted"
        );

        let _ = std::fs::remove_file(&sock_path);
    }

    /// A stale socket left by an unclean exit of this user is still cleaned up.
    #[cfg(unix)]
    #[tokio::test]
    async fn unix_bind_cleans_own_stale_socket() {
        let (sock_path, host) = unix_temp_sock("stale");
        {
            let _stale =
                std::os::unix::net::UnixListener::bind(&sock_path).expect("create stale socket");
        }
        assert!(
            sock_path.exists(),
            "dropping the listener leaves the socket"
        );

        let config = tcp_config(&host, 0);
        let listener = HttpListener::bind(&config)
            .await
            .expect("a stale self-owned socket must be replaceable");
        assert!(listener.local_addr().is_none());

        drop(listener);
        let _ = std::fs::remove_file(&sock_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_bind_applies_socket_mode_and_has_no_loopback() {
        let dir = std::env::temp_dir().join(format!("lite-http-listener-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let sock = dir.join("http.sock");
        let mut config = tcp_config(&format!("unix:{}", sock.display()), 0);
        config.socket_mode = 0o600;
        let listener = HttpListener::bind(&config).await.expect("UDS bind");
        assert!(listener.local_addr().is_none());
        assert_eq!(listener.loopback_base(), None);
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
