//! Pre-bound listeners for the main HTTP, gRPC, and metrics servers.
//!
//! All enabled listeners bind before the initial model load so the actual
//! addresses — including OS-assigned ports from a configured port 0 — are
//! known before any worker spawns (workers receive the resolved loopback
//! HTTP URL, and server-start callbacks report real ports). Accept loops
//! still start only after the load, in the same relative order as before,
//! so binding early never serves early. A bind failure drops every
//! already-bound listener (they are owned locals of the failed `bind` call)
//! and surfaces before any worker has loaded.

use crate::config::Config;
use crate::error::AppError;
use crate::grpc::{bind_grpc_listener, GrpcListener};
use crate::http::HttpListener;
use tracing::info;

/// The enabled listeners, bound ahead of the initial model load.
pub struct PreboundListeners {
    pub http: HttpListener,
    pub grpc: Option<GrpcListener>,
    pub metrics: Option<tokio::net::TcpListener>,
}

/// Ports reported to server-start/end callbacks: the actual bound port for
/// every enabled TCP listener, the configured value for disabled listeners
/// and unix-socket binds (which have no port). `/v2/server/config`
/// intentionally keeps exposing the configured values.
#[derive(Clone, Copy)]
pub struct ResolvedPorts {
    pub http: u16,
    pub grpc: u16,
    pub metrics: u16,
}

impl PreboundListeners {
    /// Bind the main HTTP listener plus the enabled gRPC and metrics
    /// listeners. `grpc_host` / `metrics_host` are the caller-resolved bind
    /// hosts (grpc.host/server.host fallback, metrics.host fallback).
    ///
    /// # Errors
    /// Returns the first bind failure; every listener bound before the
    /// failure is dropped with it, so no port stays reserved.
    pub async fn bind(
        config: &Config,
        grpc_host: &str,
        metrics_host: &str,
    ) -> Result<Self, AppError> {
        let http = HttpListener::bind(&config.server).await?;
        let grpc = if config.grpc.enabled {
            Some(
                bind_grpc_listener(
                    grpc_host,
                    config.server.grpc_port,
                    config.grpc.socket_mode,
                    false,
                    "gRPC",
                )
                .await?,
            )
        } else {
            None
        };
        let metrics = if config.metrics.enabled {
            let addr: std::net::SocketAddr =
                format!("{}:{}", metrics_host, config.server.metrics_port)
                    .parse()
                    .map_err(|e| AppError::Config(format!("invalid metrics address: {}", e)))?;
            Some(
                tokio::net::TcpListener::bind(addr)
                    .await
                    .map_err(AppError::Io)?,
            )
        } else {
            None
        };
        Ok(Self {
            http,
            grpc,
            metrics,
        })
    }

    /// The actual bound ports, falling back to the configured value for
    /// disabled listeners and unix-socket binds.
    pub fn resolved_ports(&self, config: &Config) -> ResolvedPorts {
        ResolvedPorts {
            http: self
                .http
                .local_addr()
                .map(|a| a.port())
                .unwrap_or(config.server.http_port),
            grpc: self
                .grpc
                .as_ref()
                .and_then(GrpcListener::local_addr)
                .map(|a| a.port())
                .unwrap_or(config.server.grpc_port),
            metrics: self
                .metrics
                .as_ref()
                .and_then(|l| l.local_addr().ok())
                .map(|a| a.port())
                .unwrap_or(config.server.metrics_port),
        }
    }

    /// Loopback HTTP base URL for workers (ctx.server), resolved from the
    /// actual bound address; None on the unix-socket deployment.
    pub fn worker_loopback_base(&self) -> Option<String> {
        self.http.loopback_base()
    }
}

// The response uses a static header and an infallible body; the builder error
// arm exists only in the type signature.
#[allow(clippy::expect_used)]
/// Serve `/metrics` on a pre-bound listener until the task is aborted (the
/// listener has no graceful protocol; shutdown force-aborts it).
///
/// # Errors
/// Returns `AppError::Io` when the bound address cannot be read and
/// `AppError::Internal` when the serve loop fails.
pub async fn serve_metrics(listener: tokio::net::TcpListener) -> Result<(), AppError> {
    let addr = listener.local_addr().map_err(AppError::Io)?;

    let app = axum::Router::new().route(
        "/metrics",
        axum::routing::get(|headers: axum::http::HeaderMap| async move {
            // Same negotiation as the main-port handler: OpenMetrics text when
            // requested, gzip when the client accepts it.
            let accept = headers.get("accept").and_then(|v| v.to_str().ok());
            let accept_encoding = headers.get("accept-encoding").and_then(|v| v.to_str().ok());
            match crate::http::handlers::encode_metrics(accept, accept_encoding) {
                Ok(encoded) => {
                    let mut builder = axum::response::Response::builder()
                        .header("content-type", encoded.content_type);
                    if let Some(encoding) = encoded.content_encoding {
                        builder = builder
                            .header("content-encoding", encoding)
                            .header("vary", "accept-encoding");
                    }
                    builder
                        .body(axum::body::Body::from(encoded.body))
                        .expect("metrics response: static headers and a body cannot fail")
                }
                Err(_) => {
                    let mut response = axum::response::Response::new(axum::body::Body::empty());
                    *response.status_mut() = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
                    response
                }
            }
        }),
    );

    info!("Starting metrics server on {}", addr);

    axum::serve(listener, app)
        .await
        .map_err(|e| AppError::Internal(format!("metrics server error: {}", e)))?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn port_zero_config() -> Config {
        let mut config = Config::default();
        config.server.host = "127.0.0.1".to_string();
        config.server.http_port = 0;
        config.server.grpc_port = 0;
        config.server.metrics_port = 0;
        config.grpc.enabled = true;
        config.metrics.enabled = true;
        config
    }

    /// Port 0 on every listener must resolve to three distinct nonzero
    /// ports, and the worker loopback URL must carry the actual HTTP port.
    #[tokio::test]
    async fn port_zero_prebind_resolves_distinct_nonzero_ports() {
        let config = port_zero_config();
        let listeners = PreboundListeners::bind(&config, "127.0.0.1", "127.0.0.1")
            .await
            .expect("port 0 prebind must succeed");
        let ports = listeners.resolved_ports(&config);
        for port in [ports.http, ports.grpc, ports.metrics] {
            assert_ne!(port, 0, "every enabled listener gets a real port");
        }
        assert!(
            ports.http != ports.grpc && ports.http != ports.metrics && ports.grpc != ports.metrics,
            "the OS assigns distinct ports: {ports:?}",
            ports = (ports.http, ports.grpc, ports.metrics)
        );
        assert_eq!(
            listeners.worker_loopback_base().as_deref(),
            Some(format!("http://127.0.0.1:{}", ports.http).as_str())
        );
    }

    /// Disabled listeners keep reporting their configured ports so the
    /// server-start callbacks stay meaningful without a bind.
    #[tokio::test]
    async fn disabled_listeners_keep_configured_ports() {
        let mut config = port_zero_config();
        config.grpc.enabled = false;
        config.metrics.enabled = false;
        config.server.grpc_port = 19001;
        config.server.metrics_port = 19002;
        let listeners = PreboundListeners::bind(&config, "127.0.0.1", "127.0.0.1")
            .await
            .expect("prebind must succeed");
        assert!(listeners.grpc.is_none());
        assert!(listeners.metrics.is_none());
        let ports = listeners.resolved_ports(&config);
        assert_eq!(ports.grpc, 19001);
        assert_eq!(ports.metrics, 19002);
        assert_ne!(ports.http, 0);
    }

    /// A fixed-port conflict must fail the whole prebind before any worker
    /// loads; earlier-bound listeners are dropped with the error.
    #[tokio::test]
    async fn fixed_port_conflict_fails_before_model_load() {
        let held = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("hold a port");
        let port = held.local_addr().expect("local_addr").port();
        let mut config = port_zero_config();
        config.server.grpc_port = port;
        let result = PreboundListeners::bind(&config, "127.0.0.1", "127.0.0.1").await;
        assert!(result.is_err(), "a held gRPC port must fail the prebind");
    }
}
