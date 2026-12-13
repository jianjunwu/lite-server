//! HTTP/2 keepalive tuning derived from the gRPC configuration.

use std::time::Duration;
use tracing::warn;

/// Effective HTTP/2 keepalive parameters: `(interval, timeout)`.
/// `None` when keepalive is disabled (interval unset OR 0 — the project's
/// 0=off convention; a zero interval would reach hyper as
/// `Duration::ZERO` and ping on every poll of an active connection).
/// The timeout defaults to 20s when only the interval is configured; a
/// configured 0 falls back to that default (a zero timeout would drop the
/// connection right after the first ping). A timeout configured without an
/// interval can never fire, so warn at startup.
pub(crate) fn http2_keepalive_params(
    cfg: &crate::config::GrpcConfig,
) -> Option<(Duration, Duration)> {
    match cfg.http2_keepalive_interval_secs {
        Some(interval) if interval > 0 => {
            let timeout = match cfg.http2_keepalive_timeout_secs {
                Some(t) if t > 0 => t,
                _ => 20,
            };
            Some((Duration::from_secs(interval), Duration::from_secs(timeout)))
        }
        _ => {
            if cfg.http2_keepalive_timeout_secs.is_some() {
                warn!(
                    "grpc.http2_keepalive_timeout_secs is set but \
                     http2_keepalive_interval_secs is not — the timeout never \
                     takes effect without a ping interval"
                );
            }
            None
        }
    }
}
