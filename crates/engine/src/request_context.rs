//! Unified request context `RequestContext` (the T1 layer).
//!
//! Populated ONCE into request extensions by the outermost middleware (HTTP
//! `context_middleware`) / interceptor (gRPC, see `grpc/interceptor.rs`);
//! consumers (observability echo, rate-limit, access_log, worker
//! `RequestMeta`, callback) read from the context, eliminating duplicate
//! request_id/client_ip extraction.
//!
//! **T1 is immutable**: `RequestContext` is read-only once populated; the
//! model/version added after decode belong to T2, a separate extensions type,
//! and never write back into T1.
//!
//! The semantic protocol is not part of T1: the header/path prefilter value is
//! [`ProtocolHint`], a sibling extensions type. T1 carries transport identity,
//! authentication, and tracing only; the semantic protocol belongs to the codec
//! layer.
//!
//! **Single OTel extraction**: the observability layer extracts the OTel
//! parent context once and stashes it in extensions (`OtelParentContext`);
//! `context_middleware` reads that stash to fill `trace_cx`; no layer may
//! extract the propagator a second time. Before tracing is enabled there is no
//! writer, and `trace_cx` is an empty `Context`.

use crate::callback::Protocol;
use crate::client_ip::{extract_client_ip, merge_xff};
use http::request::Parts;
use http::HeaderMap;
use opentelemetry::Context;
use std::net::SocketAddr;
use uuid::Uuid;

/// mTLS client principal as an HTTP request extension: inserted by the
/// TLS acceptor's service wrapper, consumed by
/// [`RequestContext::from_http_parts`]. `None` on one-way TLS.
#[derive(Clone, Debug)]
pub struct TlsClientPrincipal(pub Option<String>);

/// Newtype for the request ID stash in request extensions, written once by
/// `observability_middleware` (outermost) and read by `context_middleware`
/// when it builds the `RequestContext` (single-source). Defined in the shared
/// `ids` leaf so engine consumers do not import the HTTP adapter; the HTTP
/// module re-exports it for existing paths.
pub use ids::RequestId;

/// Generate a fresh UUID v4 request ID.
///
/// Transport adapters use this as the fallback when no valid client-supplied
/// request ID is present, so the generated value goes through the same
/// validation as inbound ones.
///
/// # Panics
///
/// Panics if a UUID v4 string fails `RequestId` validation — unreachable:
/// it is non-empty ASCII and far shorter than the 512-byte limit.
#[must_use]
pub fn fresh_request_id() -> RequestId {
    #[allow(clippy::expect_used)]
    RequestId::try_new(Uuid::new_v4().to_string())
        .expect("invariant: a UUID v4 string is non-empty ASCII and shorter than 512 bytes")
}

/// T1 request-level context: populated once, consumed everywhere.
///
/// Note: `client_ip` is a raw string for now (byte-for-byte identical to the
/// existing extraction: the whole XFF string passes through, empty when there
/// is no source). The target type is `IpAddr`, but that depends on
/// trusted-proxy cleansing (taking the first untrusted hop) — tighten the field
/// to `IpAddr` when that lands; this change must be behavior-preserving.
#[derive(Clone, Debug)]
pub struct RequestContext {
    /// Request ID (extracted once from an HTTP header / gRPC metadata, or a
    /// UUID v4 fallback). On gRPC, post-decode finalize may substitute a valid
    /// proto `headers` value when the metadata supplied none.
    pub request_id: RequestId,
    /// Client IP (should be `IpAddr` after trusted-proxy cleansing; see the
    /// note above).
    pub client_ip: String,
    /// OTel parent context (read from the observability stash; empty `Context`
    /// when OTel is disabled).
    pub trace_cx: Context,
    /// Inbound protocol (reuses `Protocol` from callback.rs).
    pub protocol: Protocol,
    /// mTLS client identity (injected by the TLS acceptor through an extension;
    /// None when TLS is disabled or unidirectional). Access logs/audit only;
    /// access_control does not consume it.
    pub principal: Option<String>,
}

/// Semantic-protocol prefilter adjacent to T1: a strong header/path signal
/// decides the extractor-stage error envelope before the body is decoded. The
/// transport middleware fills it and the handler refines it after envelope
/// detection, so it does not belong in the immutable T1 `RequestContext`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProtocolHint(pub Option<client_protocol::ApiProtocol>);

impl ProtocolHint {
    pub const fn none() -> Self {
        Self(None)
    }

    pub const fn new(protocol: client_protocol::ApiProtocol) -> Self {
        Self(Some(protocol))
    }

    /// Historical default: Legacy (OpenAI-shaped) error envelope.
    pub fn unwrap_or_legacy(self) -> client_protocol::ApiProtocol {
        self.0.unwrap_or(client_protocol::ApiProtocol::Legacy)
    }
}

/// Stash slot for the OTel parent context extracted by observability (single-
/// extraction invariant: observability writes, context_middleware reads; no
/// second extraction). Before tracing is enabled there is no writer, so
/// `context_middleware` sees the default empty `Context`.
#[derive(Clone, Debug)]
pub struct OtelParentContext(pub Context);

/// HTTP client_ip cleansing: run headers + the TCP peer through
/// [`crate::client_ip::extract_client_ip`]'s fail-safe trusted-proxy algorithm
/// into a single IP string. `trusted` is injected by `context_middleware`'s
/// state (production stack); without an anchor (UDS has no `ConnectInfo`) the
/// existing header-first semantics are kept. No source at all → empty string.
///
/// Repeated `X-Forwarded-For` headers are merged in RFC order (`merge_xff`),
/// then cleansed.
pub(crate) fn http_client_ip(
    headers: &HeaderMap,
    peer: Option<SocketAddr>,
    trusted: &[ipnet::IpNet],
) -> String {
    let xff = header_all(headers, "x-forwarded-for");
    let x_real_ip = header_first(headers, "x-real-ip");
    extract_client_ip(
        xff.as_deref(),
        x_real_ip.as_deref(),
        peer.map(|p| p.ip()),
        trusted,
    )
    .map(|ip| ip.to_string())
    .unwrap_or_default()
}

/// Collect every value of a header (RFC appearance order), comma-joined. Used
/// for `X-Forwarded-For` where multiple hops/proxies each append a header.
fn header_all(headers: &HeaderMap, name: &str) -> Option<String> {
    merge_xff(headers.get_all(name).iter().filter_map(|v| v.to_str().ok()))
}

fn header_first(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

impl RequestContext {
    /// HTTP population rules (shared by the middleware main path and the
    /// extractor fallback, so handlers in middleware-less unit tests see the
    /// same context):
    /// - request_id: the observability stash's `RequestId` extension first,
    ///   otherwise UUID v4 (in production observability is always outermost, so
    ///   the stash is always present);
    /// - client_ip: `http_client_ip` (cleansing: header + peer > empty string);
    /// - trace_cx: the observability stash's `OtelParentContext`, defaulting to
    ///   an empty `Context`.
    ///
    /// `trusted` is injected by middleware state (production); the
    /// extractor/fallback path passes `&[]` (fail-safe: the direct peer wins,
    /// client headers are ignored). `peer` comes from the transport adapter's
    /// own connection info (`ConnectInfo`); the engine does not depend on axum.
    pub fn from_http_parts(
        parts: &Parts,
        peer: Option<SocketAddr>,
        trusted: &[ipnet::IpNet],
    ) -> Self {
        let request_id = parts
            .extensions
            .get::<RequestId>()
            .cloned()
            .unwrap_or_else(fresh_request_id);
        let client_ip = http_client_ip(&parts.headers, peer, trusted);
        let trace_cx = parts
            .extensions
            .get::<OtelParentContext>()
            .map(|c| c.0.clone())
            .unwrap_or_default();
        // The TLS acceptor stamps the verified mTLS client principal
        // (absent on plaintext and one-way TLS).
        let principal = parts
            .extensions
            .get::<TlsClientPrincipal>()
            .and_then(|p| p.0.clone());
        Self {
            request_id,
            client_ip,
            trace_cx,
            protocol: Protocol::Http,
            principal,
        }
    }
}

/// Case-insensitive lookup of a value in a gRPC proto `headers` map.
///
/// The map is client-supplied and keys are NOT normalized by the transport, so
/// a literal `get("x-lite-version")` misses `X-Lite-Version`. Every consumer of
/// the proto map must look up through here. An exact lowercase key wins when
/// both spellings are present, keeping precedence deterministic.
pub fn header_value_ci<'a>(
    headers: &'a std::collections::HashMap<String, String>,
    key: &str,
) -> Option<&'a str> {
    if let Some(value) = headers.get(key) {
        return Some(value.as_str());
    }
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.as_str())
}

pub use crate::domain::RequestHints;

impl RequestHints {
    /// Parse envelope hints off inbound HTTP headers. Unknown / malformed
    /// values are silently dropped (a hint is best-effort).
    pub fn from_http(headers: &HeaderMap) -> Self {
        Self {
            priority: header_str(headers, "x-lite-priority").and_then(|s| s.parse().ok()),
            affinity_key: header_str(headers, "x-lite-affinity-key").map(|s| s.to_string()),
            direct_worker_id: header_str(headers, "x-lite-worker-id")
                .and_then(|s| s.parse().ok())
                .map(ids::WorkerId::new),
        }
    }

    /// Parse envelope hints off a gRPC `headers` map. Keys are matched
    /// case-insensitively because the map is client-supplied and unnormalized.
    pub fn from_grpc(headers: &std::collections::HashMap<String, String>) -> Self {
        let get = |k: &str| header_value_ci(headers, k);
        Self {
            priority: get("x-lite-priority").and_then(|s| s.parse().ok()),
            affinity_key: get("x-lite-affinity-key")
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string()),
            direct_worker_id: get("x-lite-worker-id")
                .and_then(|s| s.parse().ok())
                .map(ids::WorkerId::new),
        }
    }
}

fn header_str<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    headers
        .get(key)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    // ===== RequestHints parsing =====

    #[test]
    fn request_hints_parse_from_http_headers() {
        let h = headers_with(&[
            ("x-lite-priority", "5"),
            ("x-lite-affinity-key", "sess-42"),
            ("x-lite-worker-id", "3"),
        ]);
        let hints = RequestHints::from_http(&h);
        assert_eq!(hints.priority, Some(5));
        assert_eq!(hints.affinity_key.as_deref(), Some("sess-42"));
        assert_eq!(hints.direct_worker_id, Some(ids::WorkerId::new(3)));
        assert!(!hints.is_empty());
    }

    #[test]
    fn request_hints_expected_cost_removed() {
        // expected_cost has been removed (defining it was the debt) — the old
        // header is silently ignored and not added to hints.
        let h = headers_with(&[("x-lite-expected-cost", "1.25")]);
        assert!(RequestHints::from_http(&h).is_empty());
    }

    #[test]
    fn request_hints_empty_when_absent_or_malformed() {
        let h = headers_with(&[
            ("x-lite-priority", "not-a-number"),
            ("x-lite-affinity-key", ""),
        ]);
        let hints = RequestHints::from_http(&h);
        assert!(hints.is_empty(), "malformed/empty values drop to None");
    }

    #[test]
    fn request_hints_worker_pin_accepts_u32_and_drops_garbage() {
        let valid = RequestHints::from_http(&headers_with(&[("x-lite-worker-id", "0")]));
        assert_eq!(valid.direct_worker_id, Some(ids::WorkerId::new(0)));
        let max = RequestHints::from_http(&headers_with(&[("x-lite-worker-id", "4294967295")]));
        assert_eq!(max.direct_worker_id, Some(ids::WorkerId::new(u32::MAX)));
        for raw in ["-1", "abc", "4294967296", ""] {
            let hints = RequestHints::from_http(&headers_with(&[("x-lite-worker-id", raw)]));
            assert_eq!(
                hints.direct_worker_id, None,
                "malformed/out-of-range pin {raw:?} must stay absent"
            );
        }
    }

    #[test]
    fn request_hints_parse_from_grpc_map() {
        let mut m = std::collections::HashMap::new();
        m.insert("x-lite-priority".to_string(), "2".to_string());
        m.insert("x-lite-worker-id".to_string(), "1".to_string());
        let hints = RequestHints::from_grpc(&m);
        assert_eq!(hints.priority, Some(2));
        assert_eq!(hints.direct_worker_id, Some(ids::WorkerId::new(1)));
    }

    #[test]
    fn request_hints_parse_from_grpc_map_case_insensitively() {
        // The proto `headers` map is client-supplied and not normalized, so a
        // client spelling the keys with canonical HTTP casing must still be
        // honored.
        let mut m = std::collections::HashMap::new();
        m.insert("X-Lite-Priority".to_string(), "3".to_string());
        m.insert("X-Lite-Affinity-Key".to_string(), "sess-7".to_string());
        m.insert("X-Lite-Worker-Id".to_string(), "4".to_string());
        let hints = RequestHints::from_grpc(&m);
        assert_eq!(hints.priority, Some(3));
        assert_eq!(hints.affinity_key.as_deref(), Some("sess-7"));
        assert_eq!(hints.direct_worker_id, Some(ids::WorkerId::new(4)));
    }

    fn headers_with(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                http::HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    // ===== http_client_ip precedence (converged from the old
    //       handlers::extract_client_ip + peer_ip_fallback combined semantics) =====

    #[test]
    fn http_client_ip_prefers_x_forwarded_for() {
        // No peer (UDS) + empty trusted: the existing header-first semantics
        // are kept.
        let h = headers_with(&[("x-forwarded-for", "10.0.0.1"), ("x-real-ip", "10.0.0.2")]);
        assert_eq!(http_client_ip(&h, None, &[]), "10.0.0.1");
    }

    #[test]
    fn http_client_ip_uses_x_real_ip_when_no_xff() {
        let h = headers_with(&[("x-real-ip", "10.0.0.2")]);
        assert_eq!(http_client_ip(&h, None, &[]), "10.0.0.2");
    }

    #[test]
    fn http_client_ip_empty_xff_falls_through() {
        let h = headers_with(&[("x-forwarded-for", ""), ("x-real-ip", "10.0.0.2")]);
        assert_eq!(http_client_ip(&h, None, &[]), "10.0.0.2");
    }

    #[test]
    fn http_client_ip_falls_back_to_peer_for_direct_connections() {
        // Direct connection (no proxy headers): the TCP peer is the client.
        let peer: SocketAddr = "203.0.113.7:5000".parse().unwrap();
        assert_eq!(
            http_client_ip(&HeaderMap::new(), Some(peer), &[]),
            "203.0.113.7"
        );
    }

    #[test]
    fn http_client_ip_untrusted_peer_ignores_forged_xff() {
        // Fail-safe for untrusted peers: an untrusted peer sending XFF → ignore
        // XFF and use the peer (before the fix XFF was trusted, allowing a
        // forged value to bypass key=ip rate limiting).
        let h = headers_with(&[("x-forwarded-for", "10.0.0.99")]);
        let peer: SocketAddr = "203.0.113.7:5000".parse().unwrap();
        assert_eq!(http_client_ip(&h, Some(peer), &[]), "203.0.113.7");
    }

    #[test]
    fn http_client_ip_trusted_proxy_honors_forwarded_client() {
        // A trusted proxy (10.0.0.0/8) forwards XFF → cleansed to the real client.
        let h = headers_with(&[("x-forwarded-for", "203.0.113.55")]);
        let peer: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        let trusted = vec!["10.0.0.0/8".parse().unwrap()];
        assert_eq!(http_client_ip(&h, Some(peer), &trusted), "203.0.113.55");
    }

    #[test]
    fn http_client_ip_empty_when_no_source() {
        assert_eq!(http_client_ip(&HeaderMap::new(), None, &[]), "");
    }
}
