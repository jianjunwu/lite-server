//! gRPC interceptor: fills `RequestContext` once, pre-decode.
//!
//! **Responsibility boundary**: tonic `.interceptor()` has pre-call semantics —
//! it only extracts and fills; it cannot modify responses or intercept Status,
//! so echo / error logging / error-path injection stay in the handler.
//!
//! **pre/post-decode split**: the interceptor runs before decode and sees only
//! transport metadata (HTTP/2 headers) and the peer address; the protobuf
//! body's `headers` map (REST→gRPC bridge) is not visible here. Its fallback is
//! applied once by the handler after decode via `finalize_context` (the
//! extension instance is not written back; the handler gets the finalized
//! copy).

use crate::access_control::{AccessControl, EndpointClass};
use crate::callback::Protocol;
use crate::client_ip::{extract_client_ip, merge_xff, TrustedNetworks};
use crate::request_context::{fresh_request_id, header_value_ci, RequestContext, RequestId};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

/// gRPC pre-decode fill: extraction from transport metadata only.
/// A valid `x-client-request-id` metadata value is used as-is; an invalid or
/// absent one falls back to a fresh UUID v4 so the typed `RequestContext` is
/// always valid before decode. Inference handlers later run `finalize_context`,
/// which may replace that UUID with a valid proto `headers` value; a metadata
/// value always wins. An empty `client_ip` means the metadata did not provide
/// one and is left for `finalize_context` to apply the peer / proto `headers`
/// fallback.
///
/// client_ip is sanitized by the XFF fail-safe (`extract_client_ip`): the peer
/// anchors it, and metadata XFF/X-Real-IP is trusted only from a trusted proxy.
/// Repeated XFF headers are merged in appearance order.
pub(crate) fn from_grpc_metadata(
    metadata: &MetadataMap,
    _remote_addr: Option<SocketAddr>,
    trusted: &[ipnet::IpNet],
) -> RequestContext {
    let request_id = metadata
        .get("x-client-request-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| RequestId::try_new(s).ok())
        .unwrap_or_else(fresh_request_id);
    let xff = metadata_xff(metadata, "x-forwarded-for");
    let x_real_ip = metadata_first(metadata, "x-real-ip");
    let client_ip = extract_client_ip(
        xff.as_deref(),
        x_real_ip.as_deref(),
        _remote_addr.map(|a| a.ip()),
        trusted,
    )
    .map(|ip| ip.to_string())
    .unwrap_or_default();
    RequestContext {
        request_id,
        client_ip,
        trace_cx: crate::telemetry::extract_with(|key| {
            metadata.get(key).and_then(|v| v.to_str().ok())
        }), // W3C parent
        protocol: Protocol::Grpc,
        principal: None, // context_interceptor fills this from TlsConnectInfo afterwards
    }
}

/// Merge every `x-forwarded-for` metadata value (RFC appearance order).
fn metadata_xff(metadata: &MetadataMap, key: &str) -> Option<String> {
    merge_xff(metadata.get_all(key).iter().filter_map(|v| v.to_str().ok()))
}

fn metadata_first(metadata: &MetadataMap, key: &str) -> Option<String> {
    metadata
        .get(key)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Production interceptor for one tonic service: fills `RequestContext`
/// (pre-call, same as `context_interceptor`) AND enforces endpoint-class access
/// control for the service's class. Mounted per-service with the matching class
/// (LiteServer=Inference, Admin=Admin, health=Health) — the class is known at
/// mount time, so no per-RPC path parsing is needed. Denied → `Unauthenticated`.
/// loopback comes from the transport peer (UDS has none → treated as loopback).
pub fn service_interceptor(
    access_control: Arc<AccessControl>,
    class: EndpointClass,
    trusted: Arc<TrustedNetworks>,
) -> impl FnMut(Request<()>) -> Result<Request<()>, Status> + Send + Sync + Clone + 'static {
    move |mut request| {
        let remote = request.remote_addr();
        let mut cx = from_grpc_metadata(request.metadata(), remote, &trusted);
        cx.principal = tls_principal(request.extensions());
        // Admin/health handlers have no post-decode finalize step. The metadata
        // fill already supplies a UUID v4 when the client sent no valid ID, so
        // the audit record always carries one.
        let is_loopback = remote.map(|a| a.ip().is_loopback()).unwrap_or(true);
        if !access_control.check(
            class,
            Protocol::Grpc,
            |name| {
                request
                    .metadata()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .map(String::from)
            },
            is_loopback,
        ) {
            return Err(Status::unauthenticated("access denied"));
        }
        request.extensions_mut().insert(cx);
        Ok(request)
    }
}

/// tonic `.interceptor()` entry point (mounted on both LiteServer and health
/// services): pre-call extraction plus filling `RequestContext` into request
/// extensions. Transparent to unary / server-streaming / bidi semantics (it
/// runs once before every RPC call and never touches the message stream).
/// XFF: trusted is empty (fail-safe) — the production stack uses
/// `service_interceptor` to inject the real trusted set.
///
/// # Errors
/// Infallible in practice: context extraction never rejects a request (an
/// invalid or missing request ID is replaced with a fresh UUID), so the
/// returned `Status` is always `Ok`.
pub fn context_interceptor(mut request: Request<()>) -> Result<Request<()>, Status> {
    let mut cx = from_grpc_metadata(request.metadata(), request.remote_addr(), &[]);
    // TLS connections carry the mTLS client certificate via tonic's
    // TlsConnectInfo → principal (plain TCP/UDS is always None).
    cx.principal = tls_principal(request.extensions());
    request.extensions_mut().insert(cx);
    Ok(request)
}

/// Extract the mTLS client principal from transport extensions: the custom TLS
/// incoming (`tls::tls_incoming`) yields `TlsStream<TcpStream>`, so tonic's
/// blanket `Connected` impl puts `TlsConnectInfo<TcpConnectInfo>` (including
/// peer certs) into the extensions.
fn tls_principal(extensions: &tonic::Extensions) -> Option<String> {
    let info = extensions
        .get::<tonic::transport::server::TlsConnectInfo<tonic::transport::server::TcpConnectInfo>>(
        )?;
    let certs = info.peer_certs()?;
    certs.first().map(crate::tls::principal_from_cert)
}

/// post-decode finalize: the proto `headers` map fallback is visible only after
/// decode.
/// - When `cx` is None (the interceptor did not run, e.g. a test calling the
///   handler directly), synthesize it from metadata using the same rules as the
///   interceptor; the request ID is therefore always valid (metadata value or a
///   fresh UUID);
/// - request_id: a valid metadata value wins. When metadata supplied none, a
///   valid proto headers value replaces the pre-decode UUID; otherwise the UUID
///   is kept. The interceptor cannot see the body, so this is the only place the
///   proto fallback can apply;
/// - client_ip: keep it if already decided from metadata; otherwise apply the
///   XFF fail-safe to proto headers (`extract_client_ip`); otherwise the
///   transport peer address; finally the empty string.
pub(crate) fn finalize_context(
    cx: Option<RequestContext>,
    metadata: &MetadataMap,
    proto_headers: &HashMap<String, String>,
    remote_addr: Option<SocketAddr>,
    trusted: &[ipnet::IpNet],
) -> RequestContext {
    let mut cx = cx.unwrap_or_else(|| from_grpc_metadata(metadata, remote_addr, trusted));
    let metadata_request_id = metadata
        .get("x-client-request-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| RequestId::try_new(s).ok());
    if metadata_request_id.is_none() {
        if let Some(proto_id) = header_value_ci(proto_headers, "x-client-request-id")
            .and_then(|s| RequestId::try_new(s).ok())
        {
            cx.request_id = proto_id;
        }
    }
    if cx.client_ip.is_empty() {
        let xff = header_value_ci(proto_headers, "x-forwarded-for");
        let x_real_ip = header_value_ci(proto_headers, "x-real-ip");
        cx.client_ip = extract_client_ip(xff, x_real_ip, remote_addr.map(|a| a.ip()), trusted)
            .map(|ip| ip.to_string())
            .unwrap_or_default();
    }
    cx
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::metadata::MetadataKey;
    use uuid::Uuid;

    fn md_with(pairs: &[(&str, &str)]) -> MetadataMap {
        let mut md = MetadataMap::new();
        for (k, v) in pairs {
            md.insert(
                MetadataKey::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        md
    }

    fn headers_with(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn addr(ip: &str) -> Option<SocketAddr> {
        Some(format!("{ip}:5000").parse().unwrap())
    }

    // ===== interceptor: fill extensions once =====

    #[test]
    fn interceptor_fills_request_context_extensions() {
        let mut request = Request::new(());
        *request.metadata_mut() = md_with(&[
            ("x-client-request-id", "from-metadata"),
            ("x-forwarded-for", "10.0.0.1"),
        ]);

        let request = context_interceptor(request).expect("interceptor must not reject");

        let cx = request
            .extensions()
            .get::<RequestContext>()
            .expect("RequestContext must be in extensions");
        assert_eq!(cx.request_id.as_str(), "from-metadata");
        assert_eq!(cx.client_ip, "10.0.0.1");
        assert_eq!(cx.protocol, Protocol::Grpc);
        assert!(cx.principal.is_none());
        assert!(
            cx.trace_cx.get::<u32>().is_none(),
            "P-TRACE 前 trace_cx 为空 Context"
        );
    }

    #[test]
    fn interceptor_passes_request_through_untouched() {
        // Streaming-semantics guard: the interceptor only adds context to the
        // extensions; it does not modify metadata / message (pre-call transparent).
        let mut request = Request::new(());
        *request.metadata_mut() = md_with(&[("x-api-key", "sk-a")]);
        let request = context_interceptor(request).unwrap();
        assert_eq!(
            request
                .metadata()
                .get("x-api-key")
                .and_then(|v| v.to_str().ok()),
            Some("sk-a")
        );
        assert_eq!(*request.get_ref(), ());
    }

    #[test]
    fn interceptor_generates_uuid_and_leaves_client_ip_empty_when_metadata_absent() {
        // No metadata request ID → a fresh UUID; client_ip is left for the
        // post-decode finalize step.
        let request = context_interceptor(Request::new(())).unwrap();
        let cx = request.extensions().get::<RequestContext>().unwrap();
        assert!(
            Uuid::parse_str(cx.request_id.as_str()).is_ok(),
            "expected UUID, got {}",
            cx.request_id
        );
        assert_eq!(cx.client_ip, "");
    }

    // ===== from_grpc_metadata: metadata-side extraction (the metadata branch
    //       of the former extract_request_id / extract_client_ip, tests moved
    //       along) =====

    #[test]
    fn metadata_request_id_valid_value() {
        let md = md_with(&[("x-client-request-id", "from-metadata")]);
        assert_eq!(
            from_grpc_metadata(&md, None, &[]).request_id.as_str(),
            "from-metadata"
        );
    }

    #[test]
    fn metadata_request_id_replaces_invalid_value_with_uuid() {
        let md = md_with(&[("x-client-request-id", &"x".repeat(513))]);
        let request_id = from_grpc_metadata(&md, None, &[]).request_id;
        assert!(
            Uuid::parse_str(request_id.as_str()).is_ok(),
            "expected UUID, got {request_id}"
        );
    }

    #[test]
    fn metadata_client_ip_prefers_xff_over_real_ip() {
        // No peer (UDS) + empty trusted: header precedence is preserved.
        let md = md_with(&[("x-forwarded-for", "10.0.0.1"), ("x-real-ip", "10.0.0.2")]);
        assert_eq!(from_grpc_metadata(&md, None, &[]).client_ip, "10.0.0.1");
    }

    #[test]
    fn metadata_client_ip_skips_empty_xff() {
        let md = md_with(&[("x-forwarded-for", ""), ("x-real-ip", "10.0.0.2")]);
        assert_eq!(from_grpc_metadata(&md, None, &[]).client_ip, "10.0.0.2");
    }

    // ===== XFF (gRPC side): peer-anchored fail-safe =====

    #[test]
    fn metadata_client_ip_untrusted_peer_ignores_forged_xff() {
        // An untrusted TCP peer carrying XFF → ignore XFF and use the peer (anti-forgery).
        let md = md_with(&[("x-forwarded-for", "10.0.0.99")]);
        assert_eq!(
            from_grpc_metadata(&md, addr("203.0.113.7"), &[]).client_ip,
            "203.0.113.7"
        );
    }

    #[test]
    fn metadata_client_ip_trusted_proxy_honors_forwarded_client() {
        let md = md_with(&[("x-forwarded-for", "203.0.113.55")]);
        let trusted = vec!["10.0.0.0/8".parse().unwrap()];
        assert_eq!(
            from_grpc_metadata(&md, addr("10.0.0.1"), &trusted).client_ip,
            "203.0.113.55"
        );
    }

    // ===== finalize_context: post-decode fallback (the proto headers / peer
    //       UUID branches of the former extract_*, tests moved along) =====

    #[test]
    fn finalize_keeps_metadata_request_id_over_proto_headers() {
        let md = md_with(&[("x-client-request-id", "from-metadata")]);
        let proto = headers_with(&[("x-client-request-id", "from-headers")]);
        let cx = finalize_context(None, &md, &proto, None, &[]);
        assert_eq!(cx.request_id.as_str(), "from-metadata");
    }

    #[test]
    fn finalize_falls_back_to_proto_headers_request_id() {
        let proto = headers_with(&[("x-client-request-id", "from-headers")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, None, &[]);
        assert_eq!(cx.request_id.as_str(), "from-headers");
    }

    #[test]
    fn finalize_falls_back_to_proto_headers_request_id_case_insensitively() {
        // The proto `headers` map is client-supplied and not normalized: a
        // canonical-cased `X-Client-Request-Id` must still win over the
        // pre-decode UUID.
        let proto = headers_with(&[("X-Client-Request-Id", "from-headers")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, None, &[]);
        assert_eq!(cx.request_id.as_str(), "from-headers");
    }

    #[test]
    fn finalize_skips_invalid_metadata_value_then_uses_proto() {
        let md = md_with(&[("x-client-request-id", &"x".repeat(513))]);
        let proto = headers_with(&[("x-client-request-id", "from-headers")]);
        let cx = finalize_context(None, &md, &proto, None, &[]);
        assert_eq!(cx.request_id.as_str(), "from-headers");
    }

    #[test]
    fn finalize_keeps_predecode_uuid_when_neither_source_has_an_id() {
        let cx = finalize_context(None, &MetadataMap::new(), &HashMap::new(), None, &[]);
        assert!(
            Uuid::parse_str(cx.request_id.as_str()).is_ok(),
            "expected UUID, got {}",
            cx.request_id
        );
    }

    #[test]
    fn finalize_keeps_metadata_client_ip_over_proto_headers() {
        // No peer (UDS) → metadata XFF applies (the fail-safe does not trigger);
        // once metadata matches, finalize does not overwrite. The proto XFF
        // 10.0.0.3 is ignored (cx is already non-empty).
        let md = md_with(&[("x-forwarded-for", "10.0.0.1")]);
        let proto = headers_with(&[("x-forwarded-for", "10.0.0.3")]);
        let cx = finalize_context(None, &md, &proto, None, &[]);
        assert_eq!(cx.client_ip, "10.0.0.1");
    }

    #[test]
    fn finalize_uses_metadata_real_ip_when_no_xff() {
        let md = md_with(&[("x-real-ip", "10.0.0.2")]);
        let cx = finalize_context(None, &md, &HashMap::new(), None, &[]);
        assert_eq!(cx.client_ip, "10.0.0.2");
    }

    #[test]
    fn finalize_falls_back_to_proto_headers_client_ip() {
        // No peer (UDS) + metadata absent → the proto headers XFF applies.
        let proto = headers_with(&[("x-forwarded-for", "10.0.0.3")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, None, &[]);
        assert_eq!(cx.client_ip, "10.0.0.3");
    }

    #[test]
    fn finalize_falls_back_to_proto_headers_client_ip_case_insensitively() {
        // Canonical casing must be honored for both XFF and X-Real-IP.
        let proto = headers_with(&[("X-Forwarded-For", "10.0.0.3")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, None, &[]);
        assert_eq!(cx.client_ip, "10.0.0.3");

        let proto = headers_with(&[("X-Real-IP", "10.0.0.4")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, None, &[]);
        assert_eq!(cx.client_ip, "10.0.0.4");
    }

    #[test]
    fn finalize_canonical_proto_xff_keeps_peer_anchor_rules() {
        // Case normalization must not weaken the fail-safe: an untrusted peer
        // ignores canonical-cased XFF.
        let proto = headers_with(&[("X-Forwarded-For", "10.0.0.99")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, addr("192.168.1.1"), &[]);
        assert_eq!(cx.client_ip, "192.168.1.1");

        // A peer anchor (trusted or not) decides before the client-settable
        // proto map is consulted, so transport metadata stays authoritative.
        let trusted = vec!["10.0.0.0/8".parse().unwrap()];
        let cx = finalize_context(
            None,
            &MetadataMap::new(),
            &proto,
            addr("10.0.0.1"),
            &trusted,
        );
        assert_eq!(cx.client_ip, "10.0.0.1");
    }

    #[test]
    fn finalize_falls_back_to_remote_addr() {
        // No header → peer (an untrusted direct peer is the client).
        let cx = finalize_context(
            None,
            &MetadataMap::new(),
            &HashMap::new(),
            addr("192.168.1.1"),
            &[],
        );
        assert_eq!(cx.client_ip, "192.168.1.1");
    }

    #[test]
    fn finalize_client_ip_empty_when_no_source() {
        let cx = finalize_context(None, &MetadataMap::new(), &HashMap::new(), None, &[]);
        assert_eq!(cx.client_ip, "");
    }

    #[test]
    fn finalize_untrusted_peer_ignores_proto_xff() {
        // XFF: an untrusted peer + proto headers XFF → ignore XFF and use the peer.
        let proto = headers_with(&[("x-forwarded-for", "10.0.0.99")]);
        let cx = finalize_context(None, &MetadataMap::new(), &proto, addr("192.168.1.1"), &[]);
        assert_eq!(cx.client_ip, "192.168.1.1");
    }

    #[test]
    fn finalize_trusted_proxy_without_xff_does_not_consult_proto_map() {
        // A TRUSTED proxy that adds no transport XFF: the peer anchor decides
        // (the proxy itself) — `extract_client_ip` already returned a
        // non-empty ip, so the client-settable proto map is never consulted.
        // The proto-header fallback is therefore gated by the SAME trust rule
        // the HTTP side applies (`http_client_ip` → `extract_client_ip`), not
        // unconditional.
        let proto = headers_with(&[("x-forwarded-for", "10.0.0.99")]);
        let trusted = vec!["10.0.0.0/8".parse().unwrap()];
        let cx = finalize_context(
            None,
            &MetadataMap::new(),
            &proto,
            addr("10.0.0.1"),
            &trusted,
        );
        assert_eq!(cx.client_ip, "10.0.0.1");
    }

    #[test]
    fn finalize_respects_interceptor_filled_context() {
        // The interceptor already filled it (production path): finalize does not
        // overwrite decided fields. The request has no remote_addr (UDS) → when
        // metadata lacks XFF, client_ip stays empty and finalize uses the proto
        // headers XFF (no peer → header precedence).
        let md = md_with(&[("x-client-request-id", "from-metadata")]);
        let request = context_interceptor({
            let mut r = Request::new(());
            *r.metadata_mut() = md.clone();
            r
        })
        .unwrap();
        let prefilled = request.extensions().get::<RequestContext>().cloned();
        let proto = headers_with(&[
            ("x-client-request-id", "from-headers"),
            ("x-forwarded-for", "10.0.0.3"),
        ]);
        let cx = finalize_context(prefilled, &md, &proto, None, &[]);
        assert_eq!(cx.request_id.as_str(), "from-metadata");
        assert_eq!(
            cx.client_ip, "10.0.0.3",
            "metadata 未给 client_ip 时 proto headers 生效"
        );
    }

    // ===== guard: gRPC handlers no longer extract request_id/client_ip inline individually =====

    /// After the split, handler production code lives in rpc/*.rs — the guard
    /// must scan those files; scanning only mod.rs would be a no-op.
    const HANDLER_SOURCES: [(&str, &str); 6] = [
        ("mod.rs", include_str!("mod.rs")),
        ("rpc/infer.rs", include_str!("rpc/infer.rs")),
        ("rpc/batch.rs", include_str!("rpc/batch.rs")),
        ("rpc/stream.rs", include_str!("rpc/stream.rs")),
        ("rpc/bidi.rs", include_str!("rpc/bidi.rs")),
        ("rpc/decoupled.rs", include_str!("rpc/decoupled.rs")),
    ];

    #[test]
    fn grpc_handlers_do_not_extract_inline() {
        for (name, src) in HANDLER_SOURCES {
            let boundary = src.find("#[cfg(test)]").unwrap_or(src.len());
            let prod = &src[..boundary];
            assert!(
                !prod.contains("extract_request_id"),
                "{name} handlers must read RequestContext (interceptor::finalize_context), not extract_request_id inline"
            );
            assert!(
                !prod.contains("extract_client_ip"),
                "{name} handlers must read RequestContext (interceptor::finalize_context), not extract_client_ip inline"
            );
        }
    }

    /// Text guard: gRPC error returns always go through the `err()` graded
    /// logging helper (client-class → info!, others → error!), and streaming
    /// paths use the same form as unary. Inline `model_error_status(` calls
    /// must stay wrapped in `err(`; the streaming paths instead call the
    /// shared `stream_error_status` helper, which must itself route through
    /// `err(`. Definitions and tests inside error.rs are out of scope.
    #[test]
    fn streaming_model_errors_go_through_graded_logging() {
        let mut unary_calls = 0usize;
        let mut streaming_calls = 0usize;
        for (name, src) in HANDLER_SOURCES {
            let boundary = src.find("#[cfg(test)]").unwrap_or(src.len());
            let prod = &src[..boundary];
            let unguarded: Vec<String> = prod
                .lines()
                .enumerate()
                .filter(|(_, l)| {
                    // A call site must carry `err(model_error_status(` on the
                    // same line; definition lines (fn model_error_status) and
                    // test cases are excluded.
                    l.contains("model_error_status(")
                        && !l.contains("err(model_error_status")
                        && !l.trim_start().starts_with("fn model_error_status")
                })
                .map(|(i, l)| format!("{name}:{}: {}", i + 1, l.trim()))
                .collect();
            unary_calls += prod.matches("model_error_status(").count();
            streaming_calls += prod.matches("stream_error_status(").count();
            assert!(
                unguarded.is_empty(),
                "structured model errors must go through err() graded logging, unguarded: {unguarded:?}"
            );
        }

        // Anti-no-op assertion: the streaming paths (stream/bidi/decoupled)
        // must all call the shared helper, and the helper must grade-log.
        assert!(
            streaming_calls >= 3,
            "guard found only {streaming_calls} stream_error_status( call sites, expected >=3"
        );
        let error_src = include_str!("error.rs");
        let boundary = error_src.find("#[cfg(test)]").unwrap_or(error_src.len());
        let error_prod = &error_src[..boundary];
        let helper_start = error_prod
            .find("fn stream_error_status(")
            .expect("stream_error_status helper must exist");
        let helper = &error_prod[helper_start..];
        let helper_end = helper.find("\n}\n").expect("helper body must be delimited");
        assert!(
            helper[..helper_end].contains("err("),
            "stream_error_status must route through err() graded logging"
        );
        assert!(
            unary_calls >= 1,
            "guard found no unary model_error_status( call sites; a file move could silently disable it"
        );
    }
}
