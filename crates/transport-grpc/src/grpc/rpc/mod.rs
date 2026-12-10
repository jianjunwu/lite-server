//! The five LiteServer RPC implementations, one file per RPC. Each holds the
//! inherent `*_impl` method doing the real work; the thin `impl LiteServer
//! for GrpcService` dispatch wrappers (admission / span / metrics / header
//! echo) stay together in `grpc::mod` — a trait impl cannot be split across
//! files (E0119).

mod batch;
mod bidi;
mod decoupled;
mod infer;
mod stream;

/// gRPC transport adapter over the single worker-meta builder.
///
/// gRPC carries headers as a map and sequence affinity as a field; the wire
/// assembly (trace injection, timestamp, header projection) is shared with
/// every HTTP request path.
pub(super) fn worker_request_meta(
    route: &str,
    headers: &std::collections::HashMap<String, String>,
    client_ip: &str,
    request_id: &str,
    sequence_id: Option<&str>,
    deadline_unix_ns: Option<i64>,
    payload: bytes::Bytes,
) -> crate::proto::liteserver::RequestMeta {
    let protocol_headers = crate::application::ir::ProtocolHeaders::new(
        headers
            .iter()
            .map(|(name, value)| (name.clone(), value.clone())),
    );
    crate::application::request_meta::build_request_meta(
        crate::application::request_meta::RequestMetaInput {
            route,
            headers: &protocol_headers,
            client_ip,
            request_id,
            deadline_unix_ns,
            sequence_id,
            operation: None,
            // Sequence lifecycle markers are a KServe-unary body concern; the
            // gRPC request fields stay unchanged.
            sequence_start: None,
            sequence_end: None,
            payload,
        },
    )
}
