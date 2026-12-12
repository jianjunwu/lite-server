//! Response metadata: request_id/processing-time echo headers,
//! per-request metric recording, and custom-header injection with
//! hop-by-hop filtering.

use super::error::grpc_code_to_status_family;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Response, Status};

/// Extract the inbound OTel parent context from gRPC metadata (single
/// extraction invariant). This is the pre-split `telemetry::extract_grpc`
/// entry point; the engine owns the propagator/baggage logic and takes a
/// header-lookup closure so it stays transport-free.
pub fn extract_grpc(metadata: &MetadataMap) -> crate::telemetry::Context {
    crate::telemetry::extract_with(|key| metadata.get(key).and_then(|v| v.to_str().ok()))
}

/// Take request_id from inbound metadata (for span fields; same source as the
/// interceptor). Extracts inbound `x-client-request-id` (empty → empty string).
/// **Applies the same `is_valid_request_id` validation as the interceptor**
/// (an invalid value — too long / non-ASCII — returns an empty string, with the
/// downstream UUID as fallback; otherwise the span's request_id would diverge
/// from the validated value used for echo/RequestMeta). The context's
/// request_id is preferred; this function is only a fallback for paths without
/// the interceptor.
pub(super) fn metadata_request_id(metadata: &MetadataMap) -> String {
    metadata
        .get("x-client-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| crate::validation::is_valid_request_id(s))
        .map(String::from)
        .unwrap_or_default()
}

/// Inject `x-request-id` + `x-processing-time-ms` into response/error metadata
/// (matching HTTP observability_middleware on the error path). The interceptor
/// is pre-call and cannot modify responses, so echo is done uniformly at the
/// handler exit.
pub(super) fn echo_grpc_response_headers<T>(
    result: Result<Response<T>, Status>,
    request_id: &str,
    start: Instant,
) -> Result<Response<T>, Status> {
    let elapsed = start.elapsed();
    match result {
        Ok(mut response) => {
            inject_echo_headers(response.metadata_mut(), request_id, elapsed);
            Ok(response)
        }
        Err(mut status) => {
            inject_echo_headers(status.metadata_mut(), request_id, elapsed);
            Err(status)
        }
    }
}

/// Echo parity: early rejections from guards such as admission happen before
/// the handler-exit echo wrapper — move the echo forward to the guard so the
/// rejection response also carries `x-request-id`/`x-processing-time-ms`
/// (matching HTTP observability, which always echoes at the outermost layer).
/// request_id prefers the interceptor-validated RequestContext (including its
/// UUID fallback).
pub(super) fn echo_early_rejection<T>(mut status: Status, request: &tonic::Request<T>) -> Status {
    let rid = request
        .extensions()
        .get::<crate::request_context::RequestContext>()
        .map(|rc| rc.request_id.as_str().to_string())
        .unwrap_or_else(|| metadata_request_id(request.metadata()));
    inject_echo_headers(
        status.metadata_mut(),
        &rid,
        std::time::Duration::from_millis(0),
    );
    status
}

/// Inject the echo headers (skip request_id when absent/invalid; processing-time
/// is always injected).
fn inject_echo_headers(metadata: &mut MetadataMap, request_id: &str, elapsed: Duration) {
    if !request_id.is_empty() {
        if let Ok(v) = MetadataValue::try_from(request_id) {
            metadata.insert("x-request-id", v);
        }
    }
    if let Ok(v) = MetadataValue::try_from(elapsed.as_millis().to_string().as_str()) {
        metadata.insert("x-processing-time-ms", v);
    }
}

/// Map a worker-reported HTTP status code to a request-metric family —
/// parity with `http/handlers::status_family`: `0` (unset) counts as
/// success.
fn worker_status_family(status_code: i32) -> &'static str {
    match status_code / 100 {
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        5 => "5xx",
        _ => "2xx", // 0 (unset) counts as success
    }
}

/// Unified unary request-metric recording point (success → "2xx"; errors follow
/// `grpc_code_to_status_family`).
///
/// A `Status.code == "Ok"` response is not necessarily a 2xx — the
/// worker's `status_code` (the output step's override) is client-visible on
/// `InferResponse`/`BatchInferResponse`, so the family comes from it when
/// present, mirroring the HTTP side (`status_family(single.status_code)`).
pub(super) fn record_grpc_request_end<T>(
    method: &str,
    model: &str,
    version: &str,
    registered: bool,
    start: Instant,
    result: &Result<T, Status>,
    worker_status_code: i32,
) {
    let family = match result {
        Ok(_) => worker_status_family(worker_status_code),
        Err(s) => grpc_code_to_status_family(s.code()),
    };
    let code = match result {
        Ok(_) => "OK",
        Err(s) => super::error::grpc_code_label(s.code()),
    };
    let elapsed = start.elapsed().as_secs_f64();
    // Route-level RED: method is the closed RPC-name set, code the fixed gRPC
    // status table.
    crate::metrics::prometheus::record_grpc_route(method, code, elapsed);
    // Unresolved pairs record under a constant
    // label — their series would otherwise be permanent.
    let (m, v) = crate::metrics::prometheus::reject_labels(registered, model, version);
    crate::metrics::prometheus::record_request_end(m, v, family, elapsed);
}

/// Headers that must not be set by user code (RFC 7230 §6.1 hop-by-hop headers
/// and other transport headers managed by the server).
const BLOCKED_RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "content-length",
    "transfer-encoding",
    "content-encoding",
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "upgrade",
];

/// Returns the worker response headers a gRPC client should see, as they go
/// into `InferResponse.headers`.
///
/// Still filters `BLOCKED_RESPONSE_HEADERS`: those describe the HTTP hop (or
/// are set by the server on every other face), so a worker may not put them on
/// the response — the same policy the HTTP egress applies via
/// `protocol::inject_response_headers_into`.
pub(super) fn response_headers_for_grpc(
    headers: &HashMap<String, String>,
) -> HashMap<String, String> {
    headers
        .iter()
        .filter(|(k, _)| !BLOCKED_RESPONSE_HEADERS.contains(&k.to_ascii_lowercase().as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

#[cfg(test)]
mod audit_tests {
    /// Unary completion records route-level RED under the closed RPC-name and
    /// status-code labels.
    #[test]
    fn record_grpc_request_end_records_route_red() {
        use super::record_grpc_request_end;
        use std::time::Instant;
        use tonic::Status;

        let counter = |code: &str| {
            crate::metrics::prometheus::GRPC_ROUTE_REQUESTS_TOTAL
                .with_label_values(&["Infer", code])
        };
        let ok_before = counter("OK").get();
        let ok: Result<(), Status> = Ok(());
        record_grpc_request_end("Infer", "m", "1", true, Instant::now(), &ok, 200);
        assert!(
            counter("OK").get() >= ok_before + 1.0,
            "a successful Infer must count under code=OK"
        );

        let err_before = counter("UNAVAILABLE").get();
        let err: Result<(), Status> = Err(Status::unavailable("down"));
        record_grpc_request_end("Infer", "m", "1", true, Instant::now(), &err, 0);
        assert!(
            counter("UNAVAILABLE").get() >= err_before + 1.0,
            "a failed Infer must count under its gRPC code"
        );
    }

    // Regression evidence: the span's request_id source `metadata_request_id`
    // must apply the same `is_valid_request_id` validation as the
    // interceptor→finalize chain, so the span's request_id matches the echoed
    // x-request-id / RequestMeta.request_id.
    use super::metadata_request_id;
    use crate::grpc::interceptor::finalize_context;
    use std::collections::HashMap;
    use tonic::metadata::{MetadataKey, MetadataMap};

    #[test]
    fn test_audit_data_span_request_id_diverges_from_validated_context() {
        // A 513-character x-client-request-id: is_valid_request_id rejects it
        // (>512). The interceptor validates → empty → finalize generates a UUID
        // (echo/RequestMeta read the UUID); metadata_request_id would only
        // filter the empty string → the span would read the invalid 513-char
        // original.
        let oversized = "x".repeat(513);
        let mut md = MetadataMap::new();
        md.insert(
            MetadataKey::from_bytes(b"x-client-request-id").unwrap(),
            oversized.parse().unwrap(),
        );
        let finalized = finalize_context(None, &md, &HashMap::new(), None, &[]);
        // Precondition check: the finalize chain indeed rejected the invalid value (generated a UUID).
        assert!(uuid::Uuid::parse_str(finalized.request_id.as_str()).is_ok());
        assert_ne!(finalized.request_id.as_str(), oversized);

        let span_rid = metadata_request_id(&md);
        assert!(
            span_rid.is_empty() || crate::validation::is_valid_request_id(&span_rid),
            "observability 读到同一 request_id / 无重复提取：span 的 \
             request_id 来源必须与 interceptor 同源同校验；当前 span 读到被拒收的 \
             513 字符非法值，与回显的 UUID 不一致（HTTP 侧 span 读 context，无此分叉）"
        );
    }
}
