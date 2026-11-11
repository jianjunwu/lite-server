//! The single worker `RequestMeta` builder.
//!
//! Every request path (HTTP unary/stream/bidi/custom routes and gRPC
//! infer/stream/bidi/decoupled/batch) assembles the worker wire message here:
//! header projection, trace injection, timestamp, and sequence affinity have
//! exactly one implementation. The layered-context constructor is a thin
//! adapter over the same wire assembly.

use crate::application::execution_context::ExecutionContext;
use crate::application::ir::ProtocolHeaders;
use crate::application::resolved_request::ResolvedRequest;
use crate::request_context::RequestContext;
use bytes::Bytes;
use liteserver_proto::liteserver as pb;
use std::collections::HashMap;

/// Everything the worker wire metadata needs, independent of transport.
#[derive(Debug)]
pub struct RequestMetaInput<'a> {
    pub route: &'a str,
    pub headers: &'a ProtocolHeaders,
    pub client_ip: &'a str,
    pub request_id: &'a str,
    /// Only a client-specified deadline (or a non-stream fallback) belongs
    /// here; streaming paths pass `stream_meta_unix_ns` semantics.
    pub deadline_unix_ns: Option<i64>,
    /// Explicit sequence affinity (gRPC carries it as a field; HTTP reads the
    /// `x-sequence-id` header).
    pub sequence_id: Option<&'a str>,
    /// Typed dispatch selector; absent means the ordinary inference pipeline.
    pub operation: Option<&'a str>,
    pub payload: Bytes,
}

/// The one wire builder.
pub fn build_request_meta(input: RequestMetaInput<'_>) -> pb::RequestMeta {
    let mut headers: HashMap<String, String> = input
        .headers
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    // Inject the active span's trace context. This overwrites any client
    // traceparent so the worker is a child of the server span.
    crate::telemetry::inject(&mut headers);

    let timestamp_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64;

    pb::RequestMeta {
        route: input.route.to_string(),
        headers,
        client_ip: input.client_ip.to_string(),
        request_id: input.request_id.to_string(),
        timestamp_ns,
        payload: input.payload,
        sequence_id: input.sequence_id.map(str::to_string),
        deadline_unix_ns: input.deadline_unix_ns,
        operation: input.operation.map(str::to_string),
        ..Default::default()
    }
}

/// Sequence affinity from the HTTP `x-sequence-id` header (empty = absent).
pub fn sequence_id_from_headers(headers: &ProtocolHeaders) -> Option<String> {
    headers
        .get("x-sequence-id")
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Build the wire metadata from T1 + T2 + T3.
pub fn build_request_meta_resolved(
    t1: &RequestContext,
    t2: &ResolvedRequest,
    t3: &ExecutionContext,
    payload: Bytes,
    operation: Option<&str>,
) -> pb::RequestMeta {
    let headers = &t2.envelope.meta.headers;
    let sequence_id = sequence_id_from_headers(headers);
    build_request_meta(RequestMetaInput {
        route: &t2.route,
        headers,
        client_ip: &t1.client_ip,
        request_id: &t1.request_id,
        deadline_unix_ns: t3.deadline_unix_ns(),
        sequence_id: sequence_id.as_deref(),
        operation,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::execution_context::ExecutionContextParts;
    use crate::application::ir::{
        ClientProtocol, EnvelopeMeta, EnvelopePayload, InferEnvelope, NativeEnvelope,
        ProtocolHeaders,
    };
    use crate::application::resolved_request::ResolvedRequestParts;
    use crate::callback::Protocol;
    use crate::config::ModelConfig;
    use crate::domain::CapabilitySet;

    fn t1() -> RequestContext {
        RequestContext {
            request_id: "rid-1".to_string(),
            client_ip: "10.0.0.7".to_string(),
            trace_cx: opentelemetry::Context::new(),
            protocol: Protocol::Http,
            principal: None,
        }
    }

    fn t2() -> ResolvedRequest {
        let mut headers = ProtocolHeaders::default();
        headers.insert("x-sequence-id", "seq-9");
        headers.insert("x-custom", "value");
        ResolvedRequest::resolve(ResolvedRequestParts {
            request_id: "rid-1".to_string(),
            client_ip: "10.0.0.7".to_string(),
            protocol: ClientProtocol::Native,
            model: "m".to_string(),
            version: "1".to_string(),
            route: "/predict".to_string(),
            ensemble: false,
            config: ModelConfig::default(),
            capabilities: CapabilitySet::all(),
            hints: Default::default(),
            envelope: InferEnvelope::new(
                EnvelopeMeta {
                    path: "/predict".to_string(),
                    protocol: ClientProtocol::Native,
                    model: Some("m".to_string()),
                    version: Some("1".to_string()),
                    headers,
                    ..EnvelopeMeta::default()
                },
                EnvelopePayload::Native(NativeEnvelope {
                    payload: Bytes::from_static(b"{}"),
                    content_type: None,
                }),
            ),
        })
    }

    fn t3() -> ExecutionContext {
        ExecutionContext::new(ExecutionContextParts {
            deadline_unix_ns: Some(1234),
            deadline_client_specified: true,
            attempt: 0,
            worker_id: None,
            stream_id: None,
        })
    }

    #[test]
    fn builder_maps_layers_to_wire_fields() {
        let meta =
            build_request_meta_resolved(&t1(), &t2(), &t3(), Bytes::from_static(b"body"), None);

        assert_eq!(meta.route, "/predict");
        assert_eq!(meta.request_id, "rid-1");
        assert_eq!(meta.client_ip, "10.0.0.7");
        assert_eq!(meta.sequence_id.as_deref(), Some("seq-9"));
        assert_eq!(meta.deadline_unix_ns, Some(1234));
        assert!(meta.operation.is_none());
        assert_eq!(meta.payload, Bytes::from_static(b"body"));
        assert_eq!(
            meta.headers.get("x-custom").map(String::as_str),
            Some("value")
        );
        assert!(meta.timestamp_ns > 0);
    }

    #[test]
    fn missing_sequence_header_is_absent() {
        let mut t2 = t2();
        t2.envelope.meta.headers = ProtocolHeaders::default();
        let meta = build_request_meta_resolved(&t1(), &t2, &t3(), Bytes::new(), None);
        assert!(meta.sequence_id.is_none());
    }

    #[test]
    fn operation_rides_the_wire_only_when_set() {
        let meta = build_request_meta_resolved(&t1(), &t2(), &t3(), Bytes::new(), Some("chat"));
        assert_eq!(meta.operation.as_deref(), Some("chat"));
    }
}
