//! The single worker `RequestMeta` builder.
//!
//! Converts the layered contexts into the protobuf wire message the worker
//! consumes: T1 contributes transport identity, T2 the semantic route and
//! decoded headers, T3 the attempt deadline. Keeping one builder prevents
//! handlers and stream loops from re-deriving headers, timestamps, trace
//! injection, and sequence affinity independently.

use crate::application::execution_context::ExecutionContext;
use crate::application::resolved_request::ResolvedRequest;
use crate::proto::liteserver as pb;
use crate::request_context::RequestContext;
use bytes::Bytes;
use std::collections::HashMap;

/// Build the worker wire metadata from T1 + T2 + T3.
pub fn build_request_meta(
    t1: &RequestContext,
    t2: &ResolvedRequest,
    t3: &ExecutionContext,
    payload: Bytes,
) -> pb::RequestMeta {
    let mut headers: HashMap<String, String> = t2
        .envelope
        .meta
        .headers
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    // Inject the active span's trace context. This overwrites any client
    // traceparent so the worker is a child of the server span.
    crate::telemetry::inject(&mut headers);

    let sequence_id = t2
        .envelope
        .meta
        .headers
        .get("x-sequence-id")
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let timestamp_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64;

    pb::RequestMeta {
        route: t2.route.clone(),
        headers,
        client_ip: t1.client_ip.clone(),
        request_id: t1.request_id.clone(),
        timestamp_ns,
        payload,
        sequence_id,
        deadline_unix_ns: t3.deadline_unix_ns(),
        ..Default::default()
    }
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
        let meta = build_request_meta(&t1(), &t2(), &t3(), Bytes::from_static(b"body"));

        assert_eq!(meta.route, "/predict");
        assert_eq!(meta.request_id, "rid-1");
        assert_eq!(meta.client_ip, "10.0.0.7");
        assert_eq!(meta.sequence_id.as_deref(), Some("seq-9"));
        assert_eq!(meta.deadline_unix_ns, Some(1234));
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
        let meta = build_request_meta(&t1(), &t2, &t3(), Bytes::new());
        assert!(meta.sequence_id.is_none());
    }
}
