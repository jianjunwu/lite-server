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
    /// Triton sequence-lifecycle markers projected from the resolved
    /// envelope meta; absent for every non-KServe request path.
    pub sequence_start: Option<bool>,
    pub sequence_end: Option<bool>,
    pub payload: Bytes,
}

/// The one wire builder.
#[must_use]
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
        sequence_start: input.sequence_start,
        sequence_end: input.sequence_end,
        ..Default::default()
    }
}

/// Sequence affinity from the HTTP `x-sequence-id` header (empty = absent).
#[must_use]
pub fn sequence_id_from_headers(headers: &ProtocolHeaders) -> Option<String> {
    headers
        .get("x-sequence-id")
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Build the wire metadata from T1 + T2 + T3.
#[must_use]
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
        route: t2.route.as_str(),
        headers,
        client_ip: &t1.client_ip,
        request_id: t1.request_id.as_str(),
        deadline_unix_ns: t3.deadline_unix_ns(),
        sequence_id: sequence_id.as_deref(),
        operation,
        sequence_start: t2.envelope.meta.sequence_start,
        sequence_end: t2.envelope.meta.sequence_end,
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
            request_id: crate::request_context::RequestId::try_new("rid-1").unwrap(),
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
            request_id: crate::request_context::RequestId::try_new("rid-1").unwrap(),
            client_ip: "10.0.0.7".to_string(),
            protocol: ClientProtocol::Native,
            model: ids::ModelId::try_new("m").unwrap(),
            version: ids::VersionId::try_new("1").unwrap(),
            route: ids::RouteId::try_new("/predict").unwrap(),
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

    #[test]
    fn envelope_sequence_flags_project_onto_the_wire() {
        for (start, end) in [
            (Some(true), Some(true)),
            (Some(true), Some(false)),
            (Some(false), Some(true)),
            (None, None),
        ] {
            let mut t2 = t2();
            t2.envelope.meta.sequence_start = start;
            t2.envelope.meta.sequence_end = end;
            let meta = build_request_meta_resolved(&t1(), &t2, &t3(), Bytes::new(), None);
            assert_eq!(meta.sequence_start, start, "sequence_start {start:?}");
            assert_eq!(meta.sequence_end, end, "sequence_end {end:?}");
        }
    }

    #[test]
    fn direct_builder_carries_explicit_sequence_flags() {
        let headers = ProtocolHeaders::default();
        let meta = build_request_meta(RequestMetaInput {
            route: "/predict",
            headers: &headers,
            client_ip: "10.0.0.7",
            request_id: "rid-flags",
            deadline_unix_ns: None,
            sequence_id: None,
            operation: None,
            sequence_start: Some(false),
            sequence_end: None,
            payload: Bytes::new(),
        });
        // Some(false) round-trips as an explicit not-a-boundary value, not absent.
        assert_eq!(meta.sequence_start, Some(false));
        assert_eq!(meta.sequence_end, None);
    }

    /// 0.9.0 invariant: exactly ONE `RequestMeta` assembly site. Every client
    /// request path (unary/stream/bidi/batch, HTTP + gRPC, ensemble steps)
    /// goes through `build_request_meta`; a new `RequestMeta { .. }` literal
    /// in production code forks header projection / trace injection /
    /// timestamp semantics and must instead become a builder input (or earn a
    /// documented whitelist entry below).
    #[test]
    fn request_meta_has_a_single_assembly_site() {
        // Production code that legitimately assembles the wire message without
        // the builder. These are NOT client request paths; the count is a
        // ratchet — a new literal in one of these files fails the test too.
        const ALLOWED: &[(&str, usize)] = &[
            // The single builder itself.
            ("src/application/request_meta.rs", 1),
            // Internal health probe (empty-body `x-lite-probe` ping).
            ("src/inference_queue/health.rs", 1),
            // Warmup synthesis (inference/route/stream warmups).
            ("src/worker/lifecycle.rs", 3),
        ];

        let src_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect_rs_files(&src_root, &mut files);
        files.sort();

        let mut violations = Vec::new();
        for path in files {
            // Standalone test modules (`tests.rs`, `*_tests.rs`) are declared
            // `#[cfg(test)]` in their parent mod.rs — the attribute lives
            // outside the file, so production_prefix cannot see it. Skip them
            // by the repo's test-file naming convention instead.
            let file_name = path
                .file_name()
                .expect("source files have a name")
                .to_string_lossy();
            if file_name == "tests.rs" || file_name.ends_with("_tests.rs") {
                continue;
            }
            let rel = path
                .strip_prefix(env!("CARGO_MANIFEST_DIR"))
                .expect("src files live under the crate root")
                .to_string_lossy()
                .replace('\\', "/");
            let content = std::fs::read_to_string(&path).expect("source file readable");
            let count = count_request_meta_literals(&production_prefix(&content));
            if count == 0 {
                continue;
            }
            match ALLOWED.iter().find(|(f, _)| *f == rel) {
                Some((_, allowed)) if *allowed == count => {}
                _ => violations.push(format!("{rel}: {count} literal(s)")),
            }
        }
        assert!(
            violations.is_empty(),
            "new RequestMeta assembly site(s) outside the single builder — route them \
             through application::request_meta::build_request_meta instead: {violations:?}"
        );
    }

    fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("src dir readable") {
            let path = entry.expect("dir entry readable").path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if path.is_dir() {
                // Test-only subtrees never assemble production wire messages.
                if name != "tests" {
                    collect_rs_files(&path, out);
                }
            } else if path.extension().is_some_and(|e| e == "rs") && name != "tests.rs" {
                out.push(path);
            }
        }
    }

    /// Everything before the first `#[cfg(test)]`-gated `mod` item — inline
    /// test modules legitimately build `RequestMeta` literals as fixtures.
    fn production_prefix(content: &str) -> String {
        let lines: Vec<&str> = content.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let t = line.trim_start();
            let same_line_mod = t.starts_with("#[cfg(test)]") && t.contains("mod ");
            let attr_is_test = t.starts_with("#[cfg(test)]") || t.starts_with("#[cfg(all(test");
            if same_line_mod {
                return lines[..i].join("\n");
            }
            if attr_is_test {
                // Look past further attributes for the annotated item.
                for next in lines.iter().skip(i + 1).take(4) {
                    let nt = next.trim_start();
                    if nt.is_empty() || nt.starts_with("#[") {
                        continue;
                    }
                    if nt.starts_with("mod ") {
                        return lines[..i].join("\n");
                    }
                    break;
                }
            }
        }
        content.to_string()
    }

    /// Struct-literal assemblies of the wire message; a `-> pb::RequestMeta {`
    /// return-type position is a function signature, not an assembly site.
    fn count_request_meta_literals(code: &str) -> usize {
        code.lines()
            .filter(|l| l.contains("RequestMeta {") && !l.contains("-> "))
            .count()
    }
}
