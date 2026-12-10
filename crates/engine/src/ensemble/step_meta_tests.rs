// Step-meta convergence tests, split out of tests.rs to hold the size
// ratchet. A standalone `#[cfg(test)]` module with its own imports.

use super::assemble::build_step_meta;
use bytes::Bytes;
use liteserver_proto::liteserver as pb;
use std::collections::HashMap;

/// The step adapter must produce byte-identical wire metadata to the single
/// builder for the same inputs (timestamp excepted — both sides stamp now()).
#[test]
fn build_step_meta_matches_single_builder_output() {
    let headers: HashMap<String, String> = [
        (
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        ),
        ("x-tenant-id".to_string(), "acme".to_string()),
    ]
    .into_iter()
    .collect();
    let payload = Bytes::from_static(b"{\"x\":1}");

    let step = build_step_meta(
        "rid:step",
        "10.0.0.7",
        Some(1234),
        headers.clone(),
        payload.clone(),
    );
    let direct = crate::application::request_meta::build_request_meta(
        crate::application::request_meta::RequestMetaInput {
            route: "/predict",
            headers: &crate::application::ir::ProtocolHeaders::new(headers),
            client_ip: "10.0.0.7",
            request_id: "rid:step",
            deadline_unix_ns: Some(1234),
            sequence_id: None,
            operation: None,
            sequence_start: None,
            sequence_end: None,
            payload,
        },
    );

    let step_norm = pb::RequestMeta {
        timestamp_ns: 0,
        ..step
    };
    let direct_norm = pb::RequestMeta {
        timestamp_ns: 0,
        ..direct
    };
    assert_eq!(
        step_norm, direct_norm,
        "the step adapter must not diverge from the single builder"
    );
}

/// P-TRACE regression pin for the builder convergence: the wire meta of an
/// ensemble step must carry the SAME traceparent the pre-convergence code
/// injected (a manual `telemetry::inject` into the step headers inside the
/// `ensemble.step` span). Both constructions run inside the same entered
/// step span here, so any drift in WHERE the builder injects from (e.g.
/// building the meta outside the span guard) fails this test.
///
/// The parent request context is ATTACHED (the unit-test/special-scenario
/// path the `telemetry::inject` fallback documents): a linked parent makes
/// the step span's trace id stable across injections. With an empty current
/// context the step span's trace id is re-rolled per `sampled_context` call
/// (a pre-existing quirk of `link_parent` with an unattached current), which
/// would make two sequential injections legitimately differ.
#[cfg(feature = "telemetry")]
#[test]
#[serial_test::serial(otel)]
fn step_meta_traceparent_matches_legacy_manual_injection() {
    let _otel = crate::telemetry::test_support::OtelGlobalsGuard::capture();
    use opentelemetry::propagation::TextMapCompositePropagator;
    use opentelemetry::trace::{Span as _, TraceContextExt, Tracer, TracerProvider as _};
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use tracing_subscriber::layer::SubscriberExt;

    opentelemetry::global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
        Box::new(TraceContextPropagator::new()),
    ]));
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let tracer = provider.tracer("ensemble-test");
    let subscriber = tracing_subscriber::registry().with(
        tracing_opentelemetry::OpenTelemetryLayer::new(tracer.clone()),
    );
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);

    // The client request's context, attached — link_parent picks it up as the
    // step span's parent.
    let parent_otel = tracer.start("request");
    let parent_sc = parent_otel.span_context().clone();
    let _attached = opentelemetry::Context::current_with_span(parent_otel).attach();

    // Mirror the call-site wiring: the step span is linked to the current
    // context and entered, and the meta is built inside the guard.
    let step_span = tracing::info_span!("ensemble.step", step = "s", model = "m");
    crate::telemetry::link_parent(&step_span, &opentelemetry::Context::current());
    let _step_guard = step_span.enter();

    // Pre-convergence construction: manual inject into the step headers.
    let mut legacy_headers = HashMap::new();
    crate::telemetry::inject(&mut legacy_headers);
    // Post-convergence construction: the builder injects.
    let meta = build_step_meta("rid:s", "10.0.0.7", None, HashMap::new(), Bytes::new());

    let legacy_tp = legacy_headers
        .get("traceparent")
        .expect("legacy injection produced a traceparent");
    let wire_tp = meta
        .headers
        .get("traceparent")
        .expect("the builder injected a traceparent into the step meta");
    assert_eq!(
        wire_tp, legacy_tp,
        "the builder must inject the identical traceparent the manual injection produced"
    );

    // The parent/child shape is unchanged: the wire traceparent keeps the
    // client request's trace id with the STEP span as the worker's parent —
    // not the request span's own span id.
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    let step_cx = step_span.context().span().span_context().clone();
    assert!(step_cx.is_valid(), "the step span carries an OTel context");
    let (trace_id, span_id) = traceparent_ids(wire_tp);
    assert_eq!(
        (trace_id, span_id.clone()),
        (
            parent_sc.trace_id().to_string(),
            step_cx.span_id().to_string()
        ),
        "the wire traceparent is the step span in the client request's trace"
    );
    assert_ne!(
        span_id,
        parent_sc.span_id().to_string(),
        "the wire traceparent must not be the parent request span's context"
    );
}

/// (trace_id, span_id) out of a W3C traceparent — the flags nibble is the
/// sampler's business, not this pin's.
#[cfg(feature = "telemetry")]
fn traceparent_ids(tp: &str) -> (String, String) {
    let parts: Vec<&str> = tp.split('-').collect();
    assert_eq!(parts.len(), 4, "W3C traceparent shape, got {tp}");
    (parts[1].to_string(), parts[2].to_string())
}
