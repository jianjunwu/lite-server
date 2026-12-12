/// A serve() that ends in the same process as a later serve() must NOT
/// shut the provider down: the installed subscriber keeps the OTel layer
/// bound to that provider's tracer. `flush` exports what is buffered and
/// leaves the provider installed; only `shutdown` clears the slots.
#[cfg(feature = "telemetry")]
#[tokio::test]
#[serial_test::serial(otel)]
async fn flush_keeps_the_providers_installed() {
    let _otel = test_support::OtelGlobalsGuard::capture();
    let cfg = crate::config::TelemetryConfig {
        enabled: true,
        // Never actually dialed: the exporter builds lazily.
        otlp_endpoint: "http://127.0.0.1:1".to_string(),
        metrics_enabled: true,
        ..Default::default()
    };
    let _layer = super::otel::init(&cfg);
    assert!(
        super::otel::TRACER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some(),
        "init installs the tracer provider"
    );
    assert!(
        super::otel::METER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some(),
        "init installs the meter provider"
    );

    super::otel::flush().await;
    assert!(
        super::otel::TRACER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some(),
        "flush must leave the tracer provider installed for the next serve"
    );
    assert!(
        super::otel::METER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some(),
        "flush must leave the meter provider installed"
    );

    super::otel::shutdown().await;
    assert!(
        super::otel::TRACER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_none(),
        "shutdown still clears the tracer provider"
    );
    assert!(
        super::otel::METER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_none(),
        "shutdown still clears the meter provider"
    );
}

#[test]
#[serial_test::serial(otel)]
fn extract_returns_empty_context_without_propagator() {
    use opentelemetry::trace::TraceContextExt;
    let mut h = http::HeaderMap::new();
    h.insert("traceparent", "00-..".parse().unwrap());
    let cx = extract(&h);
    // No propagator → no active span extracted.
    assert!(!cx.span().span_context().is_valid());
}
