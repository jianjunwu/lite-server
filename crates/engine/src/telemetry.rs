//! Full OpenTelemetry distributed tracing.
//!
//! **Rust-only**: tracing stops at the Rust boundary. traceparent/tracestate/
//! baggage pass through the existing `RequestMeta.headers` map to the Python
//! worker (the worker reads headers to correlate trace_id but creates no span);
//! proto is unchanged.
//!
//! **Two-level opt-in**: (1) the cargo `telemetry` feature gates the
//! SDK/exporter/layer at compile time; (2) runtime `telemetry.enabled` (default
//! false, zero cost). With both off, [`extract`]/[`inject`] use the global no-op
//! propagator (empty Context / no headers written), byte-for-byte identical to
//! running without OTel.
//!
//! **Single-extraction invariant**: HTTP [`extract`] (outermost observability) /
//! gRPC `extract_grpc` (interceptor) each extract the OTel parent context once;
//! HTTP stashes it in the `OtelParentContext` extension for
//! `context_middleware` to read `trace_cx`; no second extraction.
//!
//! **Inbound baggage scrubbing**: inbound baggage is untrusted — the extract
//! exit applies `telemetry.baggage_allowlist` (default empty = deny all; the
//! default topology does not forward baggage) plus per-entry byte and total
//! entry limits; baggage outside the allowlist never enters the Context and is
//! never injected into the worker.
//!
//! **Rust→worker injection**: [`inject`] writes the current span's trace context
//! into the `headers` map at every `RequestMeta` construction point (the worker
//! parents on the server/step span).
//!
//! **Ensemble continuity**: `ensemble::execute_step` creates a child span and
//! [`inject`]s the sub-step headers so the trace does not break.
//!
//! **Teardown flush**: a serve() ends by [`flush`]ing (after HTTP/gRPC drain)
//! without shutting the providers down, because an in-process re-serve reuses
//! the subscriber and its OTel layer. [`shutdown`] is reserved for process
//! exit and tests. Both wrap `force_flush` in `spawn_blocking` with a timeout —
//! avoiding the BSP+Tokio Drop deadlock (opentelemetry-rust #2715) and never
//! stalling teardown.

pub mod genai_attrs;
pub use genai_attrs::trace_id_str;

use crate::config::TelemetryConfig;
// Re-exported so transport adapters can name `extract_*` return types without
// a direct opentelemetry dependency.
use once_cell::sync::OnceCell;
use opentelemetry::metrics::{Counter, Histogram};
pub use opentelemetry::Context;
use std::collections::HashMap;

/// A boxed `tracing` subscriber layer keyed to `Registry`, so `logging::init` can
/// attach the OTel layer conditionally without naming the layer's generic tracer
/// type (which is cfg-gated out of existence when the feature is off).
pub type BoxedLayer =
    Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync + 'static>;

// ===========================================================================
// Always-available extract / inject (opentelemetry core + global propagator).
// No-op when the `telemetry` feature is off OR `enabled=false`: the default
// global propagator injects/extracts nothing.
// ===========================================================================

/// W3C traceparent/tracestate/baggage carrier adapter over an HTTP `HeaderMap`.
struct HeaderExtractor<'a>(&'a http::HeaderMap);

impl<'a> opentelemetry::propagation::Extractor for HeaderExtractor<'a> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }
    // The installed propagators (W3C tracecontext + baggage) read fixed keys via
    // `get`; they never enumerate, so the default `keys()` discovery surface is
    // unused. Returning the header names keeps the contract honest for HTTP.
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}

/// Carrier adapter over a caller-supplied key lookup, used by the gRPC
/// adapter and by tests.
struct ClosureExtractor<'a, 'b, F: Fn(&str) -> Option<&'a str>>(&'b F);

impl<'a, 'b, F: Fn(&str) -> Option<&'a str>> opentelemetry::propagation::Extractor
    for ClosureExtractor<'a, 'b, F>
{
    fn get(&self, key: &str) -> Option<&str> {
        (self.0)(key)
    }
    // The installed propagators read fixed keys via `get`; discovery is unused.
    fn keys(&self) -> Vec<&str> {
        Vec::new()
    }
}

/// Carrier adapter over a `RequestMeta.headers` map (Rust→worker injection).
/// Used only by the feature-gated `inject` (no-op when the feature is off).
#[cfg(feature = "telemetry")]
struct HeadersInjector<'a>(&'a mut HashMap<String, String>);

#[cfg(feature = "telemetry")]
impl<'a> opentelemetry::propagation::Injector for HeadersInjector<'a> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_string(), value);
    }
}

/// Extract the inbound OTel parent context from HTTP headers.
/// Returns an empty `Context` when no propagator is configured (telemetry off).
/// Inbound baggage is scrubbed per the installed `BaggagePolicy`.
pub fn extract(headers: &http::HeaderMap) -> Context {
    let cx =
        opentelemetry::global::get_text_map_propagator(|p| p.extract(&HeaderExtractor(headers)));
    scrub_baggage_with(cx, baggage_policy())
}

/// Extract the inbound OTel parent context through a caller-provided header
/// lookup. Transport adapters pass their native metadata map.
/// Inbound baggage is scrubbed per the installed `BaggagePolicy`.
pub fn extract_with<'a>(get: impl Fn(&str) -> Option<&'a str>) -> Context {
    let cx = opentelemetry::global::get_text_map_propagator(|p| {
        let extractor = ClosureExtractor(&get);
        p.extract(&extractor)
    });
    scrub_baggage_with(cx, baggage_policy())
}

// ===========================================================================
// Inbound baggage scrubbing: inbound baggage is untrusted — key allowlist +
// per-entry byte limit + total entry limit. Deny-all by default (the default
// topology does not forward baggage to the worker); the policy is installed by
// `otel::init` (feature on and enabled=true) from `telemetry.baggage_*`, with
// the same lifetime as the propagator.
// ===========================================================================

/// Inbound baggage scrubbing policy (see above).
#[derive(Debug, Clone)]
struct BaggagePolicy {
    /// Key allowlist (exact match); empty = deny all.
    allowlist: Vec<String>,
    /// Maximum entries kept (allowlist hits are truncated in order).
    max_entries: usize,
    /// Per-entry (key+value) byte limit; oversize entries are dropped.
    max_entry_bytes: usize,
}

impl Default for BaggagePolicy {
    /// Fallback when no policy is installed: deny-all.
    fn default() -> Self {
        Self {
            allowlist: Vec::new(),
            max_entries: 16,
            max_entry_bytes: 128,
        }
    }
}

static BAGGAGE_POLICY: once_cell::sync::OnceCell<BaggagePolicy> = once_cell::sync::OnceCell::new();

/// Current policy reference: the installed one when init ran, otherwise
/// deny-all (feature off / direct unit tests).
fn baggage_policy() -> &'static BaggagePolicy {
    BAGGAGE_POLICY.get_or_init(BaggagePolicy::default)
}

/// Scrub baggage inside a Context according to the policy (pure function, unit-
/// testable without an SDK propagator). Keeps only allowlisted entries,
/// truncates the count in order, drops oversize entries; empty baggage returns
/// fast.
fn scrub_baggage_with(cx: Context, policy: &BaggagePolicy) -> Context {
    use opentelemetry::baggage::BaggageExt;
    let bag = cx.baggage();
    if bag.is_empty() {
        return cx;
    }
    let mut kept = opentelemetry::baggage::Baggage::default();
    for (key, (value, _meta)) in bag.iter() {
        if kept.len() >= policy.max_entries {
            break;
        }
        if !policy.allowlist.iter().any(|k| k == key.as_str()) {
            continue;
        }
        if key.as_str().len() + value.as_str().len() > policy.max_entry_bytes {
            continue;
        }
        kept.insert(key.clone(), value.clone());
    }
    cx.with_baggage(kept)
}

/// Inject the **current** trace context into `RequestMeta.headers` so the Python
/// worker can correlate (it reads `traceparent`, creates no span). Overwrites
/// any client-supplied propagation headers with the active server/step span, giving
/// the worker the correct parent. No-op when telemetry is off (no propagator).
///
/// Reconciliation fix (e2e evidence): prefer the **current tracing span's**
/// OTel context — the instrumented inference span in production; only when it
/// is invalid fall back to the thread-attached `Context::current()` (unit
/// tests/special cases). The old implementation used only the latter, while
/// production never attaches → injection silently did nothing (HTTP only
/// "happened to be right" because the raw headers passed through).
#[cfg(not(feature = "telemetry"))]
pub fn inject(_headers: &mut HashMap<String, String>) {}

#[cfg(feature = "telemetry")]
pub fn inject(headers: &mut HashMap<String, String>) {
    use opentelemetry::trace::TraceContextExt;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    let span_cx = tracing::Span::current().context();
    let cx = if span_cx.span().span_context().is_valid() {
        span_cx
    } else {
        Context::current()
    };
    opentelemetry::global::get_text_map_propagator(|p| {
        p.inject_context(&cx, &mut HeadersInjector(headers));
    });
}

/// OTel metrics SDK: record a request-duration observation on the OTel
/// histogram (status-family attribute). Recorded within the request's span path
/// so that — once the SDK populates exemplar reservoirs — the data point carries a
/// trace_id (metrics→trace jump). Overlay on the prometheus pipeline; no-op when
/// telemetry is off (the global meter is a no-op).
static REQUEST_DURATION: OnceCell<Histogram<f64>> = OnceCell::new();

pub fn record_request_duration(status_family: &str, seconds: f64) {
    use opentelemetry::KeyValue;
    let histogram = REQUEST_DURATION.get_or_init(|| {
        opentelemetry::global::meter("lite-server")
            .f64_histogram("liteserver.request.duration")
            .with_unit("s")
            .build()
    });
    histogram.record(
        seconds,
        &[KeyValue::new("status", status_family.to_string())],
    );
}

/// Link a handler `info_span!` to the extracted OTel parent context (so the
/// server-side span is a child of the inbound trace). No-op stub when the
/// `telemetry` feature is off (the span stays a plain tracing span).
#[cfg(not(feature = "telemetry"))]
pub fn link_parent(_span: &tracing::Span, _parent: &Context) {}

#[cfg(feature = "telemetry")]
pub fn link_parent(span: &tracing::Span, parent: &Context) {
    use opentelemetry::trace::TraceContextExt;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    span.set_parent(parent.clone());
    // When the OTel layer is active, record trace_id/span_id as span fields so
    // plain-text fmt logs within the span scope pick them up automatically. When
    // tracing is off or the span is unsampled, span_context is invalid, so skip
    // (fields stay Empty).
    let cx = span.context();
    let otel_span = cx.span();
    let sc = otel_span.span_context();
    if sc.is_valid() {
        span.record("trace_id", sc.trace_id().to_string().as_str());
        span.record("span_id", sc.span_id().to_string().as_str());
    }
}

// ===========================================================================
// init / shutdown — feature-gated. When the feature is off, init returns None
// and shutdown is a no-op, so the call sites compile unchanged.
// ===========================================================================

#[cfg(not(feature = "telemetry"))]
pub fn init(_cfg: &TelemetryConfig) -> Option<BoxedLayer> {
    None
}

#[cfg(not(feature = "telemetry"))]
pub async fn shutdown() {}

#[cfg(not(feature = "telemetry"))]
pub async fn flush() {}

#[cfg(feature = "telemetry")]
mod otel {
    //! Concrete OTel SDK wiring (cfg-gated). Kept in a submodule so the
    //! always-available extract/inject API above compiles without the SDK.

    use super::*;
    use crate::config::TelemetryProtocol;
    use opentelemetry::KeyValue;
    use opentelemetry_sdk::trace::{
        BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider,
    };
    use opentelemetry_sdk::Resource;
    use std::time::Duration;

    /// Held in a static so [`super::shutdown`] can force_flush + shutdown without
    /// threading the provider through every call site.
    ///
    /// The provider lives in RwLock<Option<>>, NOT OnceCell. A
    /// serve/stop/serve cycle must install a FRESH provider after the old
    /// one was shut down — the OnceCell swallowed the second `set` (error
    /// discarded with `let _ =`), leaving the just-built provider to die in
    /// Drop while every span of the second server run went into the dead
    /// one: total silent telemetry loss after any restart.
    pub(super) static TRACER_PROVIDER: std::sync::RwLock<Option<SdkTracerProvider>> =
        std::sync::RwLock::new(None);

    /// The OTel metrics SDK handle is held for force_flush/shutdown at graceful stop.
    pub(super) static METER_PROVIDER: std::sync::RwLock<
        Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
    > = std::sync::RwLock::new(None);

    /// Process-lifetime runtime for OTLP exporter plumbing.
    ///
    /// The OTLP/tower stack binds its connection work to the ambient tokio
    /// runtime when an exporter is built. A provider installed by one serve()
    /// is reused by the next in-process serve(), so building it on that
    /// serve's runtime would leave the reused provider exporting through a
    /// dropped reactor. Build exporters on this dedicated runtime instead; it
    /// lives for the whole process.
    #[allow(clippy::expect_used)]
    fn exporter_runtime() -> &'static tokio::runtime::Runtime {
        static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        RT.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .thread_name("otel-exporter")
                .build()
                .expect("failed to build the OTel exporter runtime")
        })
    }

    /// OTLP auth metadata built once from `telemetry.otlp_headers`.
    fn build_metadata(cfg: &TelemetryConfig) -> tonic::metadata::MetadataMap {
        let mut metadata = tonic::metadata::MetadataMap::new();
        for (k, v) in &cfg.otlp_headers {
            if let (Ok(name), Ok(val)) = (
                tonic::metadata::MetadataKey::from_bytes(k.as_bytes()),
                v.parse::<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>(),
            ) {
                metadata.append(name, val);
            }
        }
        metadata
    }

    /// Build the OTel `Resource` (service.name + version + config attrs + the
    /// `OTEL_RESOURCE_ATTRIBUTES` env, which `Resource::builder` merges).
    fn build_resource(cfg: &TelemetryConfig) -> Resource {
        let mut builder = Resource::builder().with_service_name(cfg.service_name.clone());
        builder = builder.with_attribute(KeyValue::new(
            "service.version",
            env!("CARGO_PKG_VERSION").to_string(),
        ));
        for (k, v) in &cfg.resource_attributes {
            builder = builder.with_attribute(KeyValue::new(k.clone(), v.clone()));
        }
        builder.build()
    }

    /// Independent sampling per endpoint class: high-frequency health/admin
    /// probe spans use `health_admin_sample_ratio` (default 0, preventing probes
    /// from burning the collector quota), other endpoints use `sample_ratio`.
    /// Routing is by the `endpoint.class` attribute set at span creation (HTTP
    /// `http.server` spans stamp it by path; no attribute → default ratio — gRPC
    /// handler spans are all inference-class and do not stamp). Root decisions
    /// delegate to `TraceIdRatioBased`; the outer `ParentBased` preserves the
    /// parent sampling bit.
    #[derive(Debug, Clone)]
    pub(super) struct PerClassSampler {
        pub(super) default_ratio: f64,
        pub(super) health_admin_ratio: f64,
    }

    impl opentelemetry_sdk::trace::ShouldSample for PerClassSampler {
        fn should_sample(
            &self,
            parent_context: Option<&Context>,
            trace_id: opentelemetry::trace::TraceId,
            name: &str,
            span_kind: &opentelemetry::trace::SpanKind,
            attributes: &[KeyValue],
            links: &[opentelemetry::trace::Link],
        ) -> opentelemetry::trace::SamplingResult {
            let ratio = match attributes
                .iter()
                .find(|kv| kv.key.as_str() == "endpoint.class")
            {
                Some(kv) if matches!(&*kv.value.as_str(), "health" | "admin") => {
                    self.health_admin_ratio
                }
                _ => self.default_ratio,
            };
            opentelemetry_sdk::trace::Sampler::TraceIdRatioBased(ratio).should_sample(
                parent_context,
                trace_id,
                name,
                span_kind,
                attributes,
                links,
            )
        }
    }

    /// Decorates the OTLP exporter to bridge dropped-span and export-failure
    /// counts to /metrics: a success counts `exported` by batch size, a failure
    /// counts failures. Dropped spans from a full BSP queue are not directly
    /// observable, so `ended − exported` approximates them. The inner exporter
    /// is generic so tests can inject a fake.
    #[derive(Debug)]
    pub struct CountingExporter<E> {
        pub inner: E,
    }

    impl<E: opentelemetry_sdk::trace::SpanExporter> opentelemetry_sdk::trace::SpanExporter
        for CountingExporter<E>
    {
        fn export(
            &self,
            batch: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> impl std::future::Future<Output = opentelemetry_sdk::error::OTelSdkResult> + Send
        {
            let n = batch.len() as u64;
            let fut = self.inner.export(batch);
            async move {
                let result = fut.await;
                match &result {
                    Ok(()) => crate::metrics::prometheus::OTEL_SPANS_EXPORTED_TOTAL.inc_by(n),
                    Err(_) => crate::metrics::prometheus::OTEL_EXPORT_FAILURES_TOTAL.inc(),
                }
                result
            }
        }

        fn shutdown(&mut self) -> opentelemetry_sdk::error::OTelSdkResult {
            self.inner.shutdown()
        }

        fn set_resource(&mut self, resource: &Resource) {
            self.inner.set_resource(resource);
        }
    }

    /// Paired processor decorator: on_end counts spans_ended (total entering
    /// the export pipeline).
    #[derive(Debug)]
    pub struct CountingProcessor<P> {
        pub inner: P,
    }

    impl<P: opentelemetry_sdk::trace::SpanProcessor> opentelemetry_sdk::trace::SpanProcessor
        for CountingProcessor<P>
    {
        fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &Context) {
            self.inner.on_start(span, cx);
        }
        fn on_end(&self, span: opentelemetry_sdk::trace::SpanData) {
            crate::metrics::prometheus::OTEL_SPANS_ENDED_TOTAL.inc();
            self.inner.on_end(span);
        }
        fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
            self.inner.force_flush()
        }
        fn shutdown_with_timeout(
            &self,
            timeout: Duration,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            self.inner.shutdown_with_timeout(timeout)
        }
        fn shutdown(&self) -> opentelemetry_sdk::error::OTelSdkResult {
            self.inner.shutdown()
        }
    }

    pub fn init(cfg: &TelemetryConfig) -> Option<BoxedLayer> {
        if !cfg.enabled {
            return None;
        }
        if cfg.protocol == TelemetryProtocol::Http {
            // OTLP/HTTP exporter is not wired this period (tonic 0.13 unified, gRPC
            // is the supported path). Fail loud at startup rather than silently.
            tracing::warn!(
                "telemetry.protocol=http is not implemented; set protocol: grpc (default)"
            );
            return None;
        }

        // Build both exporters inside the OTel runtime so their connection
        // work is not bound to a serve() runtime that a later restart drops.
        let _exporter_runtime = exporter_runtime().enter();

        let resource = build_resource(cfg);

        // ---- traces: OTLP/gRPC exporter → BatchSpanProcessor (dedicated thread) ----
        // opentelemetry_sdk 0.30: BatchSpanProcessor runs on its own dedicated
        // thread (no user-runtime param), so building the provider needs no tokio
        // context — and the BSP is decoupled from our runtime (no #2715 deadlock).
        use opentelemetry_otlp::{WithExportConfig, WithTonicConfig};
        let exporter = match opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_endpoint(&cfg.otlp_endpoint)
            .with_protocol(opentelemetry_otlp::Protocol::Grpc)
            .with_metadata(build_metadata(cfg))
            .build()
        {
            Ok(e) => e,
            Err(e) => {
                tracing::error!("telemetry: failed to build OTLP span exporter: {e}");
                return None;
            }
        };

        let batch_config = BatchConfigBuilder::default()
            .with_max_queue_size(cfg.max_queue_size)
            .with_scheduled_delay(Duration::from_millis(cfg.export_interval_millis))
            .build();
        let bsp = BatchSpanProcessor::builder(CountingExporter { inner: exporter })
            .with_batch_config(batch_config)
            .build();

        // ParentBased(root=PerClassSampler): honour the inbound sampling bit;
        // root spans route by endpoint.class — health/admin use
        // health_admin_sample_ratio (default 0, so probes do not burn the
        // collector quota), everything else uses sample_ratio.
        let sampler = Sampler::ParentBased(Box::new(PerClassSampler {
            default_ratio: cfg.sample_ratio,
            health_admin_ratio: cfg.health_admin_sample_ratio,
        }));

        let provider = SdkTracerProvider::builder()
            .with_span_processor(CountingProcessor { inner: bsp })
            .with_sampler(sampler)
            .with_resource(resource.clone())
            .build();

        use opentelemetry::trace::TracerProvider;
        let tracer = provider.tracer("lite-server");
        *TRACER_PROVIDER.write().unwrap_or_else(|e| e.into_inner()) = Some(provider);

        // ---- global propagator: W3C tracecontext + baggage ----
        use opentelemetry::propagation::TextMapCompositePropagator;
        use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
        let propagator = TextMapCompositePropagator::new(vec![
            Box::new(TraceContextPropagator::new()),
            Box::new(BaggagePropagator::new()),
        ]);
        opentelemetry::global::set_text_map_propagator(propagator);

        // Install the inbound baggage scrubbing policy with the propagator's
        // lifetime. A failed set (already initialized) is harmless — the policy
        // is idempotent and a test process may have pinned the default already.
        let _ = super::BAGGAGE_POLICY.set(super::BaggagePolicy {
            allowlist: cfg.baggage_allowlist.clone(),
            max_entries: cfg.baggage_max_entries,
            max_entry_bytes: cfg.baggage_max_entry_bytes,
        });

        let layer = tracing_opentelemetry::layer().with_tracer(tracer);

        // ---- OTel metrics SDK (overlay) — exemplar-ready plumbing ----
        // OTLP/gRPC MetricExporter → PeriodicReader (own thread) → MeterProvider.
        // The request-duration histogram is recorded within the active span (see
        // [`super::record_request_duration`]), which is the exemplar capture point.
        // NOTE: opentelemetry_sdk 0.30.0 stubs exemplar reservoirs (`exemplars: vec![]`);
        // real exemplar emission needs an SDK upgrade (tracked follow-up).
        if cfg.metrics_enabled {
            match opentelemetry_otlp::MetricExporter::builder()
                .with_tonic()
                .with_endpoint(&cfg.otlp_endpoint)
                .with_protocol(opentelemetry_otlp::Protocol::Grpc)
                .with_metadata(build_metadata(cfg))
                .build()
            {
                Ok(metric_exporter) => {
                    let reader =
                        opentelemetry_sdk::metrics::PeriodicReader::builder(metric_exporter)
                            .with_interval(Duration::from_millis(cfg.export_interval_millis))
                            .build();
                    let meter_provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
                        .with_reader(reader)
                        .with_resource(resource.clone())
                        .build();
                    opentelemetry::global::set_meter_provider(meter_provider.clone());
                    *METER_PROVIDER.write().unwrap_or_else(|e| e.into_inner()) =
                        Some(meter_provider);
                    if cfg.exemplars_enabled {
                        tracing::info!(
                            "telemetry: exemplars requested — opentelemetry_sdk 0.30 stubs \
                             exemplar reservoirs; upgrade the SDK to emit trace-linked exemplars"
                        );
                    }
                }
                Err(e) => {
                    tracing::error!("telemetry: failed to build OTLP metric exporter: {e}");
                }
            }
        }

        Some(Box::new(layer))
    }

    pub async fn shutdown() {
        // force_flush + shutdown on a blocking thread, capped by a timeout. The
        // provider is held in a static; clone (Arc-backed) so the closure is 'static.
        // spawn_blocking avoids occupying a runtime worker while the BSP drains, and
        // the timeout bounds the graceful-shutdown window.
        // Take the provider OUT — the slot must be empty so a later
        // re-init installs a fresh one (OnceCell semantics kept the corpse).
        let tracer_provider = TRACER_PROVIDER
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(provider) = tracer_provider.clone() {
            let flush = tokio::task::spawn_blocking(move || {
                let _ = provider.force_flush();
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), flush).await;
        }
        // Final shutdown releases the exporter; also bounded.
        if let Some(provider) = tracer_provider {
            let stop = tokio::task::spawn_blocking(move || {
                let _ = provider.shutdown();
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), stop).await;
        }
        // Flush + shut down the OTel metrics provider (own-thread reader).
        let meter_provider = METER_PROVIDER
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(provider) = meter_provider {
            let stop = tokio::task::spawn_blocking(move || {
                let _ = provider.force_flush();
                let _ = provider.shutdown();
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), stop).await;
        }
    }

    /// Force an export pass without tearing the providers down.
    ///
    /// A serve() in a process that may serve again must not call
    /// [`shutdown`]: the subscriber installed by the first serve keeps its OTel
    /// layer bound to the installed provider's tracer, so taking the provider
    /// out would leave that layer writing into a shut-down tracer. Flushing
    /// exports buffered spans/metrics and leaves the provider installed; the
    /// bound (5s, mirroring shutdown) keeps an unreachable collector from
    /// stalling the teardown window. [`shutdown`] remains for process exit and
    /// tests.
    pub async fn flush() {
        let tracer_provider = TRACER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(provider) = tracer_provider {
            let flush = tokio::task::spawn_blocking(move || {
                let _ = provider.force_flush();
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), flush).await;
        }
        let meter_provider = METER_PROVIDER
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(provider) = meter_provider {
            let flush = tokio::task::spawn_blocking(move || {
                let _ = provider.force_flush();
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), flush).await;
        }
    }
}

#[cfg(feature = "telemetry")]
pub use otel::{flush, init, shutdown};

#[cfg(all(test, feature = "telemetry"))]
pub(crate) mod test_support {
    //! Test-only restoration of the process-global OTel propagator and meter
    //! provider. Production `init`/`shutdown` intentionally leave the global
    //! handles installed; unit tests that install them must restore the prior
    //! state so parallel no-op-propagator tests stay isolated.
    use opentelemetry::metrics::{Meter, MeterProvider};
    use opentelemetry::trace::noop::NoopTextMapPropagator;
    use std::sync::Arc;

    struct SharedMeterProvider(Arc<dyn MeterProvider + Send + Sync>);

    impl MeterProvider for SharedMeterProvider {
        fn meter_with_scope(&self, scope: opentelemetry::InstrumentationScope) -> Meter {
            self.0.meter_with_scope(scope)
        }
    }

    pub(crate) struct OtelGlobalsGuard {
        previous_meter: Arc<dyn MeterProvider + Send + Sync>,
    }

    impl OtelGlobalsGuard {
        pub(crate) fn capture() -> Self {
            let previous_meter = opentelemetry::global::meter_provider();
            Self { previous_meter }
        }
    }

    #[cfg(feature = "telemetry")]
    fn clear_slot<T>(slot: &std::sync::RwLock<Option<T>>) {
        *slot.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    impl Drop for OtelGlobalsGuard {
        fn drop(&mut self) {
            opentelemetry::global::set_text_map_propagator(NoopTextMapPropagator::new());
            opentelemetry::global::set_meter_provider(SharedMeterProvider(
                self.previous_meter.clone(),
            ));
            #[cfg(feature = "telemetry")]
            {
                clear_slot(&super::otel::TRACER_PROVIDER);
                clear_slot(&super::otel::METER_PROVIDER);
            }
        }
    }
}

/// OTel streaming mirror recording — no-op safe (without an SDK or with
/// telemetry off, the global meter is a no-op, so calls cost nothing). Same
/// pattern as record_request_duration.
static STREAM_TTFT: OnceCell<Histogram<f64>> = OnceCell::new();
static STREAM_TBT: OnceCell<Histogram<f64>> = OnceCell::new();
static STREAM_DURATION: OnceCell<Histogram<f64>> = OnceCell::new();
static STREAM_CHUNKS: OnceCell<Counter<u64>> = OnceCell::new();

pub fn record_stream_ttft(protocol: &str, seconds: f64) {
    use opentelemetry::KeyValue;
    let histogram = STREAM_TTFT.get_or_init(|| {
        opentelemetry::global::meter("lite-server")
            .f64_histogram("liteserver.stream.ttft")
            .with_unit("s")
            .build()
    });
    histogram.record(seconds, &[KeyValue::new("protocol", protocol.to_string())]);
}

pub fn record_stream_tbt(protocol: &str, seconds: f64) {
    use opentelemetry::KeyValue;
    let histogram = STREAM_TBT.get_or_init(|| {
        opentelemetry::global::meter("lite-server")
            .f64_histogram("liteserver.stream.tbt")
            .with_unit("s")
            .build()
    });
    histogram.record(seconds, &[KeyValue::new("protocol", protocol.to_string())]);
}

/// stream_kind is the closed 6-value enum for streams (matching the Prometheus side).
pub fn record_stream_duration(stream_kind: &str, seconds: f64) {
    use opentelemetry::KeyValue;
    let histogram = STREAM_DURATION.get_or_init(|| {
        opentelemetry::global::meter("lite-server")
            .f64_histogram("liteserver.stream.duration")
            .with_unit("s")
            .build()
    });
    histogram.record(
        seconds,
        &[KeyValue::new("stream_kind", stream_kind.to_string())],
    );
}

pub fn record_stream_chunks(protocol: &str, count: u64) {
    use opentelemetry::KeyValue;
    let counter = STREAM_CHUNKS.get_or_init(|| {
        opentelemetry::global::meter("lite-server")
            .u64_counter("liteserver.stream.chunks")
            .build()
    });
    counter.add(count, &[KeyValue::new("protocol", protocol.to_string())]);
}

#[cfg(test)]
mod tests {
    use super::*;

    // ===== OTel streaming mirror no-op safety =====

    /// Without an SDK or with telemetry off, the global meter is a no-op — the
    /// four mirror recording calls neither panic nor cause side effects.
    #[test]
    fn record_stream_metrics_noop_safe() {
        record_stream_ttft("sse", 0.05);
        record_stream_tbt("sse", 0.01);
        record_stream_duration("sse", 1.5);
        record_stream_chunks("sse", 3);
    }

    // ===== inject / extract: always-available, no-op without a propagator =====

    #[test]
    #[serial_test::serial(otel)]
    fn inject_is_noop_without_propagator() {
        // No global propagator set in default tests → inject writes nothing.
        let mut headers = HashMap::from([("x-keep".to_string(), "v".to_string())]);
        inject(&mut headers);
        assert_eq!(headers.get("traceparent"), None);
        assert_eq!(headers.get("x-keep"), Some(&"v".to_string()));
    }

    // ===== Inbound baggage scrubbing (scrub_baggage_with pure function) =====

    fn cx_with_baggage(items: &[(&str, &str)]) -> Context {
        use opentelemetry::baggage::{Baggage, BaggageExt};
        let mut bag = Baggage::default();
        for (k, v) in items {
            bag.insert(k.to_string(), v.to_string());
        }
        Context::current_with_baggage(bag)
    }

    fn baggage_keys(cx: &Context) -> Vec<String> {
        use opentelemetry::baggage::BaggageExt;
        cx.baggage().iter().map(|(k, _)| k.to_string()).collect()
    }

    #[test]
    fn scrub_default_policy_denies_all() {
        // The default policy (empty allowlist) denies all — the default
        // topology does not forward.
        let cx = cx_with_baggage(&[("tenant", "acme"), ("user_id", "u1")]);
        assert!(baggage_keys(&scrub_baggage_with(cx, &BaggagePolicy::default())).is_empty());
    }

    #[test]
    fn scrub_allowlist_keeps_only_listed_keys() {
        let policy = BaggagePolicy {
            allowlist: vec!["tenant".to_string()],
            ..Default::default()
        };
        let cx = cx_with_baggage(&[("tenant", "acme"), ("internal", "top-secret")]);
        assert_eq!(baggage_keys(&scrub_baggage_with(cx, &policy)), ["tenant"]);
    }

    #[test]
    fn scrub_caps_kept_entries() {
        let policy = BaggagePolicy {
            allowlist: vec!["a".to_string(), "b".to_string(), "c".to_string()],
            max_entries: 2,
            ..Default::default()
        };
        let cx = cx_with_baggage(&[("a", "1"), ("b", "2"), ("c", "3")]);
        assert_eq!(baggage_keys(&scrub_baggage_with(cx, &policy)).len(), 2);
    }

    #[test]
    fn scrub_drops_oversized_entries() {
        let policy = BaggagePolicy {
            allowlist: vec!["a".to_string(), "b".to_string()],
            max_entry_bytes: 4, // key+value ≤ 4
            ..Default::default()
        };
        let cx = cx_with_baggage(&[("a", "toolongvalue"), ("b", "xy")]);
        assert_eq!(baggage_keys(&scrub_baggage_with(cx, &policy)), ["b"]);
    }

    // ===== PerClassSampler: independent health/admin sampling =====

    #[cfg(feature = "telemetry")]
    fn sample_decision(
        sampler: &super::otel::PerClassSampler,
        attrs: &[opentelemetry::KeyValue],
    ) -> opentelemetry::trace::SamplingDecision {
        use opentelemetry_sdk::trace::ShouldSample;
        sampler
            .should_sample(
                None,
                opentelemetry::trace::TraceId::from_bytes([42u8; 16]),
                "span",
                &opentelemetry::trace::SpanKind::Server,
                attrs,
                &[],
            )
            .decision
    }

    #[cfg(feature = "telemetry")]
    #[test]
    fn health_admin_spans_use_independent_ratio() {
        // default=1.0 (sample all) + health_admin=0.0 → drop health/admin,
        // sample the rest.
        let sampler = super::otel::PerClassSampler {
            default_ratio: 1.0,
            health_admin_ratio: 0.0,
        };
        use opentelemetry::trace::SamplingDecision::*;
        let class = |c: &str| {
            vec![opentelemetry::KeyValue::new(
                "endpoint.class",
                c.to_string(),
            )]
        };
        assert_eq!(sample_decision(&sampler, &class("health")), Drop);
        assert_eq!(sample_decision(&sampler, &class("admin")), Drop);
        assert_eq!(
            sample_decision(&sampler, &class("inference")),
            RecordAndSample
        );
        // No endpoint.class attribute → default ratio.
        assert_eq!(sample_decision(&sampler, &[]), RecordAndSample);
    }

    #[cfg(feature = "telemetry")]
    #[test]
    fn health_admin_ratio_is_independent_of_default_ratio() {
        // Reverse: default=0.0 + health_admin=1.0 → sample health, drop inference.
        let sampler = super::otel::PerClassSampler {
            default_ratio: 0.0,
            health_admin_ratio: 1.0,
        };
        use opentelemetry::trace::SamplingDecision::*;
        let class = |c: &str| {
            vec![opentelemetry::KeyValue::new(
                "endpoint.class",
                c.to_string(),
            )]
        };
        assert_eq!(sample_decision(&sampler, &class("health")), RecordAndSample);
        assert_eq!(sample_decision(&sampler, &class("inference")), Drop);
    }

    /// A serve/stop/serve cycle must be able to
    /// install a FRESH provider. With the old OnceCell storage, shutdown()
    /// left the dead provider in the slot and the second init's `set` was
    /// silently discarded — the entire second server run exported nothing.
    #[cfg(feature = "telemetry")]
    #[tokio::test]
    #[serial_test::serial(otel)]
    async fn reinit_after_shutdown_installs_a_fresh_provider() {
        let _otel = test_support::OtelGlobalsGuard::capture();
        let cfg = crate::config::TelemetryConfig {
            enabled: true,
            // Never actually dialed: the exporter builds lazily; spans just
            // fail to export in the background.
            otlp_endpoint: "http://127.0.0.1:1".to_string(),
            metrics_enabled: true,
            ..Default::default()
        };
        let _layer1 = super::otel::init(&cfg);
        assert!(
            super::otel::TRACER_PROVIDER
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_some(),
            "first init installs the tracer provider"
        );
        super::otel::shutdown().await;
        assert!(
            super::otel::TRACER_PROVIDER
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_none(),
            "shutdown must TAKE the provider out — a corpse in the slot is \
             what silently kills the second server run's telemetry"
        );
        assert!(
            super::otel::METER_PROVIDER
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_none(),
            "same for the meter provider"
        );
        let _layer2 = super::otel::init(&cfg);
        assert!(
            super::otel::TRACER_PROVIDER
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_some(),
            "the second init installs a FRESH provider"
        );
        // Leave no live provider behind for other tests.
        super::otel::shutdown().await;
    }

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

    #[test]
    #[serial_test::serial(otel)]
    fn extract_with_returns_empty_context_without_propagator() {
        use opentelemetry::trace::TraceContextExt;
        let cx = extract_with(|_| None);
        assert!(!cx.span().span_context().is_valid());
    }

    #[cfg(feature = "telemetry")]
    fn install_w3c_propagator() {
        use opentelemetry::propagation::TextMapCompositePropagator;
        use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
        opentelemetry::global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
            Box::new(TraceContextPropagator::new()),
            Box::new(BaggagePropagator::new()),
        ]));
    }

    /// When the W3C tracecontext propagator IS installed (feature on + enabled),
    /// inject/extract round-trip a traceparent and the worker headers carry it.
    #[cfg(feature = "telemetry")]
    #[test]
    #[serial_test::serial(otel)]
    fn inject_extract_roundtrip_with_propagator() {
        let _otel = test_support::OtelGlobalsGuard::capture();
        install_w3c_propagator();
        use opentelemetry::trace::{TraceContextExt, Tracer, TracerProvider};

        // Build a real span as the "current" context, inject into headers.
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let tracer = provider.tracer("test");
        let _guard = opentelemetry::Context::current_with_span(tracer.start("root")).attach();

        let mut headers = HashMap::new();
        inject(&mut headers);
        let tp = headers
            .get("traceparent")
            .expect("traceparent injected when propagator installed")
            .clone();
        assert!(tp.starts_with("00-"), "W3C traceparent format, got {tp}");

        // Extract round-trips the same trace id.
        let mut inbound = http::HeaderMap::new();
        inbound.insert("traceparent", tp.parse().unwrap());
        let extracted = extract(&inbound);
        assert!(
            extracted.span().span_context().is_valid(),
            "extracted context carries a valid span"
        );
    }

    /// Inbound baggage is untrusted — after BaggagePropagator extraction it
    /// must pass the allowlist scrub; the default policy (empty allowlist)
    /// denies all, so no entry may enter the Context.
    #[cfg(feature = "telemetry")]
    #[test]
    #[serial_test::serial(otel)]
    fn inbound_baggage_is_not_allowlisted() {
        let _otel = test_support::OtelGlobalsGuard::capture();
        install_w3c_propagator();
        use opentelemetry::baggage::BaggageExt;

        let mut inbound = http::HeaderMap::new();
        inbound.insert(
            "baggage",
            "tenant=acme;user_id=u1;internal=top-secret"
                .parse()
                .unwrap(),
        );
        let cx = extract(&inbound);
        let items: Vec<String> = cx.baggage().iter().map(|(k, _)| k.to_string()).collect();
        assert!(
            items.is_empty(),
            "non-allowlisted inbound baggage must be scrubbed (empty allowlist denies all), \
             got {items:?}"
        );
    }

    /// W3C rule: an invalid traceparent (all-zero trace id / bad hex)
    /// MUST be discarded — the request restarts its own trace rather than joining
    /// a bogus one.
    #[cfg(feature = "telemetry")]
    #[test]
    #[serial_test::serial(otel)]
    fn extract_discards_invalid_traceparent() {
        let _otel = test_support::OtelGlobalsGuard::capture();
        install_w3c_propagator();
        use opentelemetry::trace::TraceContextExt;

        // All-zero trace id is the W3C "invalid" sentinel → must not produce a span.
        let mut inbound = http::HeaderMap::new();
        inbound.insert(
            "traceparent",
            "00-00000000000000000000000000000000-3a2c0d6f1f4e8b7a-01"
                .parse()
                .unwrap(),
        );
        let extracted = extract(&inbound);
        assert!(
            !extracted.span().span_context().is_valid(),
            "all-zero trace id must be discarded (no valid span extracted)"
        );
    }
}

#[cfg(all(test, feature = "telemetry"))]
mod otel_health_tests {
    //! Export health counting (CountingExporter/CountingProcessor) + span
    //! trace_id/span_id fields (log correlation).
    use super::otel::{CountingExporter, CountingProcessor};
    use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
    use opentelemetry_sdk::trace::{SpanData, SpanExporter, SpanProcessor};
    use std::sync::{Arc, Mutex};

    #[derive(Debug)]
    struct FakeExporter {
        fail: bool,
    }

    impl SpanExporter for FakeExporter {
        async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
            if self.fail {
                Err(OTelSdkError::InternalFailure(format!(
                    "boom ({})",
                    batch.len()
                )))
            } else {
                Ok(())
            }
        }
    }

    #[derive(Debug)]
    struct NoopProcessor;
    impl SpanProcessor for NoopProcessor {
        fn on_start(
            &self,
            _span: &mut opentelemetry_sdk::trace::Span,
            _cx: &opentelemetry::Context,
        ) {
        }
        fn on_end(&self, _span: SpanData) {}
        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _timeout: std::time::Duration) -> OTelSdkResult {
            Ok(())
        }
    }

    fn fake_span_data(name: &'static str) -> SpanData {
        SpanData {
            span_context: opentelemetry::trace::SpanContext::empty_context(),
            parent_span_id: opentelemetry::trace::SpanId::INVALID,
            span_kind: opentelemetry::trace::SpanKind::Server,
            name: name.into(),
            start_time: std::time::SystemTime::now(),
            end_time: std::time::SystemTime::now(),
            attributes: vec![],
            dropped_attributes_count: 0,
            events: Default::default(),
            links: Default::default(),
            status: opentelemetry::trace::Status::Unset,
            instrumentation_scope: opentelemetry::InstrumentationScope::default(),
        }
    }

    #[tokio::test]
    async fn counting_exporter_counts_success_by_batch_and_failures() {
        let fails0 = crate::metrics::prometheus::OTEL_EXPORT_FAILURES_TOTAL.get();
        let ok0 = crate::metrics::prometheus::OTEL_SPANS_EXPORTED_TOTAL.get();

        let good = CountingExporter {
            inner: FakeExporter { fail: false },
        };
        SpanExporter::export(&good, vec![fake_span_data("a"), fake_span_data("b")])
            .await
            .expect("ok exporter");
        let bad = CountingExporter {
            inner: FakeExporter { fail: true },
        };
        let _ = SpanExporter::export(&bad, vec![fake_span_data("c")]).await;

        assert_eq!(
            crate::metrics::prometheus::OTEL_SPANS_EXPORTED_TOTAL.get(),
            ok0 + 2,
            "successes are counted by batch size"
        );
        assert_eq!(
            crate::metrics::prometheus::OTEL_EXPORT_FAILURES_TOTAL.get(),
            fails0 + 1,
            "failures are counted per batch"
        );
    }

    #[test]
    fn counting_processor_counts_ended_spans() {
        let ended0 = crate::metrics::prometheus::OTEL_SPANS_ENDED_TOTAL.get();
        let p = CountingProcessor {
            inner: NoopProcessor,
        };
        p.on_end(fake_span_data("x"));
        p.on_end(fake_span_data("y"));
        assert_eq!(
            crate::metrics::prometheus::OTEL_SPANS_ENDED_TOTAL.get(),
            ended0 + 2
        );
    }

    /// link_parent records trace_id/span_id on span fields when the OTel layer
    /// is active (fmt logs pick them up automatically).
    #[test]
    fn link_parent_records_trace_ids_when_layer_active() {
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Debug)]
        struct NoopExporter;
        impl SpanExporter for NoopExporter {
            async fn export(&self, _batch: Vec<SpanData>) -> OTelSdkResult {
                Ok(())
            }
        }

        #[derive(Default)]
        struct Rec {
            recorded: Vec<(String, String)>,
        }
        struct RecLayer(Arc<Mutex<Rec>>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RecLayer {
            fn on_record(
                &self,
                _span: &tracing::span::Id,
                values: &tracing::span::Record<'_>,
                _ctx: tracing_subscriber::layer::Context<'_, S>,
            ) {
                struct V<'a>(&'a mut Vec<(String, String)>);
                impl tracing::field::Visit for V<'_> {
                    fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                        self.0.push((f.name().to_string(), format!("{v:?}")));
                    }
                    fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
                        self.0.push((f.name().to_string(), v.to_string()));
                    }
                }
                let mut v = V(&mut self.0.lock().unwrap().recorded);
                values.record(&mut v);
            }
        }

        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(NoopExporter)
            .build();
        use opentelemetry::trace::TracerProvider;
        let tracer = provider.tracer("test");
        let rec: Arc<Mutex<Rec>> = Default::default();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(tracer))
                .with(RecLayer(rec.clone())),
        );
        testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            tracing::callsite::rebuild_interest_cache();
            let span = tracing::info_span!(
                "a5_test_span",
                trace_id = tracing::field::Empty,
                span_id = tracing::field::Empty,
            );
            super::link_parent(&span, &opentelemetry::Context::new());
            let _enter = span.enter();
        });
        handle.join().unwrap();

        let rec = rec.lock().unwrap();
        let get = |n: &str| {
            rec.recorded
                .iter()
                .find(|(k, _)| k == n)
                .map(|(_, v)| v.clone())
        };
        let trace_id = get("trace_id").expect("link_parent must record trace_id");
        assert_eq!(
            trace_id.trim_matches('"').len(),
            32,
            "trace_id must be 32 hex chars: {trace_id}"
        );
        let span_id = get("span_id").expect("link_parent must record span_id");
        assert_eq!(
            span_id.trim_matches('"').len(),
            16,
            "span_id must be 16 hex chars: {span_id}"
        );
    }

    /// Without an OTel layer, link_parent records nothing (fields stay Empty,
    /// no panic).
    #[test]
    fn link_parent_without_layer_is_noop() {
        let span = tracing::info_span!(
            "a5_noop_span",
            trace_id = tracing::field::Empty,
            span_id = tracing::field::Empty,
        );
        super::link_parent(&span, &opentelemetry::Context::new());
        // No assertion — passing means no panic (invalid span_context skips
        // recording).
    }
}

/// Parser property tests (proptest): safety invariants of inbound baggage
/// scrubbing — zero leakage outside the allowlist, entry/byte limits, values
/// never altered, idempotence. SDK-independent (pure function).
#[cfg(test)]
mod prop_tests {
    use super::*;
    use opentelemetry::baggage::{Baggage, BaggageExt};
    use proptest::prelude::*;
    use std::collections::HashMap as StdMap;

    /// Low-cardinality keys (frequent collisions, covering allowlist hits and
    /// misses) + a few arbitrary strings.
    fn arb_key() -> impl Strategy<Value = String> {
        prop_oneof![
            4 => "[a-c]{1,4}",
            1 => "\\PC{0,8}",
        ]
    }

    fn arb_entries() -> impl Strategy<Value = Vec<(String, String)>> {
        prop::collection::vec((arb_key(), "\\PC{0,24}"), 0..12)
    }

    fn cx_of(entries: &[(String, String)]) -> Context {
        let mut bag = Baggage::default();
        for (k, v) in entries {
            bag.insert(k.clone(), v.clone());
        }
        Context::current_with_baggage(bag)
    }

    fn map_of(cx: &Context) -> StdMap<String, String> {
        cx.baggage()
            .iter()
            .map(|(k, (v, _))| (k.to_string(), v.as_str().to_string()))
            .collect()
    }

    proptest! {
        /// Full scrubbing invariant set: kept keys ⊆ allowlist; count ≤
        /// max_entries; per-entry ≤ max_entry_bytes; kept value = that key's
        /// final input value (unmodified); kept count = min(eligible count,
        /// max_entries).
        #[test]
        fn scrub_invariants(
            entries in arb_entries(),
            allow_flags in prop::collection::vec(any::<bool>(), 0..12),
            extra_allow in prop::collection::vec("[a-c]{1,4}", 0..3),
            max_entries in 0usize..8,
            max_entry_bytes in 0usize..48,
        ) {
            // Allowlist = a policy-driven subset of input keys + extra keys
            // (covering hits and misses)
            let mut allowlist: Vec<String> = entries
                .iter()
                .zip(&allow_flags)
                .filter(|(_, f)| **f)
                .map(|((k, _), _)| k.clone())
                .collect();
            allowlist.extend(extra_allow);
            let policy =
                BaggagePolicy { allowlist: allowlist.clone(), max_entries, max_entry_bytes };
            // Baggage itself rejects invalid keys (e.g. empty keys), so use what
            // actually entered Baggage as the input baseline; the invariants
            // describe "scrub output vs scrub input".
            let cx = cx_of(&entries);
            let input = map_of(&cx);
            let kept = map_of(&scrub_baggage_with(cx, &policy));

            for (k, v) in &kept {
                prop_assert!(allowlist.contains(k), "key {:?} escaped the allowlist", k);
                prop_assert!(k.len() + v.len() <= max_entry_bytes, "oversize entry kept");
                prop_assert_eq!(Some(v), input.get(k), "value tampered");
            }
            let eligible = input
                .iter()
                .filter(|(k, v)| allowlist.contains(*k) && k.len() + v.len() <= max_entry_bytes)
                .count();
            prop_assert_eq!(kept.len(), eligible.min(max_entries));
        }

        /// Idempotence: scrubbing the output again changes nothing (kept
        /// entries pass the policy by construction).
        #[test]
        fn scrub_idempotent(
            entries in arb_entries(),
            max_entries in 0usize..8,
            max_entry_bytes in 0usize..48,
        ) {
            let policy = BaggagePolicy {
                allowlist: entries.iter().map(|(k, _)| k.clone()).collect(),
                max_entries,
                max_entry_bytes,
            };
            let once = scrub_baggage_with(cx_of(&entries), &policy);
            let twice = scrub_baggage_with(once.clone(), &policy);
            prop_assert_eq!(map_of(&once), map_of(&twice));
        }

        /// The default policy (empty allowlist) denies every input — the
        /// default topology does not forward.
        #[test]
        fn default_policy_denies_everything(entries in arb_entries()) {
            prop_assert!(
                map_of(&scrub_baggage_with(cx_of(&entries), &BaggagePolicy::default()))
                    .is_empty()
            );
        }
    }
}
