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
        opentelemetry::global::set_meter_provider(SharedMeterProvider(self.previous_meter.clone()));
        #[cfg(feature = "telemetry")]
        {
            clear_slot(&super::otel::TRACER_PROVIDER);
            clear_slot(&super::otel::METER_PROVIDER);
        }
    }
}
