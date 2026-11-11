//! Adapter from tonic's health reporter to the engine's transport-neutral
//! health port.

use crate::worker::{HealthReporter, ServingState};

/// Adapts tonic's health reporter to [`crate::worker::HealthReporter`].
///
/// `clear_service_status` takes `&mut self`, which the shared `Arc` handle
/// cannot provide, so the reporter sits behind a mutex.
pub(crate) struct TonicHealthReporter(tokio::sync::Mutex<tonic_health::server::HealthReporter>);

impl TonicHealthReporter {
    pub(crate) fn new(reporter: tonic_health::server::HealthReporter) -> Self {
        Self(tokio::sync::Mutex::new(reporter))
    }
}

#[async_trait::async_trait]
impl HealthReporter for TonicHealthReporter {
    async fn set_service_status(&self, service: &str, status: ServingState) {
        let status = match status {
            ServingState::Serving => tonic_health::ServingStatus::Serving,
            ServingState::NotServing => tonic_health::ServingStatus::NotServing,
        };
        self.0
            .lock()
            .await
            .set_service_status(service.to_string(), status)
            .await;
    }

    async fn clear_service_status(&self, service: &str) {
        self.0.lock().await.clear_service_status(service).await;
    }
}
