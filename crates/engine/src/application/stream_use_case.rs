//! Streaming use case seam.
//!
//! The SSE and WS transport adapters authenticate, apply policy, render
//! frames, and own the socket; this use case owns everything that requires
//! reaching past the transport boundary:
//!
//! - the worker-stream lifetime: open a direct worker stream through the
//!   narrow [`WorkerStreamPort`] and expose the session for the forward loop
//!   (a strangler seam: a later slice can substitute a scripted port in
//!   application tests without booting a worker);
//! - the pre-dispatch model reads: policy lookup for the auth/rate-limit
//!   gate, the readiness check, the capability set for the capability gate,
//!   and the ensemble/direct dispatch decision — so the handlers never touch
//!   the registry themselves.

use std::sync::Arc;

use crate::application::stream_port::{
    BidiStreamOpen, OpenedWorkerStream, WorkerStreamOpen, WorkerStreamPort,
};
use crate::config::{AuthPolicy, RateLimitPolicy};
use crate::domain::CapabilitySet;
use crate::error::AppError;
use crate::registry::types::ModelType;
use crate::registry::ModelRegistry;

/// Policy view of one resolved (model, version) for the pre-dispatch
/// auth/rate-limit checks. Cloned out of the registry entry so the transport
/// holds no registry guard across an `.await`.
pub struct StreamPolicies {
    pub auth: Option<AuthPolicy>,
    pub rate_limit: Option<RateLimitPolicy>,
}

/// Orchestrates direct worker streams for the streaming transports.
#[derive(Clone)]
pub struct StreamUseCase {
    port: Arc<dyn WorkerStreamPort>,
    registry: Arc<ModelRegistry>,
}

impl StreamUseCase {
    pub fn new(port: Arc<dyn WorkerStreamPort>, registry: Arc<ModelRegistry>) -> Self {
        Self { port, registry }
    }

    /// Open one direct worker stream.
    ///
    /// # Errors
    ///
    /// Any error from [`WorkerStreamPort::open`] — see its contract.
    pub async fn open(&self, request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        self.port.open(request).await
    }

    /// Open one bidirectional worker stream (h2 bidi).
    ///
    /// # Errors
    ///
    /// Any error from [`WorkerStreamPort::open_bidi`] — see its contract.
    pub async fn open_bidi(&self, request: BidiStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        self.port.open_bidi(request).await
    }

    /// Raw rejection-metric labels are only emitted
    /// for a (model, version) that resolves to a registry entry — a
    /// never-registered pair records under the constant label because its
    /// series would otherwise be permanent.
    #[must_use]
    pub fn is_registered(&self, model: &str, version: &str) -> bool {
        self.registry.get(model, Some(version)).is_some()
    }

    /// Policies for the pre-dispatch auth/rate-limit gate; `None` when the
    /// pair is not registered (the ordering already gated that path).
    #[must_use]
    pub fn policies(&self, model: &str, version: &str) -> Option<StreamPolicies> {
        self.registry
            .get(model, Some(version))
            .map(|mv| StreamPolicies {
                auth: mv.policies.auth,
                rate_limit: mv.policies.rate_limit,
            })
    }

    /// Readiness gate: the version must be serving.
    #[must_use]
    pub fn is_ready(&self, model: &str, version: &str) -> bool {
        self.registry.is_ready(model, Some(version))
    }

    /// The declared capability set, if the model advertised one.
    #[must_use]
    pub fn capabilities(&self, model: &str, version: &str) -> Option<CapabilitySet> {
        self.registry
            .get(model, Some(version))
            .and_then(|mv| mv.capabilities)
    }

    /// Endpoint adaptation: ensemble models have no workers — the
    /// adapter dispatches through the DAG executor instead of the stream
    /// port. Unknown pairs report `false` (the direct path's open then
    /// produces the canonical not-found error).
    #[must_use]
    pub fn is_ensemble(&self, model: &str, version: &str) -> bool {
        self.registry
            .get(model, Some(version))
            .map(|mv| mv.model_type == ModelType::Ensemble)
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ModelConfig, ModelPolicies};
    use crate::registry::types::ModelType;

    struct UnusedPort;

    impl crate::sealed::Sealed for UnusedPort {}

    #[async_trait::async_trait]
    impl WorkerStreamPort for UnusedPort {
        async fn open(&self, _request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError> {
            Err(AppError::Internal(
                "port not exercised by these tests".to_string(),
            ))
        }

        async fn open_bidi(
            &self,
            _request: BidiStreamOpen,
        ) -> Result<OpenedWorkerStream, AppError> {
            Err(AppError::Internal(
                "port not exercised by these tests".to_string(),
            ))
        }
    }

    fn use_case(registry: Arc<ModelRegistry>) -> StreamUseCase {
        StreamUseCase::new(Arc::new(UnusedPort), registry)
    }

    fn register(registry: &ModelRegistry, model: &str, version: &str, model_type: ModelType) {
        registry
            .register(
                model,
                version,
                ModelConfig::default(),
                model_type,
                std::env::temp_dir(),
            )
            .unwrap();
    }

    #[test]
    fn unknown_pair_is_unregistered_not_ready_and_not_ensemble() {
        let uc = use_case(Arc::new(ModelRegistry::new()));
        assert!(!uc.is_registered("ghost", "1"));
        assert!(uc.policies("ghost", "1").is_none());
        assert!(!uc.is_ready("ghost", "1"));
        assert!(uc.capabilities("ghost", "1").is_none());
        assert!(!uc.is_ensemble("ghost", "1"));
    }

    #[test]
    fn policies_are_cloned_out_of_the_registry_entry() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1", ModelType::LitAPI);
        let uc = use_case(registry.clone());
        // Registered but no policies declared: the gate sees an empty view.
        let policies = uc.policies("m", "1").expect("registered pair");
        assert!(policies.auth.is_none());
        assert!(policies.rate_limit.is_none());

        registry.set_policies(
            "m",
            "1",
            Some(ModelPolicies {
                auth: Some(AuthPolicy {
                    header: "x-api-key".to_string(),
                    keys: vec!["k".to_string()],
                }),
                rate_limit: Some(RateLimitPolicy {
                    requests_per_minute: 10.0,
                    burst: None,
                    key: "ip".to_string(),
                }),
                ..Default::default()
            }),
        );
        let policies = uc.policies("m", "1").expect("registered pair");
        assert_eq!(policies.auth.as_ref().unwrap().header, "x-api-key");
        assert_eq!(
            policies.rate_limit.as_ref().unwrap().requests_per_minute,
            10.0
        );
    }

    #[test]
    fn readiness_tracks_the_registry_status() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1", ModelType::LitAPI);
        let uc = use_case(registry.clone());
        assert!(uc.is_registered("m", "1"));
        assert!(!uc.is_ready("m", "1"));
        registry.mark_ready("m", "1").unwrap();
        assert!(uc.is_ready("m", "1"));
    }

    #[test]
    fn capabilities_reflect_the_declared_set() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1", ModelType::LitAPI);
        let uc = use_case(registry.clone());
        assert!(uc.capabilities("m", "1").is_none());
        registry.set_capabilities(
            "m",
            "1",
            CapabilitySet {
                stream: true,
                ..Default::default()
            },
        );
        let capabilities = uc.capabilities("m", "1").expect("declared set");
        assert!(capabilities.stream);
        assert!(!capabilities.bidi);
    }

    #[test]
    fn is_ensemble_selects_on_the_model_type() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "direct", "1", ModelType::LitAPI);
        register(&registry, "dag", "1", ModelType::Ensemble);
        let uc = use_case(registry);
        assert!(!uc.is_ensemble("direct", "1"));
        assert!(uc.is_ensemble("dag", "1"));
    }
}
