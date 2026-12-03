//! Model lifecycle mutations: load / unload / reload, active-version
//! cutover, and traffic-weight routing.
//!
//! Shared by the HTTP handlers and the gRPC admin RPCs so both adapters
//! run one implementation, including the fail-closed config read, the
//! auto-activate rule, the hot-reload watcher flag, the hard-cutover
//! weight reset, and the control-plane audit. The use case owns no
//! transport types.

use super::AdminUseCase;
use crate::callback::{ModelLifecycleContext, Protocol};
use crate::error::AppError;
use crate::metrics::prometheus;
use crate::request_context::RequestContext;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use tracing::info;

/// Result of a load: whether the version was auto-activated because no
/// active version existed (the audit detail and both adapters' messages
/// derive from it).
#[derive(Debug)]
pub struct LoadOutcome {
    pub auto_activated: bool,
}

/// Result of an explicit activate: the previously active version (for the
/// adapters' audit/messages).
#[derive(Debug)]
pub struct ActivateOutcome {
    pub previous: Option<String>,
}

/// Canary-split resolution failures (gRPC SetRouting sugar). The adapter
/// maps each variant to its exact wire status — they are not `AppError`s
/// because the gRPC surface reports them with hand-written messages.
///
/// `#[non_exhaustive]`: downstream `match`es need a wildcard arm so new
/// variants can be added without a breaking change.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CanaryWeightsError {
    /// The canary version is not loaded.
    #[error("canary version is not loaded")]
    VersionNotFound,
    /// No active version to use as the stable side of the split.
    #[error("model has no active version to use as the stable side of the canary split")]
    NoActiveVersion,
    /// The canary version IS the active version.
    #[error("canary version must differ from the active version")]
    SameAsActive,
}

impl AdminUseCase {
    /// Load a version from the repository (versioned-only).
    ///
    /// The config read is fail-closed: a parse/validation failure
    /// fails the load — a silent `ModelConfig::default()` would drop
    /// `policies` (auth keys, rate limits) while the model serves with no
    /// gate. CLI model-default overrides apply, same as the initial load
    /// and hot reload. Auto-activates when no active version exists
    /// (idempotency lives in the adapters' bare-load alias).
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Config`] when the version's `config.yaml` fails
    /// to parse or validate, any error from the worker-manager load, and
    /// [`AppError::VersionNotFound`] if the auto-activation target
    /// disappears before activation.
    pub async fn load_model(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        version: &str,
    ) -> Result<LoadOutcome, AppError> {
        let config_path = self
            .repo_path
            .join(model_name)
            .join(version)
            .join("config.yaml");
        let mut config = match crate::config::load_model_config(&config_path) {
            Ok(c) => c,
            Err(e) => {
                return Err(AppError::Config(format!(
                    "invalid config.yaml for {model_name}/{version}: {e}"
                )));
            }
        };
        self.config.apply_model_defaults(&mut config);

        info!(model = %model_name, version = %version, "load model requested");
        self.worker_manager
            .load_model(model_name, version, &config)
            .await?;

        // Update the hot reload flag so the watcher picks up events for
        // this model.
        if config.hot_reload {
            self.has_hot_reload.store(true, Ordering::Relaxed);
        }

        // Auto-activate if no active version.
        let auto_activated = self.registry.active_version(model_name).is_none();
        if auto_activated {
            self.registry.activate_version(model_name, version)?;
        }

        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "load",
            model_name,
            Some(version),
            &format!("loaded; auto_activated={auto_activated}"),
        );

        Ok(LoadOutcome { auto_activated })
    }

    /// Unload an explicit version. Not-loaded targets surface as
    /// `ModelNotFound` ("{} version {} not loaded").
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the version is not loaded,
    /// and any error from the worker-manager unload.
    pub async fn unload_model(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        version: &str,
    ) -> Result<(), AppError> {
        info!(model = %model_name, version = %version, "unload model requested");
        let success = self
            .worker_manager
            .unload_model(model_name, Some(version))
            .await?;
        if !success {
            return Err(AppError::ModelNotFound(format!(
                "{} version {} not loaded",
                model_name, version
            )));
        }

        // Re-check if any loaded models still have hot_reload enabled.
        let any_hot_reload = self
            .registry
            .list_loaded()
            .iter()
            .any(|(_, _, mv)| mv.config.hot_reload);
        self.has_hot_reload.store(any_hot_reload, Ordering::Relaxed);

        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "unload",
            model_name,
            Some(version),
            "unloaded",
        );

        Ok(())
    }

    /// Reload an explicit version. Not-loaded targets surface as
    /// `ModelNotFound` ("{} version {} not loaded").
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the version is not loaded,
    /// and any error from the worker-manager reload.
    pub async fn reload_model(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        version: &str,
    ) -> Result<(), AppError> {
        info!(model = %model_name, version = %version, "reload model requested");
        let success = self
            .worker_manager
            .reload_model(model_name, Some(version))
            .await?;
        if !success {
            return Err(AppError::ModelNotFound(format!(
                "{} version {} not loaded",
                model_name, version
            )));
        }
        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "reload",
            model_name,
            Some(version),
            "reloaded",
        );
        Ok(())
    }

    /// Explicit activate is a hard cutover: the target version gets
    /// all weighted traffic. Registry-level activate stays pointer-only so
    /// internal re-activations (auto-recycle reload) never clobber a
    /// canary. A not-ready target audits the failure and errors
    /// `ModelNotReady` (failure is audited too).
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no loaded
    /// versions, [`AppError::VersionNotFound`] when the target version is
    /// not loaded, and [`AppError::ModelNotReady`] when it is not serving.
    pub async fn activate_version(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        version: &str,
    ) -> Result<ActivateOutcome, AppError> {
        info!(model = %model_name, version = %version, "activate version requested");
        let previous = self.registry.active_version(model_name);
        let success = self.registry.activate_version(model_name, version)?;
        if !success {
            crate::audit::control_plane(
                cx,
                access_control,
                protocol,
                "activate",
                model_name,
                Some(version),
                &format!("failed: not ready; previous_active={previous:?}"),
            );
            return Err(AppError::ModelNotReady(format!(
                "Model {} version {} is not ready",
                model_name, version
            )));
        }
        self.registry
            .set_weights(model_name, &HashMap::from([(version.to_string(), 100u32)]))?;
        // The gauge mirrors every loaded version; unlisted ones were zeroed.
        for mv in self.registry.list_versions(model_name) {
            prometheus::set_version_weight(model_name, &mv.version, mv.weight as f64);
        }
        // A switch is counted only when a different version was active
        // before — first activation and re-activation of the same version
        // are not switches.
        if let Some(from) = previous.as_ref() {
            if from != version {
                prometheus::record_version_switch(model_name, from, version);
            }
        }
        self.callback_runner
            .on_model_activate(&ModelLifecycleContext {
                model_name: model_name.to_string(),
                version: version.to_string(),
                device: None,
            })
            .await;
        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "activate",
            model_name,
            Some(version),
            &format!("previous_active={previous:?} -> {version}"),
        );
        Ok(ActivateOutcome { previous })
    }

    /// Atomically set all traffic weights; versions not listed get weight
    /// 0. Captures the before/after distribution for the audit.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when the model has no loaded
    /// versions and [`AppError::Validation`] when a named version is not
    /// loaded.
    pub fn set_routing(
        &self,
        access_control: &crate::access_control::AccessControl,
        cx: Option<&RequestContext>,
        protocol: Protocol,
        model_name: &str,
        weights: &HashMap<String, u32>,
    ) -> Result<(), AppError> {
        info!(model = %model_name, weights = ?weights, "set routing weights requested");
        // Before-values: the pre-change weight distribution
        // (list_versions only carries loaded versions; unlisted ones are 0).
        let before: HashMap<String, u32> = self
            .registry
            .list_versions(model_name)
            .into_iter()
            .map(|mv| (mv.version.to_string(), mv.weight))
            .collect();
        self.registry.set_weights(model_name, weights)?;
        // The gauge mirrors every loaded version; unlisted ones were zeroed.
        for mv in self.registry.list_versions(model_name) {
            prometheus::set_version_weight(model_name, &mv.version, mv.weight as f64);
        }
        crate::audit::control_plane(
            cx,
            access_control,
            protocol,
            "set_routing",
            model_name,
            None,
            &format!("weights {before:?} -> {:?}", weights),
        );
        Ok(())
    }

    /// Canary sugar (gRPC SetRouting): convert
    /// (canary_version, canary_percent) into a weights map. The stable side
    /// is the currently active version (must exist and differ from the
    /// canary).
    ///
    /// # Errors
    ///
    /// Returns [`CanaryWeightsError::VersionNotFound`] when the canary is
    /// not loaded, [`CanaryWeightsError::NoActiveVersion`] when the model
    /// has no active version, and [`CanaryWeightsError::SameAsActive`]
    /// when the canary IS the active version.
    pub fn resolve_canary_weights(
        &self,
        model_name: &str,
        canary_version: &str,
        canary_percent: u32,
    ) -> Result<HashMap<String, u32>, CanaryWeightsError> {
        if self
            .registry
            .get(model_name, Some(canary_version))
            .is_none()
        {
            return Err(CanaryWeightsError::VersionNotFound);
        }
        let stable = self
            .registry
            .active_version(model_name)
            .ok_or(CanaryWeightsError::NoActiveVersion)?;
        if stable == canary_version {
            return Err(CanaryWeightsError::SameAsActive);
        }
        let mut w = HashMap::new();
        w.insert(canary_version.to_string(), canary_percent);
        w.insert(stable, 100 - canary_percent);
        Ok(w)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::{CliOverrides, Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn use_case(registry: Arc<ModelRegistry>) -> AdminUseCase {
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            PathBuf::new(),
            queue,
            "warn".to_string(),
            callback_runner.clone(),
        ));
        AdminUseCase::new(
            registry,
            worker_manager,
            Config::default(),
            PathBuf::new(),
            CliOverrides::default(),
            Arc::new(AtomicBool::new(false)),
            callback_runner,
        )
    }

    fn register_ready(registry: &ModelRegistry, model: &str, versions: &[&str]) {
        for v in versions {
            registry
                .register(
                    model,
                    v,
                    ModelConfig::default(),
                    ModelType::LitAPI,
                    std::env::temp_dir(),
                )
                .unwrap();
            registry.mark_ready(model, v).unwrap();
        }
    }

    #[test]
    fn canary_weights_split_against_the_active_version() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1", "2"]);
        registry.activate_version("m", "1").unwrap();
        let uc = use_case(registry);

        let w = uc.resolve_canary_weights("m", "2", 25).unwrap();
        assert_eq!(w.get("2"), Some(&25));
        assert_eq!(w.get("1"), Some(&75));

        assert_eq!(
            uc.resolve_canary_weights("m", "9", 25),
            Err(CanaryWeightsError::VersionNotFound)
        );
        assert_eq!(
            uc.resolve_canary_weights("m", "1", 25),
            Err(CanaryWeightsError::SameAsActive)
        );
    }

    #[test]
    fn canary_weights_require_an_active_version() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1", "2"]);
        let uc = use_case(registry);
        assert_eq!(
            uc.resolve_canary_weights("m", "2", 25),
            Err(CanaryWeightsError::NoActiveVersion)
        );
    }

    #[tokio::test]
    async fn activate_version_not_ready_is_model_not_ready() {
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                "m",
                "1",
                ModelConfig::default(),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        let uc = use_case(registry);
        let ac = crate::access_control::AccessControl::default();
        let err = uc
            .activate_version(&ac, None, Protocol::Grpc, "m", "1")
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::ModelNotReady(_)));
    }

    #[tokio::test]
    async fn activate_version_cutover_sets_full_weight_and_reports_previous() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1", "2"]);
        registry.activate_version("m", "1").unwrap();
        let uc = use_case(registry.clone());
        let ac = crate::access_control::AccessControl::default();

        let outcome = uc
            .activate_version(&ac, None, Protocol::Http, "m", "2")
            .await
            .unwrap();
        assert_eq!(outcome.previous.as_deref(), Some("1"));
        let weights: HashMap<String, u32> = registry
            .list_versions("m")
            .into_iter()
            .map(|mv| (mv.version.to_string(), mv.weight))
            .collect();
        assert_eq!(weights.get("2"), Some(&100));
        assert_eq!(weights.get("1"), Some(&0));
    }

    #[test]
    fn set_routing_applies_weights_and_zeroes_unlisted() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1", "2"]);
        let uc = use_case(registry.clone());
        let ac = crate::access_control::AccessControl::default();

        uc.set_routing(
            &ac,
            None,
            Protocol::Http,
            "m",
            &HashMap::from([("2".to_string(), 100u32)]),
        )
        .unwrap();
        let weights: HashMap<String, u32> = registry
            .list_versions("m")
            .into_iter()
            .map(|mv| (mv.version.to_string(), mv.weight))
            .collect();
        assert_eq!(weights.get("2"), Some(&100));
        assert_eq!(weights.get("1"), Some(&0));
    }

    /// The adapters render their own wire messages from the variants, so
    /// these strings only reach logs — pin them anyway so a rewording is a
    /// deliberate diff.
    #[test]
    fn canary_weights_error_display_and_source() {
        use std::error::Error;
        assert_eq!(
            CanaryWeightsError::VersionNotFound.to_string(),
            "canary version is not loaded"
        );
        assert_eq!(
            CanaryWeightsError::NoActiveVersion.to_string(),
            "model has no active version to use as the stable side of the canary split"
        );
        assert_eq!(
            CanaryWeightsError::SameAsActive.to_string(),
            "canary version must differ from the active version"
        );
        for err in [
            CanaryWeightsError::VersionNotFound,
            CanaryWeightsError::NoActiveVersion,
            CanaryWeightsError::SameAsActive,
        ] {
            assert!(err.source().is_none(), "{err:?}");
        }
    }
}
