//! OpenAI `/v1/models` metadata projections shared by the transport adapters.
//!
//! The `/v1/models` list and `/v1/models/{model}` retrieve handlers render
//! the OpenAI wire shape; the registry reads and the timestamp conversion
//! live here so the adapters stay transport-only. The use case owns no axum
//! or tonic types.

use super::AdminUseCase;

/// One entry of the `/v1/models` list. `created` is pre-converted to epoch
/// seconds (0 when the load time is unknown) so adapters never touch
/// `SystemTime`.
pub struct OpenAiModelSummary {
    pub name: String,
    pub version: String,
    pub created: u64,
    pub backend: String,
    pub capabilities: Option<crate::domain::CapabilitySet>,
}

/// The `/v1/models/{model}` detail: every registered version plus the active
/// version's metadata.
pub struct OpenAiModelDetail {
    pub name: String,
    pub created: u64,
    pub versions: Vec<String>,
    pub backend: Option<String>,
    pub capabilities: Option<crate::domain::CapabilitySet>,
}

impl AdminUseCase {
    /// Every loaded (model, version) as an OpenAI model entry.
    pub fn openai_model_summaries(&self) -> Vec<OpenAiModelSummary> {
        self.registry
            .list_loaded()
            .into_iter()
            .map(|(name, version, mv)| OpenAiModelSummary {
                name,
                version,
                created: epoch_secs(mv.loaded_at),
                backend: mv.backend.as_str().to_string(),
                capabilities: mv.capabilities,
            })
            .collect()
    }

    /// One model's detail; `None` when the model has no registered versions
    /// (the transport renders its 404 shape).
    pub fn openai_model_detail(&self, model: &str) -> Option<OpenAiModelDetail> {
        let versions = self.registry.list_versions(model);
        if versions.is_empty() {
            return None;
        }
        let active = self.registry.get(model, None);
        let mut versions: Vec<String> = versions.iter().map(|mv| mv.version.to_string()).collect();
        // The registry's version map has no iteration order; keep the wire
        // projection deterministic.
        versions.sort();
        Some(OpenAiModelDetail {
            name: model.to_string(),
            created: epoch_secs(active.as_ref().and_then(|mv| mv.loaded_at)),
            versions,
            backend: active.as_ref().map(|mv| mv.backend.as_str().to_string()),
            capabilities: active.and_then(|mv| mv.capabilities),
        })
    }
}

fn epoch_secs(loaded_at: Option<std::time::SystemTime>) -> u64 {
    loaded_at
        .and_then(|loaded| loaded.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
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
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            callback_runner,
        )
    }

    fn register(registry: &ModelRegistry, model: &str, version: &str) {
        registry
            .register(
                model,
                version,
                ModelConfig::default(),
                ModelType::LitAPI,
                PathBuf::new(),
            )
            .unwrap();
    }

    #[test]
    fn summaries_are_empty_for_an_empty_registry() {
        let uc = use_case(Arc::new(ModelRegistry::new()));
        assert!(uc.openai_model_summaries().is_empty());
        assert!(uc.openai_model_detail("ghost").is_none());
    }

    #[test]
    fn summaries_carry_backend_capabilities_and_load_time() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        registry.mark_ready("m", "1").unwrap();
        registry.activate_version("m", "1").unwrap();
        registry.set_capabilities(
            "m",
            "1",
            crate::domain::CapabilitySet::from_flag("UNARY").unwrap(),
        );
        let uc = use_case(registry);

        let summaries = uc.openai_model_summaries();
        assert_eq!(summaries.len(), 1);
        let entry = &summaries[0];
        assert_eq!(entry.name, "m");
        assert_eq!(entry.version, "1");
        assert_eq!(entry.backend, "python");
        assert!(entry.created > 0, "a ready version has a load timestamp");
        assert!(entry.capabilities.is_some());
    }

    #[test]
    fn detail_lists_versions_and_projects_the_active_version() {
        let registry = Arc::new(ModelRegistry::new());
        register(&registry, "m", "1");
        register(&registry, "m", "2");
        registry.mark_ready("m", "1").unwrap();
        registry.activate_version("m", "1").unwrap();
        let uc = use_case(registry);

        let detail = uc.openai_model_detail("m").expect("registered model");
        assert_eq!(detail.name, "m");
        // Registry listing order is not deterministic — compare sorted.
        let mut versions = detail.versions.clone();
        versions.sort();
        assert_eq!(versions, vec!["1".to_string(), "2".to_string()]);
        assert!(detail.created > 0, "created comes from the active version");
        assert_eq!(detail.backend.as_deref(), Some("python"));
    }
}
