//! Narrow dependency handle for inference orchestration.
//!
//! Ensemble execution needs the registry, the worker supervisor, the queue,
//! the resolved config, and the repo root. It must not import the HTTP
//! composition type to get them; the composition root builds this handle once
//! and consumers clone the `Arc`.
//!
//! The composition root replaces the concrete `WorkerManager` here with the `WorkerRuntime`
//! port. Until then this is a transitional, explicitly narrow surface.

use crate::application::ports::{self, MetricsSink};
use crate::config::Config;
use crate::inference_queue::InferenceQueue;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Clone)]
pub struct InferenceDeps {
    pub registry: Arc<ModelRegistry>,
    pub worker_manager: Arc<WorkerManager>,
    pub inference_queue: Arc<InferenceQueue>,
    pub config: Config,
    pub repo_path: PathBuf,
    /// Request/worker metrics port; the composition root installs the
    /// Prometheus adapter, tests can install a recording double.
    pub metrics: Arc<dyn MetricsSink>,
}

impl InferenceDeps {
    pub fn new(
        registry: Arc<ModelRegistry>,
        worker_manager: Arc<WorkerManager>,
        inference_queue: Arc<InferenceQueue>,
        config: Config,
        repo_path: PathBuf,
    ) -> Self {
        Self {
            registry,
            worker_manager,
            inference_queue,
            config,
            repo_path,
            metrics: ports::prometheus_metrics(),
        }
    }

    /// Replace the metrics adapter (tests, alternative exporters).
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsSink>) -> Self {
        self.metrics = metrics;
        self
    }
}
