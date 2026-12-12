//! Shared AppState builders for the HTTP/2 bidi handler tests.

use super::*;
use crate::callback::CallbackRunner;
use crate::inference_queue::InferenceQueue;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use std::sync::Arc;

pub(super) fn make_state(cb: Arc<CallbackRunner>) -> Arc<AppState> {
    make_state_with_config(cb, crate::config::Config::default())
}

pub(super) fn make_state_with_config(
    cb: Arc<CallbackRunner>,
    config: crate::config::Config,
) -> Arc<AppState> {
    let registry = Arc::new(ModelRegistry::new());
    let queue = Arc::new(InferenceQueue::new());
    let wm = Arc::new(WorkerManager::new(
        registry.clone(),
        std::path::PathBuf::new(),
        queue.clone(),
        "warn".to_string(),
        cb.clone(),
    ));
    Arc::new(AppState::new(
        registry,
        wm,
        queue,
        config,
        std::path::PathBuf::new(),
        cb,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Arc::new(crate::rate_limit::RateLimiter::default()),
    ))
}
