//! Test-only pause points inside the worker load path.
//!
//! They let a test observe an intermediate load state deterministically
//! instead of racing the load with a sleep.

use std::sync::Mutex;
use tokio::sync::oneshot;

/// Pause point between queue registration and the serving-status transition.
/// Armed by one test and matched by (model, version), so unrelated loads
/// running in parallel never stop here.
pub(super) struct ReadyHook {
    pub model: String,
    pub version: String,
    pub reached: oneshot::Sender<()>,
    pub release: oneshot::Receiver<()>,
}

pub(super) static READY_HOOK: Mutex<Option<ReadyHook>> = Mutex::new(None);

pub(super) async fn pause_before_ready(model: &str, version: &str) {
    let hook = {
        let mut guard = READY_HOOK.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(h) if h.model == model && h.version == version => guard.take(),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        let _ = hook.reached.send(());
        let _ = hook.release.await;
    }
}
