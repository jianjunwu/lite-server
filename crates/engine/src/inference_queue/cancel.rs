//! Cooperative cancellation broadcast for a model version's requests.

use super::{model_version_key, InferenceQueue};

impl InferenceQueue {
    /// Broadcast a cooperative cancel for one item to every worker of a
    /// version. Fire-and-forget: the dispatch path does not know which slot
    /// took the request, and a v3 worker ignores a uid it never saw. No-op
    /// when the version's queue is gone.
    pub fn cancel_request(&self, model_name: &str, version: &str, uid: &str, reason: &'static str) {
        let key = model_version_key(model_name, version);
        let Some(entry) = self.queues.get(&key) else {
            return;
        };
        for client in &entry.dispatch.zmq_clients {
            client.cancel(uid, reason);
        }
    }
}
