//! Compile-time compatibility check for the published worker facade.
#![allow(clippy::unwrap_used, clippy::expect_used)]

fn _backend<T: lite_server_worker::Backend>() {}
fn _chat_backend<T: lite_server_worker::ChatBackend>() {}

#[test]
fn public_paths_are_stable() {
    let _response: Option<lite_server_worker::WorkerResponse> = None;
    let _error: Option<lite_server_worker::BackendError> = None;
    let _capabilities: Option<lite_server_worker::CapabilitySet> = None;
    let _request: Option<lite_server_worker::ChatRequest> = None;
    let _metrics: Option<lite_server_worker::MetricsHandle> = None;
}
