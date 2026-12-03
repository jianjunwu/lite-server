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

    // The shared retry vocabulary is reachable at the facade root, and
    // `BackendError::retryable` stays as a shim over `retry_class`.
    let class = lite_server_worker::RetryClass::RetryAfter(2);
    assert_eq!(class.retry_after_secs(), Some(2));
    let err = lite_server_worker::BackendError::unavailable("restarting");
    assert_eq!(err.retry_class(), lite_server_worker::RetryClass::Retryable);
    assert_eq!(err.retryable(), err.retry_class().is_retryable());

    // `SequenceId` and `ErrorKind` are also reachable at the facade root.
    let _sequence: Option<lite_server_worker::SequenceId> = None;
    let _kind = lite_server_worker::ErrorKind::Unavailable;
}
