// Client-disconnect reclamation tests. Included inside `request_metrics_tests`
// so the focused test fixtures are shared.

/// A dropped response body closes the gRPC output channel. The forward
/// loops race that closure (`tx.closed()`), so a client disconnect is
/// reclaimed immediately even when the worker is silent and the idle
/// budget is long/disabled. Without the race the forwarder stays parked in
/// `recv_chunk` and pins the admission/in-flight guards (and the worker
/// stream) until the idle budget fires — never when it is disabled.
async fn assert_admission_reclaimed(service: &GrpcService, budget: Duration) {
    let start = std::time::Instant::now();
    while service.app_state.admission.current() != 0 {
        assert!(
            start.elapsed() < budget,
            "client disconnect was not reclaimed within {budget:?}: the forward \
                 loop is waiting on worker output instead of racing the closed channel"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn grpc_stream_client_disconnect_reclaims_silent_worker() {
    let model = "grpc_disc_stream";
    let endpoint = metric_test_endpoint(model);
    // The worker accepts the Open but never produces a chunk, so no send
    // can observe the disconnect; only `tx.closed()` can.
    let _worker = spawn_silent_stream_worker(endpoint.clone());
    // Long idle: the pre-fix forwarder would hold the slot for this budget.
    let service =
        ready_service_with_worker_idle(model, endpoint, Some(Duration::from_secs(60))).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let resp = service
        .stream_infer(Request::new(pb::StreamInferRequest {
            model_name: model.to_string(),
            version: "1".to_string(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),
            sequence_id: None,
        }))
        .await
        .expect("stream must open");
    assert_eq!(service.app_state.admission.current(), 1);

    drop(resp);
    assert_admission_reclaimed(&service, Duration::from_secs(1)).await;
}

#[tokio::test]
async fn grpc_decoupled_client_disconnect_reclaims_with_idle_disabled() {
    let model = "grpc_disc_dec";
    let endpoint = metric_test_endpoint(model);
    let _worker = spawn_silent_stream_worker(endpoint.clone());
    // Idle reclaim disabled: pre-fix, `recv_chunk` degrades to an unbounded
    // `rx.recv()`, so only the closed() race can reclaim the stream.
    let service = ready_service_with_worker_idle(model, endpoint, None).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let resp = service
        .decoupled_infer(Request::new(pb::DecoupledInferRequest {
            model_name: model.to_string(),
            version: "1".to_string(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),
            sequence_id: None,
        }))
        .await
        .expect("decoupled stream must open");
    assert_eq!(service.app_state.admission.current(), 1);

    drop(resp);
    assert_admission_reclaimed(&service, Duration::from_secs(1)).await;
}

#[tokio::test]
async fn grpc_bidi_client_disconnect_reclaims_silent_worker() {
    let model = "grpc_disc_bidi";
    let endpoint = metric_test_endpoint(model);
    let _worker = spawn_silent_stream_worker(endpoint.clone());
    // Long idle: the pre-fix forwarder would hold the session for this
    // budget even though the client is gone.
    let service =
        ready_service_with_worker_idle(model, endpoint, Some(Duration::from_secs(60))).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let resp = service
        .bidi_stream(bidi_open_request(model, "1", b"{}", HashMap::new()))
        .await
        .expect("bidi stream must open");
    assert_eq!(service.app_state.admission.current(), 1);

    drop(resp);
    assert_admission_reclaimed(&service, Duration::from_secs(1)).await;
}
