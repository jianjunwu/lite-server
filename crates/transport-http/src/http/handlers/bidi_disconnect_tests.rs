
/// A client that drops the h2 bidi response body while the worker is
/// silent must cancel the worker stream immediately. The outgoing loop
/// used to await only the worker receive, so the disconnect was discovered
/// on the next frame send — never, for a quiet worker with idle and the
/// overall deadline both disabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_bidi_disconnect_cancels_silent_worker() {
    let model = "bidi_disconnect";
    let endpoint = ipc_endpoint(model);
    let (_w, actions) = spawn_recording_worker(endpoint.clone());
    let mut cfg = crate::config::Config::default();
    // No idle reclaim and no client deadline: only the disconnect can end
    // the session.
    cfg.server.decoupled_idle_timeout_secs = 0.0;
    cfg.server.timeout = 0.0;
    let state = ready_state_with_config(model, endpoint, cfg).await;
    state.registry.activate_version(model, "1").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // The request body stays open (body_tx held): the worker sees no EOF
    // and stays quiet after Open.
    let (_body_tx, resp) = start_bidi_session(model, state).await;
    assert_eq!(
        actions
            .recv_timeout(std::time::Duration::from_secs(3))
            .as_deref(),
        Ok("open"),
        "worker must see the stream open before the disconnect"
    );

    // Client disconnects: response body dropped without reading.
    drop(resp);

    assert_eq!(
        actions
            .recv_timeout(std::time::Duration::from_secs(2))
            .as_deref(),
        Ok("cancel"),
        "dropping the response body must cancel the worker stream"
    );
}
