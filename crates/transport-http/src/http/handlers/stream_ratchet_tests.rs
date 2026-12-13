// Tests moved out of the enclosing `tests` module to keep stream.rs under
// the file-size ratchet. Included textually, so the shared fixtures in the
// parent module stay in scope.

    /// server.timeout<=0 must not leave the WS first-frame wait unbounded (h2
    /// bidi parity): fall back to decoupled_idle_timeout_secs — a
    /// client that upgrades but never sends a first frame is reclaimed within
    /// ~idle instead of pinning the handler forever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ws_first_frame_wait_bounded_when_server_timeout_disabled() {
        use futures::StreamExt;
        let model = "ws_first_frame_idle";
        let endpoint = ipc_endpoint(model);
        let (_w, _actions) = spawn_recording_worker(endpoint.clone());
        let state = ready_state_with_idle_and_server_timeout(
            model,
            endpoint,
            Arc::new(CallbackRunner::new()),
            0.3,
            0.0,
        )
        .await;
        state.registry.activate_version(model, "1").unwrap();
        let base = spawn_ws_server(state).await;

        let counter = prometheus::REQUESTS_TOTAL.with_label_values(&[model, "1", "4xx"]);
        let before = counter.get();
        let (ws, _) = tokio_tungstenite::connect_async(format!("{}/{}/stream", base, model))
            .await
            .expect("WS connect failed");
        // Never send a first frame: the server must close within ~idle (0.3s),
        // not hold the upgrade open indefinitely.
        let (_write, mut read) = ws.split();
        let terminated = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(_msg) = read.next().await {}
        })
        .await;
        assert!(
            terminated.is_ok(),
            "WS first-frame wait unbounded with server.timeout=0 — must fall \
             back to decoupled_idle_timeout_secs"
        );
        wait_for(|| counter.get() >= before + 1.0, "ws first-frame idle 4xx").await;
    }

    /// The ensemble text path feeds `Event::data` with `ensemble_chunk_utf8`
    /// output verbatim — no CR normalization — while the direct path normalizes
    /// `\r\n` -> `\n` and bare `\r` -> `\n` specifically because axum's SSE
    /// `field()` asserts no `\r` in a field value (axum-core sse.rs) and PANICS
    /// on it. A model emitting CR/LF text would therefore panic the SSE forward
    /// task; the spawn handle is dropped, so the panic path never cancels the
    /// worker nor records the stream terminal (contrast the WS send_task.await
    /// Err arm).
    ///
    /// `ensemble_chunk_utf8` must normalize CR like the direct path.
    #[test]
    fn m2_ensemble_chunk_utf8_normalizes_cr_like_direct_path() {
        // Sanity: the direct path turns "a\r\nb\rc" into LF form with no CR
        // bytes.
        let mut pending = Vec::new();
        let direct = direct_chunk_utf8(&mut pending, b"a\r\nb\rc");
        assert_eq!(direct.as_deref(), Some("a\nb\nc"));

        // The ensemble path must do the same: CR passed through would reach
        // Event::data, which panics (axum-core sse.rs).
        let mut pending = Vec::new();
        let out = ensemble_chunk_utf8(&mut pending, b"a\r\nb\rc")
            .expect("text input must be text")
            .expect("complete chunk must emit");
        assert!(
            !out.contains('\r'),
            "ensemble_chunk_utf8 must normalize \\r like direct_chunk_utf8 \
             ({out:?}) — Event::data panics on a \\r, killing the forward task \
             without cancelling the worker"
        );
    }
