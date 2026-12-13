// Tests moved out of the enclosing `tests` module to keep bidi.rs under
// the file-size ratchet. Included textually, so the shared fixtures in the
// parent module stay in scope.

    // ===== Malformed-frame input close ======================================
    // A malformed LPM frame after Open must still end the worker's input: the
    // incoming task's `Err(_) => return` path would otherwise skip the body-EOF
    // Close, so the worker's generator never learns the input ended and waits
    // until its own timeout; the client gets no error frame either. The worker
    // must observe StreamRequest::Close after the bad frame.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_f09_bad_frame_must_close_worker_input() {
        let model = "bidi_f09";
        let endpoint = ipc_endpoint(model);
        let (_w, actions) = spawn_recording_worker(endpoint.clone());
        let state = ready_state(model, endpoint).await;
        state.registry.activate_version(model, "1").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let (body_tx, resp) = start_bidi_session(model, state).await;
        tokio::spawn(async move {
            let _ = axum::body::to_bytes(resp.into_body(), 1 << 20).await;
        });

        assert_eq!(
            actions
                .recv_timeout(std::time::Duration::from_secs(3))
                .as_deref(),
            Ok("open"),
            "worker must see StreamOpen"
        );

        // A malformed LPM frame (non-zero flag byte → LpmError::BadFlag).
        body_tx
            .send(Ok(Bytes::from_static(&[0xff, 0x00, 0x00, 0x00, 0x00])))
            .await
            .expect("send bad frame");

        assert_eq!(
            actions
                .recv_timeout(std::time::Duration::from_secs(2))
                .as_deref(),
            Ok("close"),
            "a decode error in the incoming task must still deliver the \
             half-close (StreamRequest::Close) so the worker's generator \
             sees the input end; the current `Err(_) => return` skips it and \
             the worker waits until its own timeout"
        );
    }

    /// A full response channel with a stalled reader must give up at the
    /// request's OWN deadline — not wait out the (much longer) chunk-idle
    /// budget. Without the overall deadline the helper would wait out the idle
    /// budget, so a short `x-lite-timeout` request would keep the admission /
    /// in-flight / ensemble guards for the whole idle-cap overshoot.
    #[tokio::test]
    async fn send_frame_bounded_honours_the_overall_deadline() {
        // Capacity 1, pre-filled: the next send blocks until the bound fires.
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(1);
        tx.send(Bytes::from_static(b"fill"))
            .await
            .expect("first frame fills the slot");

        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(150);
        // An idle budget far longer than the deadline: an idle-only bound
        // would block here for the whole 30s.
        let idle = Some(std::time::Duration::from_secs(30));

        let start = std::time::Instant::now();
        let delivered =
            send_frame_bounded(&tx, Bytes::from_static(b"chunk"), Some(deadline), idle).await;
        let elapsed = start.elapsed();

        assert!(!delivered, "a stalled reader must not receive the frame");
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the send must be bounded by the overall deadline (~150ms), not the \
             30s idle budget; took {elapsed:?}"
        );
        assert!(
            elapsed >= std::time::Duration::from_millis(100),
            "the send must wait out the deadline rather than fail instantly; took {elapsed:?}"
        );

        // The filler is still queued — nothing was delivered.
        let first = rx.recv().await.expect("filler frame");
        assert_eq!(first.as_ref(), b"fill");
    }
