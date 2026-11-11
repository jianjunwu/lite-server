// Test moved out of the enclosing module to keep its file under the ratchet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn h2_bidi_handler_full_session_frames_and_worker_actions() {
        let model = "bidi_full";
        let endpoint = ipc_endpoint(model);
        let (_w, actions) = spawn_chunk_done_recording_worker(endpoint.clone());
        let state = ready_state(model, endpoint).await;
        state.registry.activate_version(model, "1").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Body: Open frame only, then EOF (client pipelines + half-closes).
        let (body_tx, resp) = start_bidi_session(model, state).await;
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            BIDI_CONTENT_TYPE
        );
        drop(body_tx); // body EOF → D4 Close

        let body_bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .expect("drain body");
        let frames = decode_all_frames(&body_bytes);
        assert_eq!(
            frames.len(),
            2,
            "expected [Data, Close] frames, got {frames:?}"
        );
        assert!(
            matches!(frames[0].payload, Some(pb::bidi_chunk::Payload::Data(_))),
            "first downstream frame must be Data"
        );
        assert!(
            matches!(frames[1].payload, Some(pb::bidi_chunk::Payload::Close(_))),
            "terminal downstream frame must be Close"
        );
        // §6.5: server-generated stream_id echoed on every frame.
        assert!(frames[0].stream_id.starts_with("http-bidi-"));
        assert_eq!(frames[0].stream_id, frames[1].stream_id);

        // Worker saw Open; the D4 half-close delivered Close (the EOF-Close
        // may race the worker's own Done, so don't assert full ordering).
        let mut seen = Vec::new();
        while let Ok(a) = actions.recv_timeout(std::time::Duration::from_secs(3)) {
            seen.push(a);
            if seen.len() >= 3 {
                break;
            }
        }
        assert_eq!(seen.first().map(String::as_str), Some("open"));
        assert!(
            seen.iter().any(|a| a == "close"),
            "D4 close must reach the worker, got {seen:?}"
        );
    }
