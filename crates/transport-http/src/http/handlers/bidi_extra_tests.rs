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
        drop(body_tx); // body EOF → Close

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
        // Server-generated stream_id echoed on every frame.
        assert!(frames[0].stream_id.starts_with("http-bidi-"));
        assert_eq!(frames[0].stream_id, frames[1].stream_id);

        // Worker saw Open; the half-close delivered Close (the EOF-Close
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

    /// PAIR worker that receives the stream Open, then exits (dropping its
    /// socket). Later sends from the core fail with EAGAIN and must surface as
    /// a terminal error frame, not a clean EOF.
    fn spawn_open_then_exit_worker(endpoint: String) -> std::sync::mpsc::Receiver<()> {
        let (seen_tx, seen_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let Ok(req) = pb::Request::decode(bytes.as_slice()) else {
                    continue;
                };
                if matches!(
                    req.payload,
                    Some(pb::request::Payload::Stream(pb::StreamRequest {
                        action: Some(pb::stream_request::Action::Open(_)),
                        ..
                    }))
                ) {
                    // Close the peer before signalling: the test sends the
                    // next chunk only once the core sees the disconnect.
                    let _ = s.set_linger(0);
                    drop(s);
                    drop(ctx);
                    // Let the core's I/O thread observe the disconnect so the
                    // next send fails instead of queueing into a dead pipe.
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    let _ = seen_tx.send(());
                    return;
                }
            }
        });
        seen_rx
    }

    /// A client input chunk the worker cannot receive must terminate the
    /// response body with an in-band error frame (the h2 terminal contract),
    /// never a clean EOF that looks like a successful end of conversation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn h2_bidi_input_send_failure_emits_terminal_error_frame() {
        let model = "bidi_input_fail";
        let endpoint = ipc_endpoint(model);
        let open_seen = spawn_open_then_exit_worker(endpoint.clone());
        let state = ready_state(model, endpoint).await;
        state.registry.activate_version(model, "1").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let (body_tx, resp) = start_bidi_session(model, state).await;
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
        open_seen
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("worker must consume Open before its socket goes away");

        let data_frame = lpm::encode_frame(&pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                data: Bytes::from_static(b"hello"),
            })),
        });
        body_tx
            .send(Ok(data_frame))
            .await
            .expect("feed input chunk");

        let body_bytes = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            axum::body::to_bytes(resp.into_body(), 1 << 20),
        )
        .await
        .expect("a rejected input send must terminate the session promptly")
        .expect("drain body");
        let frames = decode_all_frames(&body_bytes);
        assert!(
            frames
                .iter()
                .any(|f| matches!(f.payload, Some(pb::bidi_chunk::Payload::Error(_)))),
            "expected a terminal error frame, got {frames:?}"
        );
    }

    /// PAIR worker: Open → `chunks` data frames, then a Done. Used to overflow
    /// the 64-slot outgoing channel so a stalled (not-reading) client wedges the
    /// forwarder's bare `tx.send`.
    fn spawn_flood_worker(
        endpoint: String,
        chunks: usize,
    ) -> (
        std::thread::JoinHandle<()>,
        std::sync::mpsc::Receiver<String>,
    ) {
        let (action_tx, action_rx) = std::sync::mpsc::channel::<String>();
        let handle = std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(10000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    let _ = s.send(
                        pb::Response {
                            uid: req.uid,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        0,
                    );
                    continue;
                };
                let mk = |payload| pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(payload),
                    })),
                    ..Default::default()
                };
                match st.action {
                    Some(pb::stream_request::Action::Open(_)) => {
                        let _ = action_tx.send("open".to_string());
                        for _ in 0..chunks {
                            let _ = s.send(
                                mk(pb::stream_response::Payload::Chunk(
                                    pb::StreamChunkResponse {
                                        data: Bytes::from_static(b"{}"),
                                        is_final: false,
                                    },
                                ))
                                .encode_to_vec(),
                                0,
                            );
                        }
                        let _ = s.send(
                            mk(pb::stream_response::Payload::Done(pb::StreamDone::default()))
                                .encode_to_vec(),
                            0,
                        );
                    }
                    Some(pb::stream_request::Action::Chunk(_)) => {
                        let _ = action_tx.send("chunk".to_string());
                    }
                    Some(pb::stream_request::Action::Close(_)) => {
                        let _ = action_tx.send("close".to_string());
                    }
                    Some(pb::stream_request::Action::Cancel(_)) => {
                        let _ = action_tx.send("cancel".to_string());
                    }
                    None => {}
                }
            }
        });
        (handle, action_rx)
    }

    /// PAIR worker: Open → ONE chunk, then stall (no Done / close) — for the
    /// client-disconnect (cancel) test: the forwarder reaches tx.send with the
    /// downstream already dropped → send Err → break(cancel), without waiting
    /// out the idle reclaim.
    fn spawn_stall_chunk_worker(endpoint: String) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    let _ = s.send(
                        pb::Response {
                            uid: req.uid,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        0,
                    );
                    continue;
                };
                if !matches!(st.action, Some(pb::stream_request::Action::Open(_))) {
                    continue;
                }
                let chunk = pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(pb::stream_response::Payload::Chunk(
                            pb::StreamChunkResponse {
                                data: Bytes::from_static(b"{}"),
                                is_final: false,
                            },
                        )),
                    })),
                    ..Default::default()
                };
                let _ = s.send(chunk.encode_to_vec(), 0);
                // STALL: send no Done / close.
            }
        })
    }

    #[test]
    fn bidi_is_json_missing_ct_is_true() {
        assert!(bidi_initial_data_is_json(&HeaderMap::new()));
    }

    #[test]
    fn bidi_is_json_framing_ct_is_true() {
        assert!(bidi_initial_data_is_json(&ct_header(
            "application/x-lite-bidi"
        )));
    }

    #[test]
    fn bidi_is_json_framing_ct_with_params_is_true() {
        assert!(bidi_initial_data_is_json(&ct_header(
            "application/x-lite-bidi; charset=utf-8"
        )));
    }

    #[test]
    fn bidi_is_json_application_json_is_true() {
        assert!(bidi_initial_data_is_json(&ct_header("application/json")));
    }

    #[test]
    fn bidi_is_json_suffix_json_is_true() {
        assert!(bidi_initial_data_is_json(&ct_header(
            "application/vnd.api+json"
        )));
    }

    #[test]
    fn bidi_is_json_image_png_is_false() {
        assert!(!bidi_initial_data_is_json(&ct_header("image/png")));
    }

    #[test]
    fn bidi_is_json_octet_stream_is_false() {
        assert!(!bidi_initial_data_is_json(&ct_header(
            "application/octet-stream"
        )));
    }

    #[test]
    fn bidi_is_json_malformed_ct_is_false() {
        assert!(!bidi_initial_data_is_json(&ct_header(
            "not-a-valid/content-type!!!"
        )));
    }
