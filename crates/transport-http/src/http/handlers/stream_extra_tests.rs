// Test moved out of the enclosing module to keep its file under the ratchet.
#[test]
    fn chat_stream_state_owns_identity_and_usage() {
        let request = crate::application::ir::ChatRequest {
            stream: true,
            stream_options: Some(crate::application::ir::StreamOptions {
                include_usage: true,
            }),
            ..Default::default()
        };
        let mut state = ChatStreamState::new(&request, "echo");

        let initial: serde_json::Value = serde_json::from_slice(&state.initial_chunk()).unwrap();
        assert_eq!(initial["object"], "chat.completion.chunk");
        assert_eq!(initial["model"], "echo");
        assert_eq!(initial["choices"][0]["delta"]["role"], "assistant");

        let worker = serde_json::json!({
            "id": "backend-id",
            "created": 1,
            "model": "backend-model",
            "choices": [{
                "index": 0,
                "delta": {"role": "assistant", "content": "hi"},
                "finish_reason": "mystery"
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
        });
        let transformed = state
            .transform(&serde_json::to_vec(&worker).unwrap())
            .unwrap()
            .expect("content chunk forwards");
        let value: serde_json::Value = serde_json::from_slice(&transformed).unwrap();
        assert_eq!(value["id"], initial["id"], "the server owns the stream id");
        assert_eq!(value["model"], "echo", "the server owns the model name");
        assert!(
            value["choices"][0]["delta"].get("role").is_none(),
            "the server owns the role delta"
        );
        assert_eq!(
            value["choices"][0]["finish_reason"], "stop",
            "unknown backend reasons map to stop"
        );
        assert!(
            value.get("usage").is_none(),
            "usage is split into its own trailing chunk"
        );

        let frames = state.finish_frames();
        assert_eq!(frames.len(), 1, "only the usage-only chunk remains");
        let usage: serde_json::Value = serde_json::from_slice(&frames[0]).unwrap();
        assert_eq!(usage["choices"], serde_json::json!([]));
        assert_eq!(usage["usage"]["total_tokens"], 3);
    }

    #[test]
    fn b2_ct_normalization_missing_injects_octet_stream() {
        let mut h = HeaderMap::new();
        normalize_binary_first_frame_ct(&mut h, "m");
        assert_eq!(ct_of(&h), "application/octet-stream");
    }

    #[test]
    fn b2_ct_normalization_non_json_preserved() {
        let mut h = ct_map("image/png");
        normalize_binary_first_frame_ct(&mut h, "m");
        assert_eq!(ct_of(&h), "image/png", "payload metadata must pass through");
    }

    #[test]
    fn b2_ct_normalization_json_rewritten() {
        for ct in ["application/json", "application/vnd.api+json"] {
            let mut h = ct_map(ct);
            normalize_binary_first_frame_ct(&mut h, "m");
            assert_eq!(
                ct_of(&h),
                "application/octet-stream",
                "JSON CT with a Binary frame is contradictory — frame type wins ({ct})"
            );
        }
    }

    #[test]
    fn b2_body_kind_from_frame_type() {
        assert_eq!(FirstFrame::Json("{}".to_string()).body_kind(), "json");
        assert_eq!(
            FirstFrame::Raw(bytes::Bytes::from_static(b"\x00")).body_kind(),
            "raw"
        );
    }

    /// A client that stops draining the SSE body backpressures the bounded
    /// event channel; the send-side idle bound then reclaims the stream. The
    /// truncated stream must carry a terminal error event, not look like a
    /// clean `[DONE]` completion.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sse_send_idle_truncation_emits_terminal_error() {
        let model = "sse_send_idle_truncation";
        let endpoint = ipc_endpoint(model);
        // More chunks than the outbound channel depth, so the forwarder's
        // send blocks behind the absent reader.
        let (_worker, _actions) = spawn_decoupled_recording_worker(endpoint.clone(), 200);
        let state = ready_state_with_budgets(
            model,
            endpoint,
            Arc::new(CallbackRunner::new()),
            0.1,
            0.0,
            0.0,
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let sse = sse_infer_impl(
            state,
            model.to_string(),
            "1".to_string(),
            None,
            HeaderMap::new(),
            json_body(json!({})),
            test_cx(),
            crate::admission::AdmissionSlot::default(),
            false,
            SseFrameStyle::Legacy,
        )
        .await
        .expect("sse must open");

        // Absent reader: hold the response without polling it so the bounded
        // event channel fills and the send-side idle bound fires.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let response = sse.into_response();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("drain sse body");
        let body = String::from_utf8_lossy(&bytes);

        assert!(
            body.contains("stream closed: idle timeout"),
            "send-side idle truncation must emit a terminal error event: {body}"
        );
        assert!(
            !body.contains("[DONE]"),
            "truncation must not look like a clean completion: {body}"
        );
    }
