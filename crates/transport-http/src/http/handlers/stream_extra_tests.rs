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
