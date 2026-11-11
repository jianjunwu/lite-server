// Test moved out of the enclosing module to keep its file under the ratchet.
#[test]
    fn test_build_request_meta_payload_passthrough() {
        // build_request_meta takes raw Bytes and passes them through
        // into meta.payload byte-identical (no JSON round-trip).
        let headers = HeaderMap::new();
        let payload_bytes =
            bytes::Bytes::from_static(b"{\"prompt\": \"hello\", \"max_tokens\": 100}");
        let cx = test_cx("test-id-001", "");

        let meta = build_request_meta(&headers, payload_bytes.clone(), "/predict", &cx, None);

        assert_eq!(
            meta.payload, payload_bytes,
            "meta.payload must preserve the input bytes byte-identical"
        );
    }
