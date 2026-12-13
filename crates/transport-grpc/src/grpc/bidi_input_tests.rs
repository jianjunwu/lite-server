// Bidi client-input send failures. Included inside `request_metrics_tests`
// so the focused bidi fixtures and request builders are shared.

    /// Frame one client→server `BidiChunk` in the gRPC message envelope.
    fn frame_bidi_chunk(chunk: &pb::BidiChunk) -> Bytes {
        use bytes::BufMut;
        let msg = chunk.encode_to_vec();
        let mut framed = bytes::BytesMut::with_capacity(5 + msg.len());
        framed.put_u8(0); // uncompressed
        framed.put_u32(msg.len() as u32);
        framed.extend_from_slice(&msg);
        framed.freeze()
    }

    /// Client bidi request stream that keeps the sender open after the
    /// opening frame so a test can feed further chunks mid-session.
    fn bidi_request_channel(
        model: &str,
    ) -> (
        mpsc::Sender<Result<Bytes, std::io::Error>>,
        Request<Streaming<pb::BidiChunk>>,
    ) {
        let open = pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
                model_name: model.to_string(),
                version: "1".to_string(),
                initial_data: Bytes::from_static(b"{}"),
                sequence_id: None,
                headers: HashMap::new(),
            })),
        };
        let (body_tx, body_rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(8);
        body_tx
            .try_send(Ok(frame_bidi_chunk(&open)))
            .expect("send open frame");
        let body = axum::body::Body::from_stream(ReceiverStream::new(body_rx));
        let mut codec = tonic::codec::ProstCodec::<pb::BidiChunk, pb::BidiChunk>::default();
        let streaming = tonic::Streaming::new_request(
            tonic::codec::Codec::decoder(&mut codec),
            body,
            None,
            None,
        );
        (body_tx, Request::new(streaming))
    }

    /// PAIR worker that receives the stream Open, then exits (dropping its
    /// socket). Later sends from the core fail with EAGAIN, which must surface
    /// as a failed input forward rather than a silent drop.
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
                    std::thread::sleep(Duration::from_millis(200));
                    let _ = seen_tx.send(());
                    return;
                }
            }
        });
        seen_rx
    }

    /// A client input chunk whose worker send fails must terminate the
    /// response stream with a non-OK status, never a clean EOF (the worker
    /// would otherwise wait for input that was silently dropped).
    #[tokio::test]
    async fn bidi_input_send_failure_ends_stream_with_non_ok_status() {
        use tokio_stream::StreamExt;

        let model = "bidi_input_send_fail";
        let endpoint = metric_test_endpoint(model);
        let open_seen = spawn_open_then_exit_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let (body_tx, request) = bidi_request_channel(model);
        let resp = service.bidi_stream(request).await.expect("bidi must open");
        let mut s = resp.into_inner();

        open_seen
            .recv_timeout(Duration::from_secs(3))
            .expect("worker must consume Open before its socket goes away");

        // The worker peer is gone: this chunk cannot reach it.
        let data = pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                data: Bytes::from_static(b"hello"),
            })),
        };
        body_tx
            .send(Ok(frame_bidi_chunk(&data)))
            .await
            .expect("feed input chunk");

        let item = tokio::time::timeout(Duration::from_secs(5), s.next())
            .await
            .expect("a rejected input send must terminate the stream promptly")
            .expect("the stream must yield a terminal item");
        let status = item.expect_err("terminal item must be an error status, not Ok/EOF");
        assert_ne!(
            status.code(),
            tonic::Code::Ok,
            "a rejected input send must not end the stream cleanly: {status:?}"
        );
    }

    /// A client that stops draining the bidi response stream blocks the
    /// forwarder's bounded send; the send-side idle must end the stream with
    /// an Err(Status) item rather than a dropped sender (clean EOF).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bidi_send_idle_ends_stream_with_deadline_status() {
        use tokio_stream::StreamExt;

        let model = "bidi_send_idle";
        let endpoint = metric_test_endpoint(model);
        // More chunks than the outbound channel depth, so the forwarder
        // blocks behind the absent reader.
        let _worker = spawn_burst_stream_worker(endpoint.clone(), 200);
        // Keep the engine's per-stream channel deep enough for the burst:
        // at the default depth (64) the engine's consumer-too-slow overflow
        // truncation can reach the handler before the send-side idle does,
        // turning the expected idle status into a sanitized worker error.
        let service = ready_service_with_worker_idle_and_channel(
            model,
            endpoint,
            Some(Duration::from_millis(100)),
            Some(512),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Keep the request body sender alive so the incoming forwarder stays
        // parked after the opening frame.
        let (_body_tx, request) = bidi_request_channel(model);
        let mut stream = service
            .bidi_stream(request)
            .await
            .expect("bidi must open")
            .into_inner();

        // Absent reader: fill the bounded outbound channel so the forwarder
        // blocks in its send; the idle bound then fires on the send side.
        tokio::time::sleep(Duration::from_millis(300)).await;

        let mut items: Vec<Result<pb::BidiChunk, tonic::Status>> = Vec::new();
        while let Ok(Some(item)) = tokio::time::timeout(Duration::from_secs(4), stream.next()).await
        {
            items.push(item);
        }
        let ok_chunks = items.iter().filter(|item| item.is_ok()).count();
        assert!(
            ok_chunks >= 8,
            "worker chunks should have filled the outbound channel first: {items:?}"
        );
        let last = items.last().expect("stream should yield items");
        let status = match last {
            Err(status) => status,
            Ok(_) => panic!("send-side idle must end with Err(Status): {items:?}"),
        };
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "items: {items:?}");
        assert!(
            status.message().contains("stream closed: idle timeout"),
            "items: {items:?}"
        );
    }
