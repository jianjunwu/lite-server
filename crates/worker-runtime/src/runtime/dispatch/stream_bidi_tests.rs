// Bidi protocol parity tests: chunk content-type dispatch, unknown-session
// errors, and the chunk-beats-open race. Split out of stream_tests.rs to
// keep both files under the line ratchet. Included by `mod tests` in
// stream.rs after stream_fallback_tests.rs, so the shared harness is in
// scope.

/// Bidi open with explicit payload bytes and meta headers.
fn bidi_open_with_data(data: &[u8], headers: &[(&str, &str)]) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::copy_from_slice(data),
        meta: Some(pb::RequestMeta {
            headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            ..Default::default()
        }),
        decoupled: None,
        bidi: Some(true),
    })
}

fn chunk_action(data: &[u8]) -> pb::stream_request::Action {
    pb::stream_request::Action::Chunk(pb::StreamChunk {
        data: Bytes::copy_from_slice(data),
    })
}

/// Mimic the socket thread's in-order queueing for one frame.
fn socket_enqueue(h: &Harness, request: &pb::StreamRequest) {
    h.state.enqueue_stream_action(&pb::Request {
        uid: String::new(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(request.clone())),
    });
}

/// Receive a StreamError frame and return its raw message (the
/// "bidi stream not found" error is a plain string, not a JSON body).
async fn recv_stream_error_message(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) -> String {
    match recv_frame(frames).await.payload {
        Some(pb::response::Payload::Stream(stream)) => match stream.payload {
            Some(pb::stream_response::Payload::Error(error)) => error.message,
            other => panic!("expected an error frame, got {other:?}"),
        },
        other => panic!("expected a stream frame, got {other:?}"),
    }
}

/// Wait until the session task has reclaimed the stream (remove_stream runs
/// just after on_stream_close, so a late frame driven immediately after the
/// close signal could otherwise still find the session registered).
async fn wait_unregistered(h: &Harness, stream_id: &str) {
    for _ in 0..250 {
        if !registered(h, stream_id) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("stream {stream_id} was not reclaimed");
}

fn pending_len(h: &Harness, stream_id: &str) -> usize {
    match h
        .state
        .pending_commands
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(stream_id)
    {
        Some(PendingCommands::Queue(queue)) => queue.len(),
        Some(PendingCommands::Overflowed { .. }) => 1,
        None => 0,
    }
}

// ===== Unknown / closed sessions: explicit error, never a silent buffer ====

#[tokio::test]
async fn bidi_chunk_for_an_unknown_stream_is_an_explicit_error() {
    let mut h = harness();
    drive(&h, stream_request("nx", chunk_action(b"{}"))).await;

    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(
        pending_len(&h, "nx"),
        0,
        "a rejected chunk must not linger in the pending queue"
    );
}

#[tokio::test]
async fn bidi_chunk_after_close_is_an_explicit_error() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
    drive_bidi_close(&h, "b1").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    wait_unregistered(&h, "b1").await;

    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
}

#[tokio::test]
async fn chunk_for_a_uni_stream_is_an_explicit_error() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "release"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    // Python parity: the chunk is rejected, the uni stream is untouched.
    drive(&h, stream_request("s1", chunk_action(b"{}"))).await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(pending_len(&h, "s1"), 0);

    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn bidi_close_for_an_unknown_stream_is_a_quiet_no_op() {
    let mut h = harness();
    drive(
        &h,
        stream_request("nx", pb::stream_request::Action::Close(pb::StreamClose {})),
    )
    .await;

    assert_no_frame(&mut h.frames).await;
    assert_eq!(
        pending_len(&h, "nx"),
        0,
        "a close for an unknown stream must not linger in the pending queue"
    );
}

#[tokio::test]
async fn bidi_chunk_after_a_rejected_open_is_an_explicit_error() {
    let mut h = harness();
    // The open payload is malformed: the open fails before any session
    // exists, so a later chunk is unknown, not queued.
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{oops", &[])),
            &h.outbound,
        )
        .await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "invalid_request_error");

    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
}

#[tokio::test]
async fn bidi_chunk_after_a_backend_rejected_open_is_an_explicit_error() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-fail", "1")])),
            &h.outbound,
        )
        .await;
    let error = recv_stream_error(&mut h.frames).await;
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("bidi rejected"),
        "{error}"
    );

    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
}

// ===== The chunk-beats-open race keeps queueing (characterization) =========

#[tokio::test]
async fn bidi_chunk_that_beats_the_open_is_queued_not_rejected() {
    let mut h = harness();
    // Socket-thread order: open, then chunk — but the chunk's task runs
    // first, before the open registered its session.
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[]));
    let chunk = stream_request("b1", chunk_action(b"{\"n\": 1}"));
    socket_enqueue(&h, &open);
    socket_enqueue(&h, &chunk);

    h.state.handle_stream(chunk, &h.outbound).await;
    assert_no_frame(&mut h.frames).await;
    h.state.handle_stream(open, &h.outbound).await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
    drive_bidi_close(&h, "b1").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn bidi_close_that_beats_the_open_still_closes_cleanly() {
    let mut h = harness();
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[]));
    let close = stream_request("b1", pb::stream_request::Action::Close(pb::StreamClose {}));
    socket_enqueue(&h, &open);
    socket_enqueue(&h, &close);

    h.state.handle_stream(close, &h.outbound).await;
    assert!(
        !registered(&h, "b1"),
        "a close for an opening stream must not cancel it"
    );
    h.state.handle_stream(open, &h.outbound).await;

    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_eq!(*h.bidi_close_calls.lock().unwrap(), 1);
}

// ===== Malformed JSON chunks terminate the session (Python parity) =========

#[tokio::test]
async fn bidi_malformed_json_chunk_terminates_the_session() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-close", "1")])),
            &h.outbound,
        )
        .await;

    drive_bidi_data(&h, "b1", "{oops").await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(error["error"]["code"], "invalid_json");
    assert_eq!(error["error"]["param"], Value::Null);
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("invalid JSON in request body:"),
        "{error}"
    );

    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        1,
        "on_close stays balanced on a parse failure"
    );
    wait_unregistered(&h, "b1").await;
    // No echo, no quiet on_close final chunk, no Done.
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_malformed_json_chunk_on_error_override_ships_the_replacement() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "recovered"}),
        false,
        None,
    )]);
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;

    drive_bidi_data(&h, "b1", "{oops").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "recovered"}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "a recovered parse failure passes no tokens (Python parity)"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        1,
        "on_close stays balanced behind an on_error override"
    );
    assert_eq!(recorded(&events), vec!["on_error"]);
    wait_unregistered(&h, "b1").await;
    assert_no_frame(&mut h.frames).await;
}

// ===== Chunk payload dispatch under the open's content type ================

#[tokio::test]
async fn bidi_json_chunk_is_parsed_and_keeps_the_raw_bytes() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;

    drive_bidi_data(&h, "b1", "{\"n\": 1}").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));

    let chunks = h.bidi_chunks.lock().unwrap();
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].payload, InboundPayload::Json(json!({"n": 1})));
    assert_eq!(
        chunks[0].data.as_ref(),
        b"{\"n\": 1}",
        "the original wire bytes are preserved alongside the parsed payload"
    );
}

#[tokio::test]
async fn bidi_empty_chunk_parses_as_an_empty_object() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;

    drive_bidi_data(&h, "b1", "").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));

    let chunks = h.bidi_chunks.lock().unwrap();
    assert_eq!(chunks[0].payload, InboundPayload::Json(json!({})));
    assert!(chunks[0].data.is_empty());
}

#[tokio::test]
async fn bidi_chunk_stays_raw_for_a_non_json_open() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_data(b"open", &[("content-type", "application/octet-stream")]),
            ),
            &h.outbound,
        )
        .await;

    // Not valid JSON: a raw session must deliver the bytes untouched
    // instead of dying as a 400 stream error.
    let raw: &[u8] = &[0, 159, 146, 150];
    drive(&h, stream_request("b1", chunk_action(raw))).await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));

    let chunks = h.bidi_chunks.lock().unwrap();
    assert_eq!(chunks.len(), 1);
    assert!(
        matches!(
            &chunks[0].payload,
            InboundPayload::Raw { bytes, .. } if bytes.as_ref() == raw
        ),
        "a non-JSON open keeps chunks as raw bytes: {:?}",
        chunks[0].payload
    );
    assert_eq!(chunks[0].data.as_ref(), raw);
}

#[tokio::test]
async fn bidi_framing_content_type_keeps_the_json_default() {
    let mut h = harness();
    // h2 bidi clients POST with the LPM framing type; it names the
    // transport, not the payload, so open and chunk both parse as JSON
    // (Python `_payload_content_type` parity).
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_data(b"{\"init\": 1}", &[("content-type", "application/x-lite-bidi")]),
            ),
            &h.outbound,
        )
        .await;
    drive_bidi_data(&h, "b1", "{\"chunk\": 1}").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));

    let opens = h.bidi_opens.lock().unwrap();
    assert_eq!(opens[0].payload, InboundPayload::Json(json!({"init": 1})));
    let chunks = h.bidi_chunks.lock().unwrap();
    assert_eq!(chunks[0].payload, InboundPayload::Json(json!({"chunk": 1})));
}

// ===== In-flight mark lifecycle ============================================

#[tokio::test]
async fn bidi_open_marks_in_flight_until_the_session_registers() {
    let mut h = harness();
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[]));
    socket_enqueue(&h, &open);
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key("b1"),
        "the socket thread marks a bidi open in flight"
    );

    h.state.handle_stream(open, &h.outbound).await;
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "registration clears the in-flight mark"
    );

    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
    drive_bidi_close(&h, "b1").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn bidi_open_failure_clears_the_in_flight_mark() {
    let mut h = harness();
    // Socket-thread order: the open is marked in flight, then the backend
    // rejects it before any session registers.
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-fail", "1")]));
    socket_enqueue(&h, &open);
    h.state.handle_stream(open, &h.outbound).await;
    let error = recv_stream_error(&mut h.frames).await;
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("bidi rejected"),
        "{error}"
    );

    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "a failed open must not leave an in-flight mark"
    );
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
}

#[tokio::test]
async fn malformed_open_payload_clears_the_in_flight_mark() {
    let mut h = harness();
    let open = stream_request("b1", bidi_open_with_data(b"{oops", &[]));
    socket_enqueue(&h, &open);
    h.state.handle_stream(open, &h.outbound).await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "invalid_request_error");

    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "a parse-rejected open must not leave an in-flight mark"
    );
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
}

#[tokio::test]
async fn non_bidi_open_clears_a_stale_in_flight_mark() {
    let mut h = harness();
    // A bidi open is marked, but the id resolves to a uni stream (the core
    // never does this; the cleanup is defensive).
    let bidi_open = stream_request("s1", bidi_open_with_data(b"{}", &[]));
    socket_enqueue(&h, &bidi_open);
    spawn_open(&h, "s1", json!({"gate": "release"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "a non-bidi open clears the in-flight mark"
    );

    drive(&h, stream_request("s1", chunk_action(b"{}"))).await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );

    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn cancel_that_beats_a_bidi_open_never_starts_the_session() {
    let mut h = harness();
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[]));
    // Socket-thread order: the open is accepted and marked in flight, then
    // the cancel task runs before the open task registers its session.
    socket_enqueue(&h, &open);
    h.state
        .handle_stream(stream_request("b1", cancel_action(None)), &h.outbound)
        .await;

    // The open task runs next. It must observe the earlier cancel instead of
    // registering a session the cancel already purged from the pending queue.
    h.state.handle_stream(open, &h.outbound).await;
    assert!(
        !registered(&h, "b1"),
        "a cancel before registration must not leak the bidi session"
    );
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "the abandoned open must consume its in-flight mark"
    );
    // The session never opened: no terminal frame, no close hook, and a
    // later chunk is unknown rather than queued behind a phantom session.
    assert_no_frame(&mut h.frames).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), h.closes.recv())
            .await
            .is_err(),
        "a session that never opened must not run close hooks"
    );
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
}

#[tokio::test]
async fn cancel_marks_the_in_flight_open_cancelled() {
    let mut h = harness();
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[]));
    socket_enqueue(&h, &open);
    h.state
        .handle_stream(stream_request("b1", cancel_action(None)), &h.outbound)
        .await;
    assert!(
        matches!(
            h.state
                .opening
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get("b1"),
            Some(OpeningMark::Cancelled)
        ),
        "a cancel before registration leaves the open cancelled"
    );

    // The open was never dispatched; a chunk is unknown, not queued.
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );
}

/// One synchronization point releases the open and cancel handlers together,
/// so both interleavings occur; whichever wins, the session must be gone once
/// both handlers return. Without the open-time cancel check, a cancel that
/// lands first is dropped and the session stays registered until the client
/// disconnects.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_bidi_open_and_cancel_never_leak_the_session() {
    let h = harness();
    for round in 0..64 {
        let id = format!("race-{round}");
        let open = stream_request(&id, bidi_open_with_data(b"{}", &[]));
        socket_enqueue(&h, &open);
        let gate = Arc::new(tokio::sync::Barrier::new(2));

        let open_task = {
            let state = h.state.clone();
            let outbound = h.outbound.clone();
            let gate = gate.clone();
            tokio::spawn(async move {
                gate.wait().await;
                state.handle_stream(open, &outbound).await;
            })
        };
        let cancel_task = {
            let state = h.state.clone();
            let outbound = h.outbound.clone();
            let gate = gate.clone();
            let cancel = stream_request(&id, cancel_action(None));
            tokio::spawn(async move {
                gate.wait().await;
                state.handle_stream(cancel, &outbound).await;
            })
        };
        open_task.await.expect("open task");
        cancel_task.await.expect("cancel task");

        assert!(
            !registered(&h, &id),
            "round {round}: the cancel/open race leaked the bidi session"
        );
    }
}

#[tokio::test]
async fn bidi_on_chunk_failure_runs_quiet_close_and_on_error() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_data(b"{}", &[("x-bidi-chunk-fail", "1")]),
            ),
            &h.outbound,
        )
        .await;

    drive_bidi_chunk(&h, "b1").await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "chunk failed");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        1,
        "on_close stays balanced after a model handler failure"
    );
    wait_unregistered(&h, "b1").await;
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_on_chunk_failure_on_error_override_ships_the_replacement() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "recovered"}),
        false,
        None,
    )]);
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_data(b"{}", &[("x-bidi-chunk-fail", "1")]),
            ),
            &h.outbound,
        )
        .await;

    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "recovered"}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 0);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(*h.bidi_close_calls.lock().unwrap(), 1);
    assert_eq!(recorded(&events), vec!["on_error"]);
    wait_unregistered(&h, "b1").await;
    assert_no_frame(&mut h.frames).await;
}
