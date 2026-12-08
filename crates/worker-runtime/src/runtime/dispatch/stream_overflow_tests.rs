// Reorder-buffer overflow tests for the bidi command queue. A fast client
// can push chunk/close frames past the 64-command cap while the open is
// still in flight; the overflow must surface as one explicit error and the
// open must refuse to start a truncated session. Included by `mod tests` in
// stream.rs, so the panic-harness helpers are in scope.

const OVERFLOW_MESSAGE: &str = "bidi stream command queue overflowed";

/// Enqueue a frame on the socket thread without dispatching it.
fn enqueue_frame(h: &PanicHarness, request: pb::StreamRequest) {
    h.state.enqueue_stream_action(&socket_frame(request));
}

fn close_action() -> pb::stream_request::Action {
    pb::stream_request::Action::Close(pb::StreamClose {})
}

/// 65 chunks overtake the open; the open must refuse to register a session
/// that would execute a truncated conversation, and the overflow must ship
/// as one explicit error.
#[tokio::test]
async fn bidi_reorder_buffer_overflow_refuses_the_open() {
    let mut h = panic_harness(Vec::new());
    let open = stream_request("ov1", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, open.clone());
    for _ in 0..65 {
        enqueue_frame(&h, stream_request("ov1", chunk_action(b"{}")));
    }
    dispatch_socket_frame(&h, open).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
    assert!(
        !panic_registered(&h, "ov1"),
        "a truncated session must never register"
    );
    assert_reclaimed(&h, "ov1");
    assert_no_frame(&mut h.frames).await;

    // A late chunk for the dead stream keeps the explicit unknown-stream error.
    dispatch_socket_frame(&h, stream_request("ov1", chunk_action(b"{}"))).await;
    assert_eq!(
        recv_stream_error_message(&mut h.frames).await,
        "bidi stream not found"
    );

    // A cancel after the refusal is quiet and keeps the state clean.
    dispatch_socket_frame(&h, stream_request("ov1", cancel_action(None))).await;
    assert_no_frame(&mut h.frames).await;
    assert_reclaimed(&h, "ov1");

    // The worker keeps serving: a fresh bidi session runs end to end.
    drive_socket_frame(&h, stream_request("ok1", bidi_open_with_data(b"{}", &[]))).await;
    drive_panic_bidi_chunk(&h, "ok1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "echo": true }));
    drive_panic_bidi_close(&h, "ok1").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

/// Frames dispatched one by one after their enqueue observe the poisoned
/// buffer: the overflow error ships exactly once, and the late open cleans
/// up quietly behind it.
#[tokio::test]
async fn bidi_reorder_buffer_overflow_reports_exactly_once() {
    let mut h = panic_harness(Vec::new());
    let open = stream_request("ov2", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, open.clone());
    for _ in 0..70 {
        drive_socket_frame(&h, stream_request("ov2", chunk_action(b"{}"))).await;
    }

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);

    // The open arrives on the poisoned buffer: no session, no second error.
    dispatch_socket_frame(&h, open).await;
    assert_no_frame(&mut h.frames).await;
    assert!(
        !panic_registered(&h, "ov2"),
        "a truncated session must never register"
    );
    assert_reclaimed(&h, "ov2");
}

/// A cancel reclaims the poisoned buffer quietly; a close observes the
/// overflow with the one explicit error, and the open behind it cleans up
/// without registering.
#[tokio::test]
async fn bidi_reorder_buffer_overflow_is_reclaimed_by_cancel_and_close() {
    let mut h = panic_harness(Vec::new());
    let open = stream_request("ov3", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, open.clone());
    for _ in 0..65 {
        enqueue_frame(&h, stream_request("ov3", chunk_action(b"{}")));
    }

    // Cancel first: no frame, state reclaimed.
    dispatch_socket_frame(&h, stream_request("ov3", cancel_action(None))).await;
    assert_no_frame(&mut h.frames).await;
    assert_reclaimed(&h, "ov3");

    // Refill the buffer past the cap and let a close observe the overflow.
    enqueue_frame(&h, open.clone());
    for _ in 0..65 {
        enqueue_frame(&h, stream_request("ov3", chunk_action(b"{}")));
    }
    dispatch_socket_frame(&h, stream_request("ov3", close_action())).await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
    assert_no_frame(&mut h.frames).await;

    // The open behind the close finds the poison: it cleans up quietly
    // (the error already reached the core) and never registers.
    dispatch_socket_frame(&h, open).await;
    assert_no_frame(&mut h.frames).await;
    assert!(
        !panic_registered(&h, "ov3"),
        "a truncated session must never register"
    );
    assert_reclaimed(&h, "ov3");
}

/// The buffer overflows in the window between the open's registration and
/// its queue detach: the open must reclaim the just-registered entry and
/// surface the one error without ever starting a session. An OS thread
/// holds the pending lock across the window so the interleaving is
/// deterministic; the poison is inserted directly, the way an overflowing
/// enqueue would shape it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bidi_open_racing_an_overflow_reclaims_the_registration() {
    let mut h = panic_harness(Vec::new());
    let open = stream_request("ov9", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, open.clone());
    let state = Arc::clone(&h.state);
    let outbound = h.outbound.clone();
    let dispatch = tokio::spawn(async move {
        let _ = std::panic::AssertUnwindSafe(state.handle(&outbound, socket_frame(open)))
            .catch_unwind()
            .await;
    });

    let spinner_state = Arc::clone(&h.state);
    let spinner = std::thread::spawn(move || {
        let mut pending = spinner_state
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Wait for the registration (visible in the stream table) while
        // holding the pending lock, so the open is parked at its queue
        // detach; then poison the buffer inside the window.
        let registration_deadline =
            std::time::Instant::now() + Duration::from_secs(5);
        while !spinner_state
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key("ov9")
        {
            assert!(
                std::time::Instant::now() < registration_deadline,
                "open did not register while the pending lock was held"
            );
            std::thread::yield_now();
        }
        pending.insert(
            "ov9".to_string(),
            PendingCommands::Overflowed { error_sent: false },
        );
    });
    spinner.join().expect("poison spinner");
    dispatch.await.expect("open dispatch");

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
    assert!(
        !panic_registered(&h, "ov9"),
        "a truncated session must never register"
    );
    assert_reclaimed(&h, "ov9");
    assert_no_frame(&mut h.frames).await;
}

/// Same race, but a frame already observed the overflow: the open reclaims
/// the registration quietly and must not ship a second error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bidi_open_racing_a_reported_overflow_ships_no_second_error() {
    let mut h = panic_harness(Vec::new());
    let open = stream_request("ov9", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, open.clone());
    let state = Arc::clone(&h.state);
    let outbound = h.outbound.clone();
    let dispatch = tokio::spawn(async move {
        let _ = std::panic::AssertUnwindSafe(state.handle(&outbound, socket_frame(open)))
            .catch_unwind()
            .await;
    });

    let spinner_state = Arc::clone(&h.state);
    let spinner = std::thread::spawn(move || {
        let mut pending = spinner_state
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let registration_deadline =
            std::time::Instant::now() + Duration::from_secs(5);
        while !spinner_state
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key("ov9")
        {
            assert!(
                std::time::Instant::now() < registration_deadline,
                "open did not register while the pending lock was held"
            );
            std::thread::yield_now();
        }
        pending.insert(
            "ov9".to_string(),
            PendingCommands::Overflowed { error_sent: true },
        );
    });
    spinner.join().expect("poison spinner");
    dispatch.await.expect("open dispatch");

    assert_no_frame(&mut h.frames).await;
    assert!(
        !panic_registered(&h, "ov9"),
        "a truncated session must never register"
    );
    assert_reclaimed(&h, "ov9");
}
