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

    // Cancel first: no frame, and the open that runs behind it abandons
    // without registering.
    dispatch_socket_frame(&h, stream_request("ov3", cancel_action(None))).await;
    assert_no_frame(&mut h.frames).await;
    dispatch_socket_frame(&h, open).await;
    assert_no_frame(&mut h.frames).await;
    assert_reclaimed(&h, "ov3");

    // Refill the buffer past the cap under a fresh id and let a close observe
    // the overflow. Reusing "ov3" would still carry the cancel that the
    // undispatched open never consumed.
    let second_open = stream_request("ov4", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, second_open.clone());
    for _ in 0..65 {
        enqueue_frame(&h, stream_request("ov4", chunk_action(b"{}")));
    }
    dispatch_socket_frame(&h, stream_request("ov4", close_action())).await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
    assert_no_frame(&mut h.frames).await;

    // The open behind the close finds the poison: it cleans up quietly
    // (the error already reached the core) and never registers.
    dispatch_socket_frame(&h, second_open).await;
    assert_no_frame(&mut h.frames).await;
    assert!(
        !panic_registered(&h, "ov4"),
        "a truncated session must never register"
    );
    assert_reclaimed(&h, "ov4");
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
        // Wait for the open's in-flight mark to clear while holding the
        // pending lock: the mark clears only after the registration lands
        // and immediately before the buffer flush, so the open is parked at
        // its queue detach. (Polling the stream table here would invert the
        // streams-then-pending lock order the flush uses.)
        let registration_deadline =
            std::time::Instant::now() + Duration::from_secs(5);
        while spinner_state
            .opening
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

/// A buffer that exactly fills the session command channel (16) drains
/// without loss: every chunk reaches `on_chunk` and the session closes
/// cleanly.
#[tokio::test]
async fn bidi_open_delivers_a_full_session_buffer() {
    let mut h = panic_harness(Vec::new());
    let open = stream_request("fill16", bidi_open_with_data(b"{}", &[]));
    enqueue_frame(&h, open.clone());
    for _ in 0..16 {
        enqueue_frame(&h, stream_request("fill16", chunk_action(b"{}")));
    }
    dispatch_socket_frame(&h, open).await;

    for _ in 0..16 {
        assert_eq!(recv_chunk(&mut h.frames).await, json!({ "echo": true }));
    }
    drive_panic_bidi_close(&h, "fill16").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

/// The reorder buffer's 64-command cap is larger than the session command
/// channel (16): a buffer that would not fit must surface one explicit error
/// and reclaim the session instead of silently dropping the tail and running
/// a truncated conversation.
#[tokio::test]
async fn bidi_open_refuses_when_the_session_buffer_overflows() {
    for chunks in [17usize, 64] {
        let stream_id = format!("sess-over-{chunks}");
        let mut h = panic_harness(Vec::new());
        let open = stream_request(&stream_id, bidi_open_with_data(b"{}", &[]));
        enqueue_frame(&h, open.clone());
        for _ in 0..chunks {
            enqueue_frame(&h, stream_request(&stream_id, chunk_action(b"{}")));
        }
        dispatch_socket_frame(&h, open).await;

        let error = recv_stream_error(&mut h.frames).await;
        assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
        assert!(
            !panic_registered(&h, &stream_id),
            "a session whose buffer cannot be delivered must never run"
        );
        assert_reclaimed(&h, &stream_id);
        assert_no_frame(&mut h.frames).await;
    }
}

/// A full command channel on an already-registered session reports one
/// explicit error and cancels the session instead of silently dropping the
/// frame that did not fit.
#[tokio::test]
async fn bidi_registered_session_channel_full_reports_once_and_cancels() {
    let mut h = panic_harness(Vec::new());
    let cancellation = Cancellation::default();
    let (commands, held_rx) = mpsc::channel::<BidiCommand>(16);
    for _ in 0..16 {
        commands.try_send(BidiCommand::Close).expect("buffer has room");
    }
    h.state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(
            "full".to_string(),
            ActiveStream::Bidi {
                cancellation: cancellation.clone(),
                commands,
            },
        );

    // The socket thread queued this chunk before the frame task runs; the
    // delivery finds the channel full.
    let request = stream_request("full", chunk_action(b"{}"));
    h.state.enqueue_stream_action(&socket_frame(request.clone()));
    h.state.handle_stream(request, &h.outbound).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
    assert!(cancellation.is_cancelled(), "the dead session is reclaimed");
    assert_reclaimed(&h, "full");
    assert_no_frame(&mut h.frames).await;
    // The held receiver keeps the channel alive; the runtime must not have
    // queued a partial tail after the overflow error.
    assert_eq!(held_rx.len(), 16);
}

/// A close frame for a live session whose buffer poisoned behind it must
/// observe the overflow: one explicit error, then the session is reclaimed
/// like a cancel (no terminal frame).
#[tokio::test]
async fn bidi_close_observes_a_poisoned_buffer_and_cancels() {
    let mut h = panic_harness(Vec::new());
    // Register the session first, so the close frame targets a live Bidi
    // stream rather than the still-opening path.
    h.state
        .handle_stream(
            stream_request("poison-close", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;
    assert!(panic_registered(&h, "poison-close"));

    // 65 chunk frames are queued on the socket thread but their tasks have
    // not run yet: the buffer hits its cap.
    for _ in 0..65 {
        enqueue_frame(&h, stream_request("poison-close", chunk_action(b"{}")));
    }
    dispatch_socket_frame(&h, stream_request("poison-close", close_action())).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], OVERFLOW_MESSAGE);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    assert_reclaimed(&h, "poison-close");
    assert_no_frame(&mut h.frames).await;
}

/// Two concurrent flushers must not reorder the socket thread's enqueue
/// order: taking a batch and delivering it are one critical section, and
/// delivery is non-blocking so the lock cannot deadlock.
#[test]
fn bidi_concurrent_flushes_keep_socket_order() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const COMMANDS: u32 = 10_000;
    let h = panic_harness(Vec::new());
    let state = Arc::clone(&h.state);
    let (commands, mut rx) = mpsc::channel::<BidiCommand>(COMMANDS as usize + 1024);
    state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(
            "order".to_string(),
            ActiveStream::Bidi {
                cancellation: Cancellation::default(),
                commands,
            },
        );

    let producer_done = Arc::new(AtomicBool::new(false));
    let flushers: Vec<_> = (0..4)
        .map(|_| {
            let state = Arc::clone(&state);
            let done = Arc::clone(&producer_done);
            std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) || pending_present(&state) {
                    state.flush_pending_commands("order");
                    std::thread::yield_now();
                }
            })
        })
        .collect();

    let producer_state = Arc::clone(&state);
    let producer_done_flag = Arc::clone(&producer_done);
    let producer = std::thread::spawn(move || {
        for seq in 0..COMMANDS {
            // Keep the reorder buffer below its overflow cap (the point of
            // this test is ordering, not overflow); a real socket thread
            // would simply block on the wire.
            loop {
                let congested = producer_state
                    .pending_commands
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get("order")
                    .map(|pending| {
                        matches!(pending, PendingCommands::Queue(queue) if queue.len() >= 32)
                    })
                    .unwrap_or(false);
                if !congested {
                    break;
                }
                std::thread::sleep(Duration::from_micros(50));
            }
            producer_state.enqueue_stream_action(&socket_frame(stream_request(
                "order",
                chunk_action(&seq.to_be_bytes()),
            )));
            std::thread::yield_now();
        }
        producer_done_flag.store(true, Ordering::Release);
    });

    let consumer = std::thread::spawn(move || {
        // Ordering, not throughput, is the invariant. Compile-heavy test
        // processes can starve these OS threads on shared CI runners.
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        let mut previous = None;
        for _ in 0..COMMANDS {
            let command = loop {
                match rx.try_recv() {
                    Ok(command) => break command,
                    Err(mpsc::error::TryRecvError::Empty) => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "timed out waiting for commands queued by the socket thread"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        panic!("command channel closed with commands outstanding")
                    }
                }
            };
            let BidiCommand::Chunk(chunk) = command else {
                panic!("unexpected close command in the ordering test");
            };
            let seq = u32::from_be_bytes(chunk.data[..4].try_into().expect("four bytes"));
            if let Some(previous) = previous {
                assert!(
                    seq > previous,
                    "flush reordered the socket order: {previous} then {seq}"
                );
            }
            previous = Some(seq);
        }
    });

    producer.join().expect("producer");
    for flusher in flushers {
        flusher.join().expect("flusher");
    }
    consumer.join().expect("consumer failed while draining commands");
}

fn pending_present(state: &Arc<RuntimeState<PanicProbe>>) -> bool {
    !state
        .pending_commands
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_empty()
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
        while spinner_state
            .opening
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
