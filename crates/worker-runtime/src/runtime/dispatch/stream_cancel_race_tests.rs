// Cancel-before-open races for non-bidi stream shapes. The socket thread
// marks every stream open in flight before the per-frame tasks run, so a
// cancel that lands first must reach the open instead of being dropped.
// Included by `mod tests` in stream.rs, so the shared harness is in scope.

/// Enqueue a stream frame on the socket thread without dispatching it.
fn enqueue_stream_frame(h: &Harness, request: &pb::StreamRequest) {
    h.state.enqueue_stream_action(&pb::Request {
        uid: String::new(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(request.clone())),
    });
}

/// The session table, the in-flight open marks, and the reorder buffer must
/// all be empty for the abandoned id.
fn assert_clean(h: &Harness, stream_id: &str) {
    assert!(!registered(h, stream_id), "no session may register");
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "the abandoned open must consume its in-flight mark"
    );
    assert!(
        h.state
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(stream_id)
            .is_none(),
        "the cancel must reclaim any buffered frames"
    );
}

/// Socket-thread order: the uni open is marked in flight, then the cancel
/// task runs before the open task registers its session.
#[tokio::test]
async fn cancel_before_uni_open_never_calls_stream_predict() {
    let mut h = harness();
    let open = stream_request("s-uni", open_action(json!({}), false, false));
    enqueue_stream_frame(&h, &open);
    h.state
        .handle_stream(
            stream_request("s-uni", cancel_action(None)),
            &h.outbound,
        )
        .await;

    h.state.handle_stream(open, &h.outbound).await;

    assert_eq!(
        h.stream_predict_calls.load(Ordering::SeqCst),
        0,
        "a cancel that beat the registration must not start the backend stream"
    );
    assert_clean(&h, "s-uni");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn cancel_before_decoupled_open_never_calls_predict_decoupled() {
    let mut h = harness();
    let open = stream_request("s-dec", open_action(json!({}), true, false));
    enqueue_stream_frame(&h, &open);
    h.state
        .handle_stream(
            stream_request("s-dec", cancel_action(None)),
            &h.outbound,
        )
        .await;

    h.state.handle_stream(open, &h.outbound).await;

    assert_eq!(
        h.predict_decoupled_calls.load(Ordering::SeqCst),
        0,
        "a cancel that beat the registration must not start predict_decoupled"
    );
    assert_clean(&h, "s-dec");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn cancel_before_openai_open_never_calls_chat_stream() {
    let mut h = harness();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from_static(br#"{"messages": []}"#),
        meta: Some(open_meta(Some("chat"), None)),
        decoupled: None,
        bidi: None,
    });
    let open = stream_request("s-openai", action);
    enqueue_stream_frame(&h, &open);
    h.state
        .handle_stream(
            stream_request("s-openai", cancel_action(None)),
            &h.outbound,
        )
        .await;

    h.state.handle_stream(open, &h.outbound).await;

    assert_eq!(
        h.chat_stream_calls.load(Ordering::SeqCst),
        0,
        "a cancel that beat the registration must not start the typed stream"
    );
    assert_clean(&h, "s-openai");
    assert_no_frame(&mut h.frames).await;
}

/// The predict-once fallback never registers a session; a cancel that beat
/// it must still suppress the backend run and leave no mark behind. The
/// fallback probe records its data hooks, so an empty event log proves no
/// user code ran.
#[tokio::test]
async fn cancel_before_predict_fallback_never_runs_the_pipeline() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );
    let open = stream_request("s-fallback", open_action(json!({}), false, false));
    h.state.enqueue_stream_action(&pb::Request {
        uid: String::new(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(open.clone())),
    });
    h.state
        .handle_stream(
            stream_request("s-fallback", cancel_action(None)),
            &h.outbound,
        )
        .await;

    h.state.handle_stream(open, &h.outbound).await;

    assert_eq!(*events.lock().unwrap(), Vec::<String>::new());
    assert!(
        h.state
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
    assert!(
        h.state
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
    assert_no_frame(&mut h.frames).await;
}

/// A grace cancel whose window expires before a non-bidi open registers must
/// not be lost: the expiry marks the pending open cancelled, so the open
/// abandons without starting the backend.
#[tokio::test]
async fn grace_cancel_expiry_cancels_a_pending_non_bidi_open() {
    let mut h = harness();
    let open = stream_request("s-grace", open_action(json!({}), false, false));
    enqueue_stream_frame(&h, &open);

    h.state.expire_grace_cancel("s-grace").await;

    assert_eq!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get("s-grace")
            .copied(),
        Some(OpeningMark::Cancelled),
        "the expiry must leave a cancel for the in-flight open"
    );

    h.state.handle_stream(open, &h.outbound).await;

    assert_eq!(
        h.stream_predict_calls.load(Ordering::SeqCst),
        0,
        "a grace cancel that expired before registration must not start the backend"
    );
    assert_clean(&h, "s-grace");
    assert_no_frame(&mut h.frames).await;
}

/// The grace window keeps its bidi exemption: an in-flight bidi open is not
/// marked cancelled. The core evicts those sessions client-side.
#[tokio::test]
async fn grace_cancel_expiry_leaves_a_pending_bidi_open_alone() {
    let h = harness();
    let open = stream_request("s-bidi-grace", open_action(json!({}), false, true));
    enqueue_stream_frame(&h, &open);

    h.state.expire_grace_cancel("s-bidi-grace").await;

    assert_eq!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get("s-bidi-grace")
            .copied(),
        Some(OpeningMark::Pending { bidi: true }),
        "a pending bidi open keeps its exemption"
    );
}
