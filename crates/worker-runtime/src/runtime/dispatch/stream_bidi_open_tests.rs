// Bidi open-phase failure parity tests: a `Backend::bidi` rejection or a
// failed `on_open` must run Python's full `_handle_stream_error` sequence —
// on_error/map_error hooks, an override shipped as the final chunk followed
// by Done with zero tokens (otherwise the structured StreamError), and
// on_stream_close("error"). Neither path completed an `on_open`, so no quiet
// on_close balances the session (Python passes no extra_cleanup there).
// Included by `mod tests` in stream.rs after stream_open_parse_tests.rs, so
// the shared harness is in scope.

// ===== Backend::bidi rejection (Python `pipe.bidi_stream` factory failure) ==

#[tokio::test]
async fn bidi_backend_rejection_runs_on_error_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    // Socket-thread order: the open is marked in flight, then the backend
    // rejects it before any session exists.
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
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(
        recorded(&events),
        vec!["on_error"],
        "Python parity: a rejected bidi factory still drives on_error"
    );
    assert!(!registered(&h, "b1"));
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "a rejected open must not leave an in-flight mark"
    );
    assert!(
        h.bidi_opens.lock().unwrap().is_empty(),
        "on_open never ran for a rejected factory"
    );
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        0,
        "no session opened, so no on_close may run"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_backend_rejection_map_error_override_ships_replacement_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "bidi-open"}),
        false,
        None,
    )]);
    let open = stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-fail", "1")]));
    socket_enqueue(&h, &open);
    h.state.handle_stream(open, &h.outbound).await;

    let frame = recv_frame(&mut h.frames).await;
    let (is_final, body) = chunk_payload(&frame);
    assert!(
        !is_final,
        "Python `_send_stream_early` ships the override as a plain chunk"
    );
    assert_eq!(body, json!({"custom": "bidi-open"}));
    let (_sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "the replacement reports zero tokens"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error", "map_error"]);
    assert!(!registered(&h, "b1"));
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        0,
        "the override path also runs no on_close without a session"
    );
    assert_no_frame(&mut h.frames).await;
}

// ===== on_open failure (Python `on_open` exception, no extra_cleanup) =======

#[tokio::test]
async fn bidi_on_open_failure_runs_on_error_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_data(b"{}", &[("x-bidi-open-fail", "1")]),
            ),
            &h.outbound,
        )
        .await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "open failed");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(
        recorded(&events),
        vec!["on_error"],
        "Python parity: a failed on_open drives on_error before the error frame"
    );
    assert_eq!(
        h.bidi_opens.lock().unwrap().len(),
        1,
        "on_open ran and failed"
    );
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        0,
        "an on_open that never completed is not balanced by on_close"
    );
    wait_unregistered(&h, "b1").await;
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_on_open_failure_map_error_override_ships_replacement_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "open-recovered"}),
        false,
        None,
    )]);
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_data(b"{}", &[("x-bidi-open-fail", "1")]),
            ),
            &h.outbound,
        )
        .await;

    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"custom": "open-recovered"})
    );
    let (_sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "the replacement reports zero tokens"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error", "map_error"]);
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        0,
        "the override path runs no quiet on_close for a failed on_open"
    );
    wait_unregistered(&h, "b1").await;
    assert_no_frame(&mut h.frames).await;
}
