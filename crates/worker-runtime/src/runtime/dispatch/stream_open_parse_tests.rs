// Stream-open parse failure parity tests: a malformed body must drive
// on_error and on_stream_close("error") on every open shape (uni, decoupled,
// bidi, predict fallback), a map_error replacement ships as the final chunk
// followed by Done with zero tokens, and no session ever registers for a
// failed open. Python reference: `_handle_stream_open_async` /
// `_handle_stream_error` (worker/streaming.py) and `Pipeline.run_single`
// (pipeline.py). Included by `mod tests` in stream.rs after
// stream_bidi_tests.rs, so the shared harness is in scope.

/// Open frame carrying raw (malformed) payload bytes.
fn open_raw_action(data: &[u8], decoupled: bool, bidi: bool) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::copy_from_slice(data),
        meta: Some(pb::RequestMeta::default()),
        decoupled: decoupled.then_some(true),
        bidi: bidi.then_some(true),
    })
}

/// Spawn a raw-bytes open frame the way the socket loop does.
fn spawn_raw_open(h: &Harness, stream_id: &str, data: &[u8], decoupled: bool) {
    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let request = stream_request(stream_id, open_raw_action(data, decoupled, false));
    tokio::spawn(async move {
        state.handle_stream(request, &outbound).await;
    });
}

#[tokio::test]
async fn uni_malformed_open_runs_on_error_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    spawn_raw_open(&h, "s1", b"{oops", false);

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid JSON"),
        "{error}"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(
        recorded(&events),
        vec!["on_error"],
        "Python parity: the open parse sits inside the handler's try, so a \
         malformed body still drives on_error"
    );
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn uni_malformed_open_override_ships_replacement_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "parse"}),
        false,
        None,
    )]);
    spawn_raw_open(&h, "s1", b"{oops", false);

    let frame = recv_frame(&mut h.frames).await;
    let (is_final, body) = chunk_payload(&frame);
    assert!(
        !is_final,
        "Python `_send_stream_early` ships the override as a plain chunk"
    );
    assert_eq!(body, json!({"custom": "parse"}));
    let (_sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "the replacement reports zero tokens"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error", "map_error"]);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_malformed_open_runs_on_error_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    spawn_raw_open(&h, "s1", b"{oops", true);

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error"]);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_malformed_open_override_ships_replacement_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "parse"}),
        false,
        None,
    )]);
    spawn_raw_open(&h, "s1", b"{oops", true);

    let frame = recv_frame(&mut h.frames).await;
    let (is_final, body) = chunk_payload(&frame);
    assert!(!is_final);
    assert_eq!(body, json!({"custom": "parse"}));
    let (_sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 0);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error", "map_error"]);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_malformed_open_closes_error_without_inventing_a_session() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    // Socket-thread order: the bidi open is marked in flight before dispatch.
    let open = stream_request("b1", open_raw_action(b"{oops", false, true));
    socket_enqueue(&h, &open);
    h.state.handle_stream(open, &h.outbound).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error"]);
    assert!(!registered(&h, "b1"));
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "a parse-rejected open must not leave an in-flight mark"
    );
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        0,
        "no session exists for a failed open, so no quiet on_close may run"
    );
    assert!(
        h.bidi_opens.lock().unwrap().is_empty(),
        "on_open never ran for a parse-rejected open"
    );
    assert_eq!(pending_len(&h, "b1"), 0);
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_malformed_open_override_ships_replacement_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "parse"}),
        false,
        None,
    )]);
    let open = stream_request("b1", open_raw_action(b"{oops", false, true));
    socket_enqueue(&h, &open);
    h.state.handle_stream(open, &h.outbound).await;

    let frame = recv_frame(&mut h.frames).await;
    let (is_final, body) = chunk_payload(&frame);
    assert!(!is_final);
    assert_eq!(body, json!({"custom": "parse"}));
    let (_sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 0);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_eq!(recorded(&events), vec!["on_error", "map_error"]);
    assert!(!registered(&h, "b1"));
    assert_eq!(
        *h.bidi_close_calls.lock().unwrap(),
        0,
        "the override path also runs no quiet on_close without a session"
    );
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn fallback_malformed_open_runs_on_error_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );

    let frames = open_raw_and_collect(&h, "s-parse", b"{oops").await;

    assert_eq!(frames.len(), 1, "only the terminal error frame: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid JSON"),
        "{body}"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec!["on_error", "close:Error"],
        "Python parity: run_single's parse sits inside its try, so a malformed \
         body still drives on_error before the error frame ships"
    );
    assert!(
        h.state.streams.lock().unwrap().is_empty(),
        "the inline fallback never registers an active stream"
    );
}

#[tokio::test]
async fn fallback_malformed_open_override_ships_the_final_chunk_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: Some(json!({"custom": "parse"})),
        })],
    );

    let frames = open_raw_and_collect(&h, "s-parse", b"{oops").await;

    assert_eq!(frames.len(), 2, "override chunk + Done: {frames:?}");
    let (is_final, body) = chunk_payload(&frames[0]);
    assert!(
        is_final,
        "the fallback ships its only chunk with is_final set (Python \
         run_single's return path)"
    );
    assert_eq!(body, json!({"custom": "parse"}));
    let metrics = done_metrics(&frames[1]);
    assert_eq!(
        metrics.as_ref().map(|m| m.tokens_generated).unwrap_or(0),
        0,
        "the replacement reports zero tokens"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec!["on_error", "map_error", "close:Error"],
        "an overridden parse failure still closes with reason Error"
    );
    assert!(h.state.streams.lock().unwrap().is_empty());
}
