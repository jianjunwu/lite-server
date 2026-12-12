// Deadline parity for the model-controlled stream shapes. Uni-stream and
// typed OpenAI streams already cut at `meta.deadline_unix_ns`; decoupled and
// bidi must do the same, with exactly one terminal error frame. Included by
// `mod tests` in stream.rs after stream_tests.rs, so the shared harness is in
// scope.

fn decoupled_open_with_deadline(deadline_ns: i64, data: Value) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from(serde_json::to_vec(&data).unwrap()),
        meta: Some(pb::RequestMeta {
            deadline_unix_ns: Some(deadline_ns),
            ..Default::default()
        }),
        decoupled: Some(true),
        bidi: None,
    })
}

fn bidi_open_with_deadline(deadline_ns: i64) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from_static(b"{}"),
        meta: Some(pb::RequestMeta {
            deadline_unix_ns: Some(deadline_ns),
            ..Default::default()
        }),
        decoupled: None,
        bidi: Some(true),
    })
}

/// Read frames until the terminal stream error, ignoring chunks that were
/// legitimately emitted before the deadline cut.
async fn recv_deadline_error(
    frames: &mut std::sync::mpsc::Receiver<Vec<u8>>,
) -> serde_json::Value {
    loop {
        match recv_frame(frames).await.payload {
            Some(pb::response::Payload::Stream(stream)) => match stream.payload {
                Some(pb::stream_response::Payload::Error(error)) => {
                    return serde_json::from_str(&error.message).expect("stream error JSON");
                }
                Some(pb::stream_response::Payload::Chunk(_)) => {}
                other => panic!("unexpected stream payload before the deadline cut: {other:?}"),
            },
            other => panic!("expected a stream frame, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn decoupled_stream_cuts_at_the_request_deadline() {
    let mut h = harness();
    // The model ignores cancellation and keeps pushing past the deadline;
    // without the driver-loop deadline arm it would run to completion and
    // ship Done instead of the deadline error.
    let deadline = now_ns() + 100_000_000;
    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let request = stream_request(
        "d-deadline",
        decoupled_open_with_deadline(deadline, json!({ "gate": "trickle" })),
    );
    tokio::spawn(async move {
        state.handle_stream(request, &outbound).await;
    });

    let error = recv_deadline_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "deadline_exceeded");
    assert_eq!(
        recv_close(&mut h.closes).await,
        StreamCloseReason::Deadline,
        "the close hook must observe the deadline cut"
    );
    // Exactly one terminal frame: nothing may ship after the cut.
    assert_no_frame(&mut h.frames).await;
    wait_unregistered(&h, "d-deadline").await;
}

#[tokio::test]
async fn bidi_stream_cuts_at_the_request_deadline() {
    let mut h = harness();
    // Park the session on a past deadline: the recv wait must wake on the
    // deadline and ship the terminal error instead of hanging forever.
    h.state
        .handle_stream(
            stream_request("b-deadline", bidi_open_with_deadline(now_ns() - 1_000_000)),
            &h.outbound,
        )
        .await;

    let error = recv_deadline_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "deadline_exceeded");
    assert_eq!(
        recv_close(&mut h.closes).await,
        StreamCloseReason::Deadline,
        "the close hook must observe the deadline cut"
    );
    assert_no_frame(&mut h.frames).await;
    wait_unregistered(&h, "b-deadline").await;
}
