// Cancellation lifecycle for custom-route streams, split out of
// route_callback_tests.rs to keep both files under the line ratchet.
// Included by `mod tests` in unary.rs after route_callback_tests.rs, so its
// harness helpers (`hooked_harness`, `route_meta`) are in scope.

/// A streaming route registers under the request uid (the core's stream id
/// for route streams) and observes the cancel: iteration stops, the close
/// hook fires once with the cancel reason, the handler's own context sees
/// the token, no terminal frame ships, and the registration is reclaimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn route_stream_cancel_stops_iteration_and_closes_once_with_cancel() {
    let h = hooked_harness(&["a"]);
    let state = Arc::clone(&h.state);
    let outbound = h.outbound.clone();
    let drive = tokio::spawn(async move {
        state
            .handle_route(
                "route-uid".to_string(),
                Some(&route_meta("GET", "/probe/infinite", &[])),
                pb::SingleRequest {
                    data: Bytes::new(),
                },
                &outbound,
            )
            .await
    });

    // A cancel can arrive on the core's first-frame timeout, before Start:
    // the registration must already exist while the handler runs.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !h
        .state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key("route-uid")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "a running streaming route must register by uid for cancellation"
        );
        // Drain the bounded outbound so the producer never blocks the
        // executor (the old code has no cancel to break its send loop).
        while h.frames.try_recv().is_ok() {}
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }

    h.state.cancel_stream("route-uid");
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), drive)
        .await
        .expect("cancel must stop the infinite route iteration")
        .expect("route task");
    assert!(matches!(outcome, Outcome::Consumed));

    let events_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !recorded_route(&h.events)
        .iter()
        .any(|event| event == "handler:cancelled")
    {
        assert!(
            std::time::Instant::now() < events_deadline,
            "RouteContext.cancellation must fire for the handler"
        );
        while h.frames.try_recv().is_ok() {}
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }

    let events = recorded_route(&h.events);
    assert_eq!(
        events.iter().filter(|event| *event == "a:close:Cancel").count(),
        1,
        "exactly one close notification with the cancel reason: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|event| event.ends_with("close:Done") || event.ends_with("close:Error")),
        "a cancelled route emits no terminal close reason: {events:?}"
    );
    assert!(
        !h.state
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key("route-uid"),
        "the route registration is reclaimed"
    );
    while let Ok(bytes) = h.frames.try_recv() {
        let response = pb::Response::decode(bytes.as_slice()).expect("frame decodes");
        if let Some(pb::response::Payload::Stream(stream)) = response.payload {
            assert!(
                !matches!(
                    stream.payload,
                    Some(pb::stream_response::Payload::Done(_))
                        | Some(pb::stream_response::Payload::Error(_))
                ),
                "a cancelled route stream must not emit a terminal frame"
            );
        }
    }
}

/// A route call runs in its own task while a StreamCancel is handled inline
/// by the receive loop, so the cancel can land before the route task
/// registers the uid. The socket thread marks the route call in flight; the
/// cancel must reach that mark and the handler must never run.
#[tokio::test]
async fn cancel_before_route_registration_never_runs_the_handler() {
    let h = hooked_harness(&["a"]);
    let uid = "route-race";
    h.state.enqueue_stream_action(&pb::Request {
        uid: uid.to_string(),
        meta: None,
        payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
            data: Bytes::from_static(b"{}"),
        })),
    });
    h.state
        .handle_stream(
            pb::StreamRequest {
                stream_id: uid.to_string(),
                action: Some(pb::stream_request::Action::Cancel(pb::StreamCancel {
                    grace_ms: None,
                    reason: None,
                })),
            },
            &h.outbound,
        )
        .await;

    let outcome = h
        .state
        .handle_route(
            uid.to_string(),
            Some(&route_meta("GET", "/probe/echo", &[])),
            pb::SingleRequest {
                data: Bytes::from_static(b"{}"),
            },
            &h.outbound,
        )
        .await;

    assert!(matches!(outcome, Outcome::Consumed));
    assert_eq!(
        recorded_route(&h.events),
        Vec::<String>::new(),
        "a cancel that beat the registration must not run callbacks or the handler"
    );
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
    assert!(h.frames.try_recv().is_err(), "the cancelled route must stay silent");
}
