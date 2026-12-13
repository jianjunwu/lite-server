// Stream metrics parity tests (tokens_generated + accelerator readings),
// split out of stream_tests.rs to keep both files under the line ratchet.
// Included by `mod tests` in stream.rs after stream_callback_tests.rs, so
// the shared harness (Probe, wire_hook, override_hook) is in scope.

/// Receive a Done frame and return its stream id and metrics.
async fn recv_done_metrics(
    frames: &mut std::sync::mpsc::Receiver<Vec<u8>>,
) -> (String, Option<pb::Metrics>) {
    let response = recv_frame(frames).await;
    let Some(pb::response::Payload::Stream(stream)) = response.payload else {
        panic!("expected a stream frame, got {:?}", response.payload);
    };
    let Some(pb::stream_response::Payload::Done(done)) = stream.payload else {
        panic!("expected a Done frame, got {:?}", stream.payload);
    };
    (stream.stream_id, done.metrics)
}

/// The Python wire contract allows "no Metrics proto" and "tokens == 0"
/// interchangeably (proto3 zero elision); assert the effective count.
fn done_tokens(metrics: &Option<pb::Metrics>) -> i32 {
    metrics.as_ref().map(|m| m.tokens_generated).unwrap_or(0)
}

/// Short-circuits `before_decode_request` with a ready response (the
/// preprocess-early shape at stream open).
struct OpenEarly;

#[async_trait::async_trait]
impl Callback<Probe> for OpenEarly {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let response = WorkerResponse::json(&json!({"early": "open"}))
            .map_err(|error| BackendError::internal(error.to_string()))?;
        Ok(CallbackFlow::Respond(response))
    }
}

fn bidi_open_with_headers(headers: &[(&str, &str)]) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from_static(b"{}"),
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

async fn drive_bidi_chunk(h: &Harness, stream_id: &str) {
    drive_bidi_data(h, stream_id, "{}").await;
}

async fn drive_bidi_data(h: &Harness, stream_id: &str, data: &str) {
    drive(
        h,
        stream_request(
            stream_id,
            pb::stream_request::Action::Chunk(pb::StreamChunk {
                data: Bytes::copy_from_slice(data.as_bytes()),
            }),
        ),
    )
    .await;
}

async fn drive_bidi_close(h: &Harness, stream_id: &str) {
    drive(
        h,
        stream_request(
            stream_id,
            pb::stream_request::Action::Close(pb::StreamClose {}),
        ),
    )
    .await;
}

#[tokio::test]
async fn uni_done_counts_emitted_chunks() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "release"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    let (sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(sid, "s1");
    assert_eq!(done_tokens(&metrics), 2);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn uni_open_early_reports_zero_tokens() {
    let mut h = harness_with(vec![Arc::new(OpenEarly)]);
    spawn_open(&h, "s1", json!({}), false);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": "open"}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "Python passes no tokens for a preprocess-early at open"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn uni_mid_stream_early_counts_the_early_frame() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(1), None)]);
    spawn_open(&h, "s1", json!({"gate": "release"}), false);

    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"chunk": 0, "hooked": true})
    );
    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 1}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        2,
        "one emitted chunk plus the early frame"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn uni_recovered_error_reports_zero_tokens() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "recovered"}),
        false,
        Some(1),
    )]);
    spawn_open(&h, "s1", json!({"gate": "release"}), false);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "recovered"}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "Python's recovered-error path passes no tokens to collect_metrics"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
}

#[tokio::test]
async fn uni_explicit_report_tokens_add_to_the_stream_count() {
    let mut h = harness();
    h.state.metrics.report_tokens(5);
    spawn_open(&h, "s1", json!({}), false);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        6,
        "model-reported tokens ride on top of the per-stream count"
    );
}

#[tokio::test]
async fn decoupled_done_counts_sent_chunks() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 2);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn decoupled_open_early_reports_one_token() {
    let mut h = harness_with(vec![Arc::new(OpenEarly)]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": "open"}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        1,
        "Python counts the preprocess-early response as the only chunk"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn decoupled_mid_stream_early_counts_the_early_frame() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(1), None)]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"chunk": 0, "hooked": true})
    );
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 1}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 2);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn decoupled_recovered_error_reports_zero_tokens() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "recovered"}),
        false,
        Some(1),
    )]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "recovered"}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 0);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
}

#[tokio::test]
async fn bidi_close_counts_chunk_outputs_and_the_final_chunk() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_headers(&[("x-bidi-open", "1"), ("x-bidi-close", "1")]),
            ),
            &h.outbound,
        )
        .await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"open": true}));
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
    drive_bidi_close(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"final": true}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        3,
        "two on_chunk outputs plus the on_close final chunk; the on_open \
         chunk is not counted (Python parity)"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn bidi_on_open_sender_counts_chunks_sent_after_open() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request(
                "b1",
                bidi_open_with_headers(&[("x-bidi-open", "1"), ("x-bidi-retain-open", "1")]),
            ),
            &h.outbound,
        )
        .await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"open": true}));
    drive_bidi_data(&h, "b1", "{\"from-open\":true}").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"open_late": true}));
    h.state
        .backend
        .read()
        .await
        .bidi_stash
        .lock()
        .unwrap()
        .take();
    drive_bidi_close(&h, "b1").await;
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        1,
        "only the chunk sent after on_open returns is counted"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

/// A sender clone the model keeps past `on_open` must not park a clean
/// close: the runtime stops accepting new events after `on_close`, still
/// ships the final chunk `on_close` queued, and ends with exactly one Done.
#[tokio::test]
async fn bidi_retained_sender_clone_does_not_park_a_clean_close() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request(
                "retain-close",
                bidi_open_with_headers(&[("x-bidi-retain-open", "1"), ("x-bidi-close", "1")]),
            ),
            &h.outbound,
        )
        .await;

    drive_bidi_close(&h, "retain-close").await;

    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({ "final": true }),
        "the final chunk on_close queued still reaches the wire"
    );
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 1);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);

    // The session is gone; a retained clone can no longer push into it.
    let stash = h
        .state
        .backend
        .read()
        .await
        .bidi_stash
        .lock()
        .unwrap()
        .take()
        .expect("on_open stashed a clone");
    assert!(
        stash.send(json!({ "late": true })).await.is_err(),
        "retained clones do not keep the session alive"
    );
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_on_chunk_early_counts_the_early_frame() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(0), None)]);
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_headers(&[])),
            &h.outbound,
        )
        .await;

    drive_bidi_chunk(&h, "b1").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 0}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(done_tokens(&metrics), 1);
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn bidi_on_open_early_reports_zero_tokens() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(0), None)]);
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_headers(&[("x-bidi-open", "1")])),
            &h.outbound,
        )
        .await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 0}));
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(
        done_tokens(&metrics),
        0,
        "Python passes no tokens for an on_open early return"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn concurrent_streams_do_not_share_counts() {
    let mut h = harness();
    spawn_open(&h, "s-b", json!({"gate": "release"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    // A second stream runs to completion while the first is still open:
    // the shared MetricsHandle must not see either stream's count.
    spawn_open(&h, "s-a", json!({}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    let (sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(sid, "s-a");
    assert_eq!(done_tokens(&metrics), 1);

    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    let (sid, metrics) = recv_done_metrics(&mut h.frames).await;
    assert_eq!(sid, "s-b");
    assert_eq!(done_tokens(&metrics), 2);
}

#[tokio::test]
async fn openai_stream_done_carries_collected_metrics() {
    let mut h = harness();
    // Python's typed stream consumer drains the metrics channel into Done,
    // so custom metrics reported during the request travel with it.
    let id = h.state.metrics.register_metric("hits", worker_sdk::metrics::MetricKind::Counter);
    h.state.metrics.report_metric(id, 1.0);
    spawn_open_with_meta(
        &h,
        "t1",
        json!({"messages": []}),
        open_meta(Some("chat"), None),
    );

    recv_chunk(&mut h.frames).await;
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    let metrics = metrics.expect("Done drains the metrics channel");
    assert_eq!(metrics.counters.len(), 1);
    assert_eq!(metrics.counters[0].value, 1.0);
}

#[tokio::test]
async fn openai_stream_chunk_usage_lands_on_done_metrics() {
    let mut h = harness();
    spawn_open_with_meta(
        &h,
        "t1",
        json!({"messages": [], "gate": "usage"}),
        open_meta(Some("chat"), None),
    );

    recv_chunk(&mut h.frames).await;
    recv_chunk(&mut h.frames).await;
    let (_, metrics) = recv_done_metrics(&mut h.frames).await;
    let metrics = metrics.expect("chunk usage rides the Done metrics");
    assert_eq!(metrics.input_tokens, Some(3));
    assert_eq!(metrics.output_tokens, Some(5));
    assert_eq!(
        metrics.tokens_generated, 0,
        "typed streams do not count chunks as approximate tokens"
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn openai_unary_usage_lands_on_the_response_metrics() {
    let h = harness();
    let response = h
        .state
        .handle_single(
            "u1".to_string(),
            Some(&pb::RequestMeta {
                operation: Some("chat".to_string()),
                ..Default::default()
            }),
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"messages":[],"usage":true}"#),
            },
        )
        .await;

    let metrics = response.metrics.expect("usage piggybacks on the response");
    assert_eq!(metrics.input_tokens, Some(3));
    assert_eq!(metrics.output_tokens, Some(5));
}

#[tokio::test]
async fn unary_metrics_retain_latest_reading_per_device() {
    let h = harness();
    h.state.metrics.report_accelerator_metrics(AcceleratorReading {
        device: "1".to_string(),
        accel: "cuda".to_string(),
        utilization_percent: Some(10.0),
        ..AcceleratorReading::default()
    });
    h.state.metrics.report_accelerator_metrics(AcceleratorReading {
        device: "0".to_string(),
        accel: "cuda".to_string(),
        utilization_percent: Some(40.0),
        ..AcceleratorReading::default()
    });
    h.state.metrics.report_accelerator_metrics(AcceleratorReading {
        device: "0".to_string(),
        accel: "cuda".to_string(),
        utilization_percent: Some(55.0),
        ..AcceleratorReading::default()
    });

    let response = h
        .state
        .handle_single(
            "u1".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(b"{}"),
            },
        )
        .await;
    let metrics = response.metrics.expect("metrics piggyback");
    let devices: Vec<(&str, f32)> = metrics
        .accelerator
        .iter()
        .map(|reading| {
            (
                reading.device.as_str(),
                reading.utilization_percent.unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        devices,
        vec![("0", 55.0), ("1", 10.0)],
        "latest reading per (device, accel), emitted in deterministic order"
    );
}
