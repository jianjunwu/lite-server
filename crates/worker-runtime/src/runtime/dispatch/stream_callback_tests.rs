// Per-chunk callback tests for the stream dispatch shapes (uni, decoupled,
// bidi), split out of stream_tests.rs to keep both files under the line
// ratchet. Included by `mod tests` in stream.rs.

use worker_backend::callback::CallbackFlow;

/// Mutating stream callback: tags every output in `after_predict`, adds a
/// response header in `after_encode_response`, and can short-circuit
/// (`respond_at`) or fail (`fail_encode_at`) at a chosen call index.
struct WireHook {
    events: Arc<Mutex<Vec<String>>>,
    respond_at: Option<usize>,
    fail_encode_at: Option<usize>,
    predict_calls: Mutex<usize>,
    encode_calls: Mutex<usize>,
}

fn wire_hook(
    events: &Arc<Mutex<Vec<String>>>,
    respond_at: Option<usize>,
    fail_encode_at: Option<usize>,
) -> Arc<WireHook> {
    Arc::new(WireHook {
        events: Arc::clone(events),
        respond_at,
        fail_encode_at,
        predict_calls: Mutex::new(0),
        encode_calls: Mutex::new(0),
    })
}

fn bump(calls: &Mutex<usize>) -> usize {
    let mut calls = calls.lock().unwrap();
    *calls += 1;
    *calls - 1
}

fn recorded(events: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    events.lock().unwrap().clone()
}

#[async_trait::async_trait]
impl Callback<Probe> for WireHook {
    async fn after_predict(
        &self,
        output: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let call = bump(&self.predict_calls);
        self.events
            .lock()
            .unwrap()
            .push(format!("after_predict:{call}"));
        if self.respond_at == Some(call) {
            let response = WorkerResponse::json(&json!({"early": call}))
                .map_err(|error| BackendError::internal(error.to_string()))?;
            return Ok(CallbackFlow::Respond(response));
        }
        if let Some(object) = output.as_object_mut() {
            object.insert("hooked".to_string(), json!(true));
        }
        ctx.response_headers
            .insert("x-hook".to_string(), "1".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        let call = bump(&self.encode_calls);
        self.events
            .lock()
            .unwrap()
            .push(format!("after_encode:{call}"));
        if self.fail_encode_at == Some(call) {
            return Err(BackendError::internal("encode hook rejected the chunk"));
        }
        response.headers.insert("x-encoded", "1");
        Ok(())
    }

    async fn on_error(&self, _ctx: &RequestContext, _error: &BackendError) {
        self.events.lock().unwrap().push("on_error".to_string());
    }
}

#[tokio::test]
async fn uni_chunks_carry_callback_mutations() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    spawn_open(&h, "s1", json!({}), false);

    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"chunk": 0, "hooked": true})
    );
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_eq!(recorded(&events), vec!["after_predict:0", "after_encode:0"]);
}

#[tokio::test]
async fn uni_predict_respond_emits_the_early_chunk_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(0), None)]);
    spawn_open(&h, "s1", json!({}), false);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 0}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_chunks_carry_callback_mutations() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"chunk": 0, "hooked": true})
    );
    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"chunk": 1, "hooked": true})
    );
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_eq!(
        recorded(&events),
        vec![
            "after_predict:0",
            "after_encode:0",
            "after_predict:1",
            "after_encode:1",
        ]
    );
}

#[tokio::test]
async fn decoupled_predict_respond_ends_the_stream_with_one_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(0), None)]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 0}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert!(!registered(&h, "s1"));

    // A model-held sender clone cannot push past the early termination.
    let clone = h
        .decoupled_stash
        .lock()
        .unwrap()
        .clone()
        .expect("stashed sender");
    let _ = clone.send(json!({"chunk": 99})).await;
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_encode_hook_error_suppresses_the_chunk() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, Some(0))]);
    spawn_open(&h, "s1", json!({}), true);

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(
        error["error"]["message"],
        json!("encode hook rejected the chunk")
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
    assert_eq!(
        recorded(&events),
        vec!["after_predict:0", "after_encode:0", "on_error"]
    );
}

#[tokio::test]
async fn bidi_chunks_carry_callback_mutations() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, None, None)]);
    h.state
        .handle_stream(
            stream_request("b1", open_action(json!({}), false, true)),
            &h.outbound,
        )
        .await;

    drive(
        &h,
        stream_request(
            "b1",
            pb::stream_request::Action::Chunk(pb::StreamChunk {
                data: Bytes::from_static(b"{}"),
            }),
        ),
    )
    .await;
    assert_eq!(
        recv_chunk(&mut h.frames).await,
        json!({"echo": true, "hooked": true})
    );

    drive(
        &h,
        stream_request("b1", pb::stream_request::Action::Close(pb::StreamClose {})),
    )
    .await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_eq!(recorded(&events), vec!["after_predict:0", "after_encode:0"]);
}

#[tokio::test]
async fn bidi_predict_respond_ends_the_session_with_one_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![wire_hook(&events, Some(0), None)]);
    h.state
        .handle_stream(
            stream_request("b1", open_action(json!({}), false, true)),
            &h.outbound,
        )
        .await;

    drive(
        &h,
        stream_request(
            "b1",
            pb::stream_request::Action::Chunk(pb::StreamChunk {
                // The marker asks the probe to stash a sender clone.
                data: Bytes::from_static(b"{\"stash\": true}"),
            }),
        ),
    )
    .await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"early": 0}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert!(!registered(&h, "b1"));

    // A model-held sender clone cannot push past the early termination, and
    // a late client close must not double-fire the terminal frames.
    let clone = h
        .bidi_stash
        .lock()
        .unwrap()
        .clone()
        .expect("stashed sender");
    let _ = clone.send(json!({"echo": "late"})).await;
    drive(
        &h,
        stream_request("b1", pb::stream_request::Action::Close(pb::StreamClose {})),
    )
    .await;
    assert_no_frame(&mut h.frames).await;
}

/// Error-override probe: can fail `before_decode_request` or
/// `after_encode_response` at a chosen call index, and replaces errors with
/// a canned response through `map_error`.
struct OverrideHook {
    events: Arc<Mutex<Vec<String>>>,
    override_body: Value,
    fail_before_decode: bool,
    fail_encode_at: Option<usize>,
    encode_calls: Mutex<usize>,
}

fn override_hook(
    events: &Arc<Mutex<Vec<String>>>,
    override_body: Value,
    fail_before_decode: bool,
    fail_encode_at: Option<usize>,
) -> Arc<OverrideHook> {
    Arc::new(OverrideHook {
        events: Arc::clone(events),
        override_body,
        fail_before_decode,
        fail_encode_at,
        encode_calls: Mutex::new(0),
    })
}

#[async_trait::async_trait]
impl Callback<Probe> for OverrideHook {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        if self.fail_before_decode {
            self.events
                .lock()
                .unwrap()
                .push("before_decode_fail".to_string());
            return Err(BackendError::invalid_request("decode rejected"));
        }
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        let call = bump(&self.encode_calls);
        self.events
            .lock()
            .unwrap()
            .push(format!("after_encode:{call}"));
        if self.fail_encode_at == Some(call) {
            return Err(BackendError::internal("encode hook rejected the chunk"));
        }
        Ok(())
    }

    async fn on_error(&self, _ctx: &RequestContext, _error: &BackendError) {
        self.events.lock().unwrap().push("on_error".to_string());
    }

    async fn map_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events.lock().unwrap().push("map_error".to_string());
        WorkerResponse::json(&self.override_body)
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

#[tokio::test]
async fn uni_error_override_ships_the_replacement_then_one_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "uni"}),
        false,
        Some(0),
    )]);
    spawn_open(&h, "s1", json!({}), false);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "uni"}));
    recv_done(&mut h.frames).await;
    assert_eq!(
        recv_close(&mut h.closes).await,
        StreamCloseReason::Error,
        "Python emits Done on the wire but reports the error to close hooks"
    );
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
    assert_eq!(
        recorded(&events),
        vec!["after_encode:0", "on_error", "map_error"]
    );
}

#[tokio::test]
async fn uni_mid_stream_backend_error_override_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "backend"}),
        false,
        None,
    )]);
    spawn_open(&h, "s1", json!({"gate": "model_deadline"}), false);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "backend"}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
    assert_eq!(
        recorded(&events),
        vec!["after_encode:0", "on_error", "map_error"],
        "chunk 0 encoded cleanly before the backend stream failed"
    );
}

#[tokio::test]
async fn decoupled_decode_error_override_ships_the_replacement_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "decode"}),
        true,
        None,
    )]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "decode"}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
    assert_eq!(
        recorded(&events),
        vec!["before_decode_fail", "on_error", "map_error"]
    );
}

#[tokio::test]
async fn decoupled_error_override_ends_the_stream_with_one_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "decoupled"}),
        false,
        Some(0),
    )]);
    spawn_open(&h, "s1", json!({}), true);

    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "decoupled"}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_error_override_ends_the_session_with_one_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut h = harness_with(vec![override_hook(
        &events,
        json!({"custom": "bidi"}),
        false,
        Some(0),
    )]);
    h.state
        .handle_stream(
            stream_request("b1", open_action(json!({}), false, true)),
            &h.outbound,
        )
        .await;

    drive(
        &h,
        stream_request(
            "b1",
            pb::stream_request::Action::Chunk(pb::StreamChunk {
                data: Bytes::from_static(b"{}"),
            }),
        ),
    )
    .await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"custom": "bidi"}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "b1"));
    assert_no_frame(&mut h.frames).await;
}
