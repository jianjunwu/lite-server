// Predict-fallback stream tests, split out of stream_tests.rs to keep both
// files under the line ratchet. Included by `mod tests` in stream.rs after
// stream_metrics_tests.rs, so the shared helpers (`recv_frame`,
// `recv_stream_error`, `recv_done_metrics`, `stream_request`, `open_action`)
// are in scope. Python reference: the `not pipe.has_stream_predict` branch
// of `_handle_stream_open_async` (worker/streaming.py).

/// Unary-only backend: streaming is not declared, so a stream open must run
/// the runtime's predict-once fallback. `stream()` keeps the default
/// (unsupported) implementation — the fallback must never call it.
struct UnaryOnlyProbe;

impl Backend for UnaryOnlyProbe {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        }))
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        if input.get("fail").and_then(Value::as_bool).unwrap_or(false) {
            return Err(BackendError::model_error(422, "predict rejected").with_code("rejected"));
        }
        // Park so a request deadline must abort the inline fallback; only the
        // deadline tests send `slow`, so the other fallback tests stay fast.
        if input.get("slow").and_then(Value::as_bool).unwrap_or(false) {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        let value = input.get("input").and_then(Value::as_i64).unwrap_or(0);
        Ok(StageOutcome::Value(json!({ "output": value * 2 })))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Declares streaming but keeps the default `stream()` implementation:
/// advertised-but-broken. The unsupported error must surface as a stream
/// error frame — the fallback must not hide it.
struct BrokenStreamProbe;

impl Backend for BrokenStreamProbe {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        stream: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        }))
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Records the data-hook order and the stream close reasons for the
/// fallback tests.
struct FallbackProbe {
    events: Arc<Mutex<Vec<String>>>,
    override_body: Option<Value>,
}

#[async_trait::async_trait]
impl Callback<UnaryOnlyProbe> for FallbackProbe {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("before_decode_request".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_decode_request(
        &self,
        _input: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("after_decode_request".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        _output: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("after_predict".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        _ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        self.events.lock().unwrap().push("after_encode_response".to_string());
        Ok(())
    }

    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events.lock().unwrap().push("on_error".to_string());
        let Some(body) = &self.override_body else {
            return Ok(None);
        };
        WorkerResponse::json(body)
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }

    async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
        self.events.lock().unwrap().push(format!("close:{reason:?}"));
    }
}

struct FallbackHarness<B: Backend> {
    state: Arc<RuntimeState<B>>,
    outbound: Outbound,
    frames: std::sync::mpsc::Receiver<Vec<u8>>,
    _zmq: zmq::Context,
}

fn fallback_harness<B: Backend>(
    backend: B,
    callbacks: Vec<Arc<dyn Callback<B>>>,
) -> FallbackHarness<B> {
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(backend)),
        callbacks: Arc::new(callbacks),
        metrics: MetricsHandle::default(),
        config: worker_sdk::context::WorkerConfig::default(),
        streams: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        cancel_tombstones: Default::default(),
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashMap::new()),
        grace_tasks: Default::default(),
        cb: tokio::sync::Mutex::new(None),
        openai: None,
    });
    let (outbound, frames, zmq_context) = crate::runtime::outbound::test_channel(64);
    FallbackHarness {
        state,
        outbound,
        frames,
        _zmq: zmq_context,
    }
}

async fn open_and_collect<B: Backend>(
    h: &FallbackHarness<B>,
    stream_id: &str,
    data: Value,
) -> Vec<pb::Response> {
    open_raw_and_collect(h, stream_id, &serde_json::to_vec(&data).unwrap()).await
}

/// Raw-bytes variant of [`open_and_collect`] for malformed open payloads.
async fn open_raw_and_collect<B: Backend>(
    h: &FallbackHarness<B>,
    stream_id: &str,
    data: &[u8],
) -> Vec<pb::Response> {
    open_raw_with_meta_and_collect(h, stream_id, data, pb::RequestMeta::default()).await
}

/// Spawn an open carrying explicit meta (for example a deadline) and collect
/// frames through the terminal one. Spawned so a fallback whose predict runs
/// until the deadline cannot block the collector.
async fn open_raw_with_meta_and_collect<B: Backend>(
    h: &FallbackHarness<B>,
    stream_id: &str,
    data: &[u8],
    meta: pb::RequestMeta,
) -> Vec<pb::Response> {
    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::copy_from_slice(data),
        meta: Some(meta),
        decoupled: None,
        bidi: None,
    });
    let request = stream_request(stream_id, action);
    tokio::spawn(async move {
        state.handle_stream(request, &outbound).await;
    });
    collect_frames_until_terminal(h).await
}

/// Poll the harness channel until a Done or Error terminal frame arrives.
async fn collect_frames_until_terminal<B: Backend>(
    h: &FallbackHarness<B>,
) -> Vec<pb::Response> {
    let mut frames = Vec::new();
    loop {
        // The open is fully handled once the terminal frame arrived; poll
        // briefly for each frame so a missing terminal fails the test
        // instead of hanging it.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let bytes = loop {
            match h.frames.try_recv() {
                Ok(bytes) => break Some(bytes),
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    if std::time::Instant::now() >= deadline {
                        break None;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    panic!("outbound channel closed")
                }
            }
        };
        let Some(bytes) = bytes else {
            break;
        };
        let response = pb::Response::decode(bytes.as_slice()).expect("decode worker frame");
        let terminal = matches!(
            &response.payload,
            Some(pb::response::Payload::Stream(stream))
                if matches!(
                    stream.payload,
                    Some(pb::stream_response::Payload::Done(_))
                        | Some(pb::stream_response::Payload::Error(_))
                )
        );
        frames.push(response);
        if terminal {
            return frames;
        }
    }
    frames
}

fn chunk_payload(frame: &pb::Response) -> (bool, Value) {
    let Some(pb::response::Payload::Stream(stream)) = &frame.payload else {
        panic!("expected a stream frame, got {:?}", frame.payload);
    };
    let Some(pb::stream_response::Payload::Chunk(chunk)) = &stream.payload else {
        panic!("expected a chunk frame, got {:?}", stream.payload);
    };
    (
        chunk.is_final,
        serde_json::from_slice(&chunk.data).expect("chunk JSON"),
    )
}

fn done_metrics(frame: &pb::Response) -> Option<pb::Metrics> {
    let Some(pb::response::Payload::Stream(stream)) = &frame.payload else {
        panic!("expected a stream frame, got {:?}", frame.payload);
    };
    let Some(pb::stream_response::Payload::Done(done)) = &stream.payload else {
        panic!("expected a Done frame, got {:?}", stream.payload);
    };
    done.metrics.clone()
}

fn stream_error_body(frame: &pb::Response) -> Value {
    let Some(pb::response::Payload::Stream(stream)) = &frame.payload else {
        panic!("expected a stream frame, got {:?}", frame.payload);
    };
    let Some(pb::stream_response::Payload::Error(error)) = &stream.payload else {
        panic!("expected an error frame, got {:?}", stream.payload);
    };
    serde_json::from_str(&error.message).expect("stream error JSON")
}

#[tokio::test]
async fn unary_only_open_emits_one_final_chunk_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );

    let frames = open_and_collect(&h, "s-fallback", json!({"input": 21})).await;

    assert_eq!(frames.len(), 2, "one chunk + Done: {frames:?}");
    let (is_final, body) = chunk_payload(&frames[0]);
    assert!(is_final, "the fallback's only chunk must carry is_final=true");
    assert_eq!(body, json!({"output": 42}));
    let metrics = done_metrics(&frames[1]);
    assert_eq!(
        metrics.as_ref().map(|m| m.tokens_generated).unwrap_or(0),
        0,
        "Python parity: the fallback Done reports no generated tokens"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "before_decode_request",
            "after_decode_request",
            "after_predict",
            "after_encode_response",
            "close:Done",
        ],
        "the fallback runs the full unary chain and closes Done"
    );
    assert!(
        h.state.streams.lock().unwrap().is_empty(),
        "the inline fallback never registers an active stream"
    );
}

#[tokio::test]
async fn unary_only_predict_error_sends_a_stream_error_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );

    let frames = open_and_collect(&h, "s-fail", json!({"fail": true})).await;

    assert_eq!(frames.len(), 1, "only the terminal error frame: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert_eq!(body["error"]["message"], "predict rejected");
    assert_eq!(body["error"]["type"], "model_error");
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "before_decode_request",
            "after_decode_request",
            "on_error",
            "close:Error",
        ]
    );
}

#[tokio::test]
async fn unary_only_on_error_override_ships_chunk_done_and_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: Some(json!({"custom": "fallback"})),
        })],
    );

    let frames = open_and_collect(&h, "s-override", json!({"fail": true})).await;

    assert_eq!(frames.len(), 2, "override chunk + Done: {frames:?}");
    let (is_final, body) = chunk_payload(&frames[0]);
    assert!(is_final);
    assert_eq!(body, json!({"custom": "fallback"}));
    done_metrics(&frames[1]);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "before_decode_request",
            "after_decode_request",
            "on_error",
            "close:Error",
        ],
        "Python parity: an overridden response still closes with reason Error"
    );
}

#[tokio::test]
async fn declared_stream_with_the_default_impl_surfaces_the_error() {
    let h = fallback_harness(BrokenStreamProbe, Vec::new());

    let frames = open_and_collect(&h, "s-broken", json!({"input": 1})).await;

    assert_eq!(frames.len(), 1, "no fallback chunk may ship: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("stream"),
        "the unsupported stream failure surfaces: {body}"
    );
}

#[tokio::test]
async fn decoupled_open_without_the_capability_errors_and_closes_once() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );

    // UnaryOnlyProbe does not declare decoupled: the core should not route
    // these opens to it, but when one arrives the runtime must answer with one
    // terminal error and one close hook, never a silent Done.
    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from_static(br#"{"input": 1}"#),
        meta: Some(pb::RequestMeta::default()),
        decoupled: Some(true),
        bidi: None,
    });
    tokio::spawn(async move {
        state
            .handle_stream(stream_request("s-no-decoupled", action), &outbound)
            .await;
    });

    let frames = collect_frames_until_terminal(&h).await;
    assert_eq!(frames.len(), 1, "one terminal error frame: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert_eq!(body["error"]["type"], "not_implemented");
    assert_eq!(
        *events.lock().unwrap(),
        vec!["on_error", "close:Error"],
        "the open failure drives on_error and on_stream_close exactly once"
    );
}

/// Declares `decoupled` but keeps the default (unsupported)
/// `predict_decoupled`: the runtime must surface that error, not turn the
/// sender drop into a silent Done.
struct AdvertisedDecoupledProbe;

impl Backend for AdvertisedDecoupledProbe {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        decoupled: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        }))
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Records the close reason for [`AdvertisedDecoupledProbe`].
struct DecoupledCloseRecorder(Arc<Mutex<Vec<StreamCloseReason>>>);

#[async_trait::async_trait]
impl Callback<AdvertisedDecoupledProbe> for DecoupledCloseRecorder {
    async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
        self.0.lock().unwrap().push(reason);
    }
}

#[tokio::test]
async fn advertised_decoupled_without_an_impl_errors_instead_of_done() {
    let closes = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        AdvertisedDecoupledProbe,
        vec![Arc::new(DecoupledCloseRecorder(Arc::clone(&closes)))],
    );

    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from_static(br#"{"input": 1}"#),
        meta: Some(pb::RequestMeta::default()),
        decoupled: Some(true),
        bidi: None,
    });
    tokio::spawn(async move {
        state
            .handle_stream(stream_request("s-bad-decoupled", action), &outbound)
            .await;
    });

    let frames = collect_frames_until_terminal(&h).await;
    assert_eq!(frames.len(), 1, "one terminal error frame: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert_eq!(body["error"]["type"], "not_implemented");
    assert_eq!(
        *closes.lock().unwrap(),
        vec![StreamCloseReason::Error],
        "the unsupported impl closes with Error exactly once"
    );
}

#[tokio::test]
async fn fallback_open_with_a_spent_deadline_cuts_before_predict() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );

    let frames = open_raw_with_meta_and_collect(
        &h,
        "s-fallback-past",
        br#"{"slow": true}"#,
        pb::RequestMeta {
            deadline_unix_ns: Some(now_ns() - 1_000_000),
            ..Default::default()
        },
    )
    .await;

    assert_eq!(frames.len(), 1, "only the deadline terminal: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert_eq!(body["error"]["type"], "deadline_exceeded");
    assert_eq!(
        *events.lock().unwrap(),
        vec!["close:Deadline"],
        "the close hook observes the deadline cut exactly once"
    );
}

#[tokio::test]
async fn fallback_open_cuts_a_running_predict_at_the_deadline() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = fallback_harness(
        UnaryOnlyProbe,
        vec![Arc::new(FallbackProbe {
            events: Arc::clone(&events),
            override_body: None,
        })],
    );

    let started = std::time::Instant::now();
    let frames = open_raw_with_meta_and_collect(
        &h,
        "s-fallback-deadline",
        br#"{"slow": true}"#,
        pb::RequestMeta {
            // Long enough that startup overhead under load cannot spend it
            // before decode, short enough that the sleeping predict is cut.
            deadline_unix_ns: Some(now_ns() + 300_000_000),
            ..Default::default()
        },
    )
    .await;

    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the inline predict must be aborted at the deadline, not run to completion"
    );
    assert_eq!(frames.len(), 1, "only the deadline terminal: {frames:?}");
    let body = stream_error_body(&frames[0]);
    assert_eq!(body["error"]["type"], "deadline_exceeded");
    assert_eq!(
        *events.lock().unwrap(),
        vec!["before_decode_request", "after_decode_request", "close:Deadline"],
        "the deadline cut drops the predict and closes exactly once"
    );
}
