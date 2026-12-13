// Panic containment tests for the bidi session and decoupled driver tasks.
// A model handler or callback that panics inline must not lose the stream:
// the runtime ships one structured internal error terminal, fires
// on_stream_close(Error) exactly once, reclaims the stream state, and keeps
// serving later requests. Included by `mod tests` in stream.rs.

/// Header-driven panic probe: no real inference, just enough of the Backend
/// contract for the bidi session and decoupled driver shapes, with an
/// opt-in panic at every inline user-code seam.
struct PanicProbe;

struct PanicBidi {
    panic_on_open: bool,
    panic_on_chunk: bool,
    panic_on_close: bool,
}

impl Backend for PanicProbe {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        stream: true,
        bidi: true,
        decoupled: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        if request.meta.headers.get("x-decode-panic").is_some() {
            panic!("decode probe panic");
        }
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        }))
    }

    async fn predict(&self, input: Self::Input, _ctx: &RequestContext) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }

    fn bidi_stream(
        &self,
        ctx: &RequestContext,
    ) -> Result<Box<dyn BidiStreamHandler<Self::Output>>, BackendError> {
        if ctx.meta.headers.get("x-bidi-factory-panic").is_some() {
            panic!("bidi factory probe panic");
        }
        Ok(Box::new(PanicBidi {
            panic_on_open: ctx.meta.headers.get("x-bidi-open-panic").is_some(),
            panic_on_chunk: ctx.meta.headers.get("x-bidi-chunk-panic").is_some(),
            panic_on_close: ctx.meta.headers.get("x-bidi-close-panic").is_some(),
        }))
    }

    fn stream_predict<'a>(
        &'a self,
        _input: Self::Input,
        ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        if ctx.meta.headers.get("x-stream-panic").is_some() {
            return Box::pin(futures::stream::once(async {
                panic!("stream_predict probe panic");
            }));
        }
        Box::pin(futures::stream::iter(
            (0..3).map(|index| Ok(json!({ "chunk": index }))),
        ))
    }

    async fn predict_decoupled(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
        sender: ResponseSender<Self::Output>,
    ) -> Result<(), BackendError> {
        let _ = input;
        sender.send(json!({ "chunk": 0 })).await?;
        sender.send(json!({ "chunk": 1 })).await?;
        sender.close().await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl BidiStreamHandler<Value> for PanicBidi {
    async fn on_open(
        &mut self,
        _initial_data: BidiOpen,
        _sender: &BidiSender<Value>,
    ) -> Result<(), BackendError> {
        if self.panic_on_open {
            panic!("on_open probe panic");
        }
        Ok(())
    }

    async fn on_close(&mut self, _sender: &BidiSender<Value>) -> Result<(), BackendError> {
        if self.panic_on_close {
            panic!("on_close probe panic");
        }
        Ok(())
    }

    async fn on_chunk(
        &mut self,
        _chunk: BidiChunk,
        sender: &BidiSender<Value>,
    ) -> Result<(), BackendError> {
        if self.panic_on_chunk {
            panic!("on_chunk probe panic");
        }
        sender.send(json!({ "echo": true })).await
    }
}

/// Forwards `on_stream_close` reasons to the test (Probe-typed recorder
/// cannot ride a PanicProbe harness).
struct PanicCloseRecorder(tokio::sync::mpsc::UnboundedSender<StreamCloseReason>);

#[async_trait::async_trait]
impl Callback<PanicProbe> for PanicCloseRecorder {
    async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
        let _ = self.0.send(reason);
    }
}

/// `after_predict` hook that panics at one chosen call index: drives a
/// panic inside the decoupled driver's inline `process_stream_output` tail.
struct PanicHook {
    panic_at: usize,
    predict_calls: Mutex<usize>,
}

#[async_trait::async_trait]
impl Callback<PanicProbe> for PanicHook {
    async fn after_predict(
        &self,
        _output: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let mut calls = self.predict_calls.lock().unwrap();
        let call = *calls;
        *calls += 1;
        drop(calls);
        if self.panic_at == call {
            panic!("after_predict probe panic");
        }
        Ok(CallbackFlow::Continue)
    }
}

/// Fails decoupled decode after the driver task has started.
struct PanicDecodeError;

#[async_trait::async_trait]
impl Callback<PanicProbe> for PanicDecodeError {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        Err(BackendError::internal("decode hook failed"))
    }
}

/// Typed OpenAI probe: `chat_stream` panics at the factory seam or after one
/// chunk, selected by the top-level `gate` passthrough field. The non-panic
/// gates exercise the close-notification parity: "chunk" completes after one
/// chunk, "fail" yields one error, "park" never yields.
struct PanicChat;

impl worker_backend::chat::ChatBackend for PanicChat {
    fn chat<'a>(
        &'a self,
        _request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> worker_backend::chat::OpenAiFuture<'a, worker_protocol::ChatResponse> {
        async { Err(BackendError::not_implemented("chat")) }.boxed()
    }

    fn chat_stream<'a>(
        &'a self,
        request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<worker_protocol::ChatChunk, BackendError>> {
        match request.extra.get("gate").and_then(Value::as_str) {
            Some("factory-panic") => panic!("chat_stream factory probe panic"),
            Some("mid-panic") => Box::pin(futures::stream::unfold(0u8, |step| async move {
                match step {
                    0 => Some((Ok(chat_chunk("zero")), 1)),
                    _ => panic!("chat_stream chunk probe panic"),
                }
            })),
            Some("chunk") => Box::pin(futures::stream::once(async {
                Ok(chat_chunk("zero"))
            })),
            Some("fail") => Box::pin(futures::stream::once(async {
                Err(BackendError::model_error(500, "typed probe failure"))
            })),
            Some("park") => Box::pin(futures::stream::pending()),
            _ => Box::pin(futures::stream::empty()),
        }
    }

    fn completion_stream<'a>(
        &'a self,
        request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<worker_protocol::CompletionChunk, BackendError>> {
        match request.extra.get("gate").and_then(Value::as_str) {
            Some("fail") => Box::pin(futures::stream::once(async {
                Err(BackendError::model_error(500, "typed probe failure"))
            })),
            _ => Box::pin(futures::stream::once(async {
                Ok(completion_chunk("zero"))
            })),
        }
    }
}

/// Records request state visible to the panic close notification.
struct StateCloseRecorder(tokio::sync::mpsc::UnboundedSender<Option<String>>);
#[async_trait::async_trait]
impl Callback<PanicProbe> for StateCloseRecorder {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        ctx.state.insert("from-preprocess".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn on_stream_close(&self, ctx: &RequestContext, _reason: StreamCloseReason) {
        let value = ctx.state.get::<String>().map(|value| value.as_ref().clone());
        let _ = self.0.send(value);
    }
}

/// Short-circuits decoupled decode with an early response.
struct PanicOpenEarly;

#[async_trait::async_trait]
impl Callback<PanicProbe> for PanicOpenEarly {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let response = WorkerResponse::json(&json!({ "early": true }))
            .map_err(|error| BackendError::internal(error.to_string()))?;
        Ok(CallbackFlow::Respond(response))
    }
}

/// Replaces a decoupled decode failure with a recovered response.
struct PanicRecover;

#[async_trait::async_trait]
impl Callback<PanicProbe> for PanicRecover {
    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        WorkerResponse::json(&json!({ "recovered": true }))
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// `on_stream_close` hook that panics on its first invocation only: the
/// terminal frame has already shipped when the hooks run, so containment
/// must not treat that panic as a lost terminal and ship a second one.
struct PanicOnceClose {
    panicked: Mutex<bool>,
}

#[async_trait::async_trait]
impl Callback<PanicProbe> for PanicOnceClose {
    async fn on_stream_close(&self, _ctx: &RequestContext, _reason: StreamCloseReason) {
        // Poison-safe: the first invocation panics while holding the lock.
        let mut panicked = self.panicked.lock().unwrap_or_else(|e| e.into_inner());
        if !*panicked {
            *panicked = true;
            panic!("on_stream_close probe panic");
        }
    }
}

struct PanicHarness {
    state: Arc<RuntimeState<PanicProbe>>,
    outbound: Outbound,
    frames: std::sync::mpsc::Receiver<Vec<u8>>,
    closes: UnboundedReceiver<StreamCloseReason>,
    _zmq: zmq::Context,
}

fn panic_harness(extra: Vec<Arc<dyn Callback<PanicProbe>>>) -> PanicHarness {
    panic_harness_openai(extra, None)
}

fn panic_harness_openai(
    extra: Vec<Arc<dyn Callback<PanicProbe>>>,
    openai: Option<Arc<dyn worker_backend::chat::ChatBackend>>,
) -> PanicHarness {
    let (close_tx, closes) = tokio::sync::mpsc::unbounded_channel();
    let mut callbacks: Vec<Arc<dyn Callback<PanicProbe>>> =
        vec![Arc::new(PanicCloseRecorder(close_tx))];
    callbacks.extend(extra);
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(PanicProbe)),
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
        openai,
    });
    let (outbound, frames, zmq_context) = crate::runtime::outbound::test_channel(64);
    PanicHarness {
        state,
        outbound,
        frames,
        closes,
        _zmq: zmq_context,
    }
}

/// Wrap a stream frame in the request envelope the socket loop decodes.
fn socket_frame(request: pb::StreamRequest) -> pb::Request {
    pb::Request {
        uid: String::new(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(request)),
    }
}

/// Dispatch one already-enqueued frame behind the same containment the socket
/// loop applies: a panic becomes one internal-error frame and the worker
/// keeps serving.
async fn dispatch_socket_frame(h: &PanicHarness, request: pb::StreamRequest) {
    let state = Arc::clone(&h.state);
    let outbound = h.outbound.clone();
    let stream_id = request.stream_id.clone();
    let outcome =
        std::panic::AssertUnwindSafe(state.handle(&outbound, socket_frame(request)))
            .catch_unwind()
            .await;
    match outcome {
        Ok(Outcome::Reply(response)) => outbound.send(response.encode_to_vec()),
        Ok(_) => {}
        Err(_) => outbound.send(
            stream_error_response(stream_id, &BackendError::internal("backend panicked"))
                .encode_to_vec(),
        ),
    }
}

/// Enqueue then dispatch, the order the socket thread guarantees.
async fn drive_socket_frame(h: &PanicHarness, request: pb::StreamRequest) {
    let frame = socket_frame(request.clone());
    h.state.enqueue_stream_action(&frame);
    dispatch_socket_frame(h, request).await;
}

/// Uni-stream open with explicit payload bytes and meta headers.
fn uni_open_with_data(data: &[u8], headers: &[(&str, &str)]) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::copy_from_slice(data),
        meta: Some(pb::RequestMeta {
            headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            ..Default::default()
        }),
        decoupled: None,
        bidi: None,
    })
}

/// Typed chat open gated through the top-level `gate` passthrough field the
/// PanicChat adapter reads.
fn openai_chat_open(gate: Option<&str>) -> pb::stream_request::Action {
    openai_open("chat", gate, json!({ "messages": [], "gate": gate }))
}

/// Typed completion open carrying a minimal valid CompletionRequest.
fn openai_completion_open(gate: Option<&str>) -> pb::stream_request::Action {
    openai_open("completions", gate, json!({ "prompt": "hi", "gate": gate }))
}

fn openai_open(operation: &str, gate: Option<&str>, mut data: Value) -> pb::stream_request::Action {
    if gate.is_none() {
        data.as_object_mut().unwrap().remove("gate");
    }
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from(serde_json::to_vec(&data).unwrap()),
        meta: Some(pb::RequestMeta {
            operation: Some(operation.to_string()),
            ..Default::default()
        }),
        decoupled: None,
        bidi: None,
    })
}

/// Typed open with a raw body (malformed-JSON parity probes).
fn openai_chat_open_raw(data: &[u8]) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::copy_from_slice(data),
        meta: Some(pb::RequestMeta {
            operation: Some("chat".to_string()),
            ..Default::default()
        }),
        decoupled: None,
        bidi: None,
    })
}

/// Dispatch an open frame in its own task (the socket loop shape), so the
/// test can interleave a cancel/deadline while the open is in flight.
fn spawn_socket_open(h: &PanicHarness, request: pb::StreamRequest) {
    let state = Arc::clone(&h.state);
    let outbound = h.outbound.clone();
    tokio::spawn(async move {
        let _ =
            std::panic::AssertUnwindSafe(state.handle(&outbound, socket_frame(request)))
                .catch_unwind()
                .await;
    });
}

async fn wait_panic_registered(h: &PanicHarness, stream_id: &str) {
    for _ in 0..250 {
        if panic_registered(h, stream_id) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("stream {stream_id} never registered");
}
/// Decoupled open with explicit payload bytes and meta headers.
fn decoupled_open_with_data(
    data: &[u8],
    headers: &[(&str, &str)],
) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::copy_from_slice(data),
        meta: Some(pb::RequestMeta {
            headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            ..Default::default()
        }),
        decoupled: Some(true),
        bidi: None,
    })
}

async fn open_panic_decoupled(h: &PanicHarness, stream_id: &str, headers: &[(&str, &str)]) {
    h.state
        .handle_stream(
            stream_request(stream_id, decoupled_open_with_data(b"{}", headers)),
            &h.outbound,
        )
        .await;
}

/// Mimic the socket thread for chunk/close frames against the panic probe.
async fn drive_panic(h: &PanicHarness, request: pb::StreamRequest) {
    let frame = pb::Request {
        uid: String::new(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(request.clone())),
    };
    h.state.enqueue_stream_action(&frame);
    h.state.handle_stream(request, &h.outbound).await;
}

async fn drive_panic_bidi_chunk(h: &PanicHarness, stream_id: &str) {
    drive_panic(
        h,
        stream_request(
            stream_id,
            pb::stream_request::Action::Chunk(pb::StreamChunk {
                data: Bytes::from_static(b"{}"),
            }),
        ),
    )
    .await;
}

async fn drive_panic_bidi_close(h: &PanicHarness, stream_id: &str) {
    drive_panic(
        h,
        stream_request(stream_id, pb::stream_request::Action::Close(pb::StreamClose {})),
    )
    .await;
}

fn panic_registered(h: &PanicHarness, stream_id: &str) -> bool {
    h.state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(stream_id)
}

/// Wait until the session/driver task reclaimed the stream (the containment
/// path removes it just before the close notification can be observed).
async fn wait_panic_unregistered(h: &PanicHarness, stream_id: &str) {
    for _ in 0..250 {
        if !panic_registered(h, stream_id) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("stream {stream_id} was not reclaimed");
}

/// The close notification is exactly-once: nothing more may arrive after
/// the observed reason.
async fn assert_no_second_close(closes: &mut UnboundedReceiver<StreamCloseReason>) {
    assert!(
        tokio::time::timeout(Duration::from_millis(300), closes.recv())
            .await
            .is_err(),
        "on_stream_close must fire exactly once"
    );
}

fn assert_reclaimed(h: &PanicHarness, stream_id: &str) {
    assert!(!panic_registered(h, stream_id));
    assert!(
        h.state
            .opening
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "no in-flight open mark may survive the panic"
    );
    assert!(
        match h
            .state
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(stream_id)
        {
            None => true,
            Some(PendingCommands::Queue(queue)) => queue.is_empty(),
            Some(PendingCommands::Overflowed { .. }) => false,
        },
        "no queued frames may survive the panic"
    );
}

// ===== Bidi session task panic containment =================================

#[tokio::test]
async fn bidi_on_open_panic_sends_one_error_terminal_and_reclaims() {
    let mut h = panic_harness(Vec::new());
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-open-panic", "1")])),
            &h.outbound,
        )
        .await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "b1").await;
    assert_reclaimed(&h, "b1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_on_chunk_panic_sends_one_error_terminal_and_keeps_serving() {
    let mut h = panic_harness(Vec::new());
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-chunk-panic", "1")])),
            &h.outbound,
        )
        .await;

    drive_panic_bidi_chunk(&h, "b1").await;
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "b1").await;
    assert_reclaimed(&h, "b1");
    assert_no_frame(&mut h.frames).await;

    // The panicked session must not take the worker down: a fresh bidi
    // session runs end to end.
    h.state
        .handle_stream(
            stream_request("b2", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;
    drive_panic_bidi_chunk(&h, "b2").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "echo": true }));
    drive_panic_bidi_close(&h, "b2").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
}

#[tokio::test]
async fn bidi_panic_after_cancel_ships_no_terminal_frame() {
    let mut h = panic_harness(Vec::new());
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[("x-bidi-close-panic", "1")])),
            &h.outbound,
        )
        .await;

    // The core cancels the session; the drain stops at the token and the
    // session's balanced on_close panics. The cancel already settled the
    // stream, so containment must not ship an error terminal.
    h.state
        .handle_stream(stream_request("b1", cancel_action(None)), &h.outbound)
        .await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "b1").await;
    assert_reclaimed(&h, "b1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn bidi_close_hook_panic_after_the_terminal_does_not_double_send() {
    let mut h = panic_harness(vec![Arc::new(PanicOnceClose {
        panicked: Mutex::new(false),
    })]);
    h.state
        .handle_stream(
            stream_request("b1", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;

    drive_panic_bidi_close(&h, "b1").await;
    // Done shipped before the hooks ran; the recorder observed the reason
    // before the panicking hook, and containment must not ship a second
    // terminal or re-drive the hooks.
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "b1").await;
    assert_reclaimed(&h, "b1");
    assert_no_frame(&mut h.frames).await;

    // The hook only panicked once: later sessions close normally.
    h.state
        .handle_stream(
            stream_request("b2", bidi_open_with_data(b"{}", &[])),
            &h.outbound,
        )
        .await;
    drive_panic_bidi_close(&h, "b2").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

// ===== Decoupled driver task panic containment =============================

#[tokio::test]
async fn decoupled_decode_panic_sends_one_error_terminal_and_reclaims() {
    let mut h = panic_harness(Vec::new());
    open_panic_decoupled(&h, "s1", &[("x-decode-panic", "1")]).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "s1").await;
    assert_reclaimed(&h, "s1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_output_hook_panic_sends_one_error_terminal_and_keeps_serving() {
    let mut h = panic_harness(vec![Arc::new(PanicHook {
        panic_at: 1,
        predict_calls: Mutex::new(0),
    })]);
    open_panic_decoupled(&h, "s1", &[]).await;

    // Chunk 0 encoded cleanly; the hook panics on chunk 1 inside the
    // driver's inline per-chunk tail.
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 0 }));
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "s1").await;
    assert_reclaimed(&h, "s1");
    assert_no_frame(&mut h.frames).await;

    // The worker keeps serving: a fresh decoupled stream runs end to end.
    open_panic_decoupled(&h, "s2", &[]).await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 0 }));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 1 }));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
}

#[tokio::test]
async fn decoupled_close_hook_panic_after_the_terminal_does_not_double_send() {
    let mut h = panic_harness(vec![Arc::new(PanicOnceClose {
        panicked: Mutex::new(false),
    })]);
    open_panic_decoupled(&h, "s1", &[]).await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 0 }));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 1 }));
    recv_done(&mut h.frames).await;
    // The panicking close hook must not trigger a second terminal, and the
    // hooks must not be re-driven.
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "s1").await;
    assert_reclaimed(&h, "s1");
    assert_no_frame(&mut h.frames).await;

    // Later streams close normally.
    open_panic_decoupled(&h, "s2", &[]).await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 0 }));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 1 }));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn decoupled_early_close_hook_panic_does_not_double_send() {
    let mut h = panic_harness(vec![
        Arc::new(PanicOpenEarly),
        Arc::new(PanicOnceClose {
            panicked: Mutex::new(false),
        }),
    ]);
    open_panic_decoupled(&h, "s1", &[]).await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "early": true }));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "s1").await;
    assert_reclaimed(&h, "s1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_decode_error_close_hook_panic_does_not_double_send() {
    let mut h = panic_harness(vec![
        Arc::new(PanicDecodeError),
        Arc::new(PanicOnceClose {
            panicked: Mutex::new(false),
        }),
    ]);
    open_panic_decoupled(&h, "s1", &[]).await;

    recv_stream_error(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "s1").await;
    assert_reclaimed(&h, "s1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_recovered_close_hook_panic_does_not_double_send() {
    let mut h = panic_harness(vec![
        Arc::new(PanicDecodeError),
        Arc::new(PanicRecover),
        Arc::new(PanicOnceClose {
            panicked: Mutex::new(false),
        }),
    ]);
    open_panic_decoupled(&h, "s1", &[]).await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "recovered": true }));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "s1").await;
    assert_reclaimed(&h, "s1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_panic_close_preserves_the_request_context() {
    let (state_tx, mut state_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut h = panic_harness(vec![
        Arc::new(StateCloseRecorder(state_tx)),
        Arc::new(PanicHook {
            panic_at: 1,
            predict_calls: Mutex::new(0),
        }),
    ]);
    open_panic_decoupled(&h, "s1", &[]).await;

    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 0 }));
    recv_stream_error(&mut h.frames).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), state_rx.recv())
            .await
            .expect("state-observing close notification")
            .flatten()
            .as_deref(),
        Some("from-preprocess"),
        "panic containment must close with the live request context, not a fresh one"
    );
}

// ===== Inline uni-stream panic containment =================================

#[tokio::test]
async fn uni_stream_predict_panic_sends_one_error_terminal_and_reclaims() {
    let mut h = panic_harness(Vec::new());
    drive_socket_frame(
        &h,
        stream_request("u1", uni_open_with_data(b"{}", &[("x-stream-panic", "1")])),
    )
    .await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "u1");
    assert_no_frame(&mut h.frames).await;

    // The panicked stream must not take the worker down: a fresh uni stream
    // runs end to end.
    drive_socket_frame(&h, stream_request("u2", uni_open_with_data(b"{}", &[]))).await;
    for index in 0..3 {
        assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": index }));
    }
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
}

#[tokio::test]
async fn uni_stream_output_hook_panic_mid_stream_sends_one_error_and_reclaims() {
    let mut h = panic_harness(vec![Arc::new(PanicHook {
        panic_at: 1,
        predict_calls: Mutex::new(0),
    })]);
    drive_socket_frame(&h, stream_request("u1", uni_open_with_data(b"{}", &[]))).await;

    // Chunk 0 encoded cleanly; the hook panics on chunk 1 inside the inline
    // stream pipeline.
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": 0 }));
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "u1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn uni_stream_close_hook_panic_does_not_double_notify() {
    let mut h = panic_harness(vec![Arc::new(PanicOnceClose {
        panicked: Mutex::new(false),
    })]);
    drive_socket_frame(&h, stream_request("u1", uni_open_with_data(b"{}", &[]))).await;

    for index in 0..3 {
        assert_eq!(recv_chunk(&mut h.frames).await, json!({ "chunk": index }));
    }
    // The panicking close hook cuts the stream before the Done frame: one
    // error terminal, and the hooks must not be re-driven.
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "u1");
    assert_no_frame(&mut h.frames).await;
}

// ===== Typed OpenAI stream panic containment ===============================

#[tokio::test]
async fn openai_chat_factory_panic_reclaims_and_notifies() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    drive_socket_frame(
        &h,
        stream_request("t1", openai_chat_open(Some("factory-panic"))),
    )
    .await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_chat_chunk_panic_after_one_chunk_reclaims() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    drive_socket_frame(
        &h,
        stream_request("t1", openai_chat_open(Some("mid-panic"))),
    )
    .await;

    // One typed chunk shipped; the adapter panics on the next poll.
    let frame = recv_frame(&mut h.frames).await;
    assert!(
        matches!(
            frame.payload,
            Some(pb::response::Payload::Stream(ref stream))
                if matches!(stream.payload, Some(pb::stream_response::Payload::Chunk(_)))
        ),
        "expected a chat chunk, got {:?}",
        frame.payload
    );
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

// ===== Typed OpenAI close-notification parity ==============================

#[tokio::test]
async fn openai_chat_stream_fires_close_done_once_on_completion() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    drive_socket_frame(&h, stream_request("t1", openai_chat_open(Some("chunk")))).await;

    let frame = recv_frame(&mut h.frames).await;
    assert!(
        matches!(
            frame.payload,
            Some(pb::response::Payload::Stream(ref stream))
                if matches!(stream.payload, Some(pb::stream_response::Payload::Chunk(_)))
        ),
        "expected a chat chunk, got {:?}",
        frame.payload
    );
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_chat_stream_fires_close_error_once_on_failure() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    drive_socket_frame(&h, stream_request("t1", openai_chat_open(Some("fail")))).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "typed probe failure");
    // Python parity: a chunk error is followed by Done, then close hooks
    // observe Error.
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_chat_stream_fires_close_error_once_on_invalid_json() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    drive_socket_frame(&h, stream_request("t1", openai_chat_open_raw(b"{oops"))).await;

    let error = recv_stream_error(&mut h.frames).await;
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid chat request"),
        "unexpected error: {error}"
    );
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_chat_stream_fires_close_cancel_once_on_cancel() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    spawn_socket_open(&h, stream_request("t1", openai_chat_open(Some("park"))));
    wait_panic_registered(&h, "t1").await;

    // A parked typed stream ends with close(Cancel) and no terminal frame
    // (Python `_consume_chat_stream` CancelledError parity).
    dispatch_socket_frame(&h, stream_request("t1", cancel_action(None))).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    assert_no_second_close(&mut h.closes).await;
    wait_panic_unregistered(&h, "t1").await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_chat_stream_fires_close_error_once_on_deadline() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    let deadline_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64 + 50_000_000)
        .unwrap_or_default();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from(serde_json::to_vec(&json!({ "messages": [], "gate": "park" })).unwrap()),
        meta: Some(pb::RequestMeta {
            operation: Some("chat".to_string()),
            deadline_unix_ns: Some(deadline_ns),
            ..Default::default()
        }),
        decoupled: None,
        bidi: None,
    });
    drive_socket_frame(&h, stream_request("t1", action)).await;

    // The deadline cut ships the deadline frame and no Done; close hooks
    // observe Error (StreamCloseReason::Deadline maps to "error").
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "deadline_exceeded");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Deadline);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_deadline_cut_close_hook_panic_does_not_double_send() {
    let mut h = panic_harness_openai(
        vec![Arc::new(PanicOnceClose {
            panicked: Mutex::new(false),
        })],
        Some(Arc::new(PanicChat)),
    );
    let deadline_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64 + 50_000_000)
        .unwrap_or_default();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from(serde_json::to_vec(&json!({ "messages": [], "gate": "park" })).unwrap()),
        meta: Some(pb::RequestMeta {
            operation: Some("chat".to_string()),
            deadline_unix_ns: Some(deadline_ns),
            ..Default::default()
        }),
        decoupled: None,
        bidi: None,
    });
    drive_socket_frame(&h, stream_request("t1", action)).await;

    // The deadline cut shipped its terminal frame before the close hooks ran;
    // a panic in `on_stream_close` must not be mistaken for a lost terminal
    // and produce a second "backend panicked" frame.
    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["type"], "deadline_exceeded");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Deadline);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_completion_stream_fires_close_once() {
    let mut h = panic_harness_openai(Vec::new(), Some(Arc::new(PanicChat)));
    drive_socket_frame(
        &h,
        stream_request("t1", openai_completion_open(Some("fail"))),
    )
    .await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "typed probe failure");
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn openai_close_hook_panic_after_the_terminal_does_not_double_send() {
    let mut h = panic_harness_openai(
        vec![Arc::new(PanicOnceClose {
            panicked: Mutex::new(false),
        })],
        Some(Arc::new(PanicChat)),
    );
    drive_socket_frame(&h, stream_request("t1", openai_chat_open(Some("chunk")))).await;

    let frame = recv_frame(&mut h.frames).await;
    assert!(
        matches!(
            frame.payload,
            Some(pb::response::Payload::Stream(ref stream))
                if matches!(stream.payload, Some(pb::stream_response::Payload::Chunk(_)))
        ),
        "expected a chat chunk, got {:?}",
        frame.payload
    );
    recv_done(&mut h.frames).await;
    // The terminal shipped before the hooks ran; the panicking close hook
    // must not trigger a second terminal or a re-driven notification.
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "t1");
    assert_no_frame(&mut h.frames).await;
}

// ===== Bidi factory panic containment ======================================

#[tokio::test]
async fn bidi_factory_panic_runs_the_error_tail_and_reclaims() {
    let mut h = panic_harness(Vec::new());
    drive_socket_frame(
        &h,
        stream_request(
            "b1",
            bidi_open_with_data(b"{}", &[("x-bidi-factory-panic", "1")]),
        ),
    )
    .await;

    let error = recv_stream_error(&mut h.frames).await;
    assert_eq!(error["error"]["message"], "backend panicked");
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert_no_second_close(&mut h.closes).await;
    assert_reclaimed(&h, "b1");
    assert_no_frame(&mut h.frames).await;

    // The panicked factory must not take the worker down: a fresh bidi
    // session runs end to end.
    drive_socket_frame(&h, stream_request("b2", bidi_open_with_data(b"{}", &[]))).await;
    drive_panic_bidi_chunk(&h, "b2").await;
    assert_eq!(recv_chunk(&mut h.frames).await, json!({ "echo": true }));
    drive_panic_bidi_close(&h, "b2").await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
    assert_no_second_close(&mut h.closes).await;
}
