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
    ) -> Result<Self::Input, BackendError> {
        if request.meta.headers.get("x-decode-panic").is_some() {
            panic!("decode probe panic");
        }
        Ok(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        })
    }

    async fn predict(&self, input: Self::Input, _ctx: &RequestContext) -> Result<Self::Output, BackendError> {
        Ok(input)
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
        Ok(Box::new(PanicBidi {
            panic_on_open: ctx.meta.headers.get("x-bidi-open-panic").is_some(),
            panic_on_chunk: ctx.meta.headers.get("x-bidi-chunk-panic").is_some(),
            panic_on_close: ctx.meta.headers.get("x-bidi-close-panic").is_some(),
        }))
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
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashSet::new()),
        cb: tokio::sync::Mutex::new(None),
        openai: None,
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
        h.state
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(stream_id)
            .is_none_or(Vec::is_empty),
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
