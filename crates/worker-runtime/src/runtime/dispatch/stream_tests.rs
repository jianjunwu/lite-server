// Tests for the stream dispatch module, split out of stream.rs to
// keep both files under the line ratchet. Included by `mod tests` there.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::stream::BoxStream;
use futures::FutureExt;
use serde_json::{json, Value};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::Notify;
use worker_protocol::CapabilitySet;
use worker_sdk::sender::BidiStreamHandler;
use worker_sdk::wire::WorkerResponse;

/// Grace-cancel probe: gated streams emit one chunk, park until the test
/// releases them (or the cancellation token fires), then try one more
/// chunk — the wire shape of a model wrapping up inside a grace window.
struct Probe {
    release: Arc<Notify>,
    /// Backend entry-point counters: a cancel that wins the race against an
    /// open must leave these at zero (the runtime never starts user code).
    stream_predict_calls: Arc<AtomicUsize>,
    predict_decoupled_calls: Arc<AtomicUsize>,
    /// Model-held sender clones, stashed so tests can push after the
    /// runtime reclaimed the stream.
    decoupled_stash: Arc<Mutex<Option<ResponseSender<Value>>>>,
    bidi_stash: Arc<Mutex<Option<BidiSender<Value>>>>,
    /// `on_close` invocations across every bidi session, including quiet
    /// closes whose pushes never reach the wire.
    bidi_close_calls: Arc<Mutex<usize>>,
    /// Every `on_open`/`on_chunk` input, so tests can assert the payload
    /// the content-type dispatch produced.
    bidi_opens: Arc<Mutex<Vec<BidiOpen>>>,
    bidi_chunks: Arc<Mutex<Vec<BidiChunk>>>,
}

impl Backend for Probe {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    // Declare every shape this probe implements: the runtime keys its
    // unary fallbacks on the declaration, so an undeclared stream open
    // would take the predict-once fallback instead of `Backend::stream_predict`.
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

    fn stream_predict<'a>(
        &'a self,
        input: Self::Input,
        ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        self.stream_predict_calls.fetch_add(1, Ordering::SeqCst);
        let gate = input
            .get("gate")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let release = self.release.clone();
        let token = ctx.cancellation.clone();
        Box::pin(futures::stream::unfold(
            (0u8, gate, release, token),
            |(step, gate, release, token)| async move {
                match step {
                    0 => Some((Ok(json!({ "chunk": 0 })), (1, gate, release, token))),
                    1 if gate == "release" => {
                        tokio::select! {
                            _ = release.notified() => {}
                            _ = token.cancelled() => {}
                        }
                        Some((Ok(json!({ "chunk": 1 })), (2, gate, release, token)))
                    }
                    1 if gate == "token" => {
                        token.cancelled().await;
                        // Yield once more so the runtime loop observes the
                        // flipped token; this chunk must never reach the wire.
                        Some((Ok(json!({ "chunk": 1 })), (2, gate, release, token)))
                    }
                    1 if gate == "park" => {
                        // Never yields again: only an interruptible runtime
                        // wait can reclaim this stream.
                        futures::future::pending::<()>().await;
                        None
                    }
                    1 if gate == "model_deadline" => Some((
                        Err(BackendError::deadline_exceeded("model deadline")),
                        (2, gate, release, token),
                    )),
                    _ => None,
                }
            },
        ))
    }

    async fn predict_decoupled(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
        sender: ResponseSender<Self::Output>,
    ) -> Result<(), BackendError> {
        self.predict_decoupled_calls.fetch_add(1, Ordering::SeqCst);
        *self.decoupled_stash.lock().unwrap() = Some(sender.clone());
        let gate = input
            .get("gate")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        sender.send(json!({ "chunk": 0 })).await?;
        match gate.as_str() {
            "release" => {
                tokio::select! {
                    _ = self.release.notified() => {}
                    _ = ctx.cancellation.cancelled() => {}
                }
            }
            "token" => ctx.cancellation.cancelled().await,
            // Keeps producing past any reasonable deadline, deliberately
            // ignoring the cancellation token: only a deadline check in the
            // driver loop can cut it.
            "trickle" => {
                for index in 0..100u64 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let _ = sender.send(json!({ "trickle": index })).await;
                }
            }
            _ => {}
        }
        // Best-effort tail: after a forced cancel the sender is closed and
        // both calls fail without emitting.
        let _ = sender.send(json!({ "chunk": 1 })).await;
        let _ = sender.close().await;
        Ok(())
    }

    fn bidi_stream(
        &self,
        ctx: &RequestContext,
    ) -> Result<Box<dyn BidiStreamHandler<Self::Output>>, BackendError> {
        // Opt-in backend rejection so tests can drive an open that fails
        // before any session exists.
        if ctx.meta.headers.get("x-bidi-fail").is_some() {
            return Err(BackendError::internal("bidi rejected"));
        }
        Ok(Box::new(ProbeBidi {
            stash: self.bidi_stash.clone(),
            close_calls: self.bidi_close_calls.clone(),
            opens: self.bidi_opens.clone(),
            chunks: self.bidi_chunks.clone(),
            // Open-phase pushes are opted in via meta headers so existing
            // tests keep a quiet on_open/on_close.
            push_on_open: ctx.meta.headers.get("x-bidi-open").is_some(),
            push_on_close: ctx.meta.headers.get("x-bidi-close").is_some(),
            retain_on_open: ctx.meta.headers.get("x-bidi-retain-open").is_some(),
            fail_on_open: ctx.meta.headers.get("x-bidi-open-fail").is_some(),
            fail_on_chunk: ctx.meta.headers.get("x-bidi-chunk-fail").is_some(),
        }))
    }
}

struct ProbeBidi {
    stash: Arc<Mutex<Option<BidiSender<Value>>>>,
    close_calls: Arc<Mutex<usize>>,
    opens: Arc<Mutex<Vec<BidiOpen>>>,
    chunks: Arc<Mutex<Vec<BidiChunk>>>,
    push_on_open: bool,
    push_on_close: bool,
    retain_on_open: bool,
    fail_on_open: bool,
    fail_on_chunk: bool,
}

#[async_trait::async_trait]
impl BidiStreamHandler<Value> for ProbeBidi {
    async fn on_open(
        &mut self,
        initial_data: BidiOpen,
        sender: &BidiSender<Value>,
    ) -> Result<(), BackendError> {
        self.opens.lock().unwrap().push(initial_data);
        if self.fail_on_open {
            return Err(BackendError::internal("open failed"));
        }
        if self.retain_on_open {
            *self.stash.lock().unwrap() = Some(sender.clone());
        }
        if self.push_on_open {
            sender.send(json!({ "open": true })).await?;
        }
        Ok(())
    }

    async fn on_close(&mut self, sender: &BidiSender<Value>) -> Result<(), BackendError> {
        *self.close_calls.lock().unwrap() += 1;
        if self.push_on_close {
            sender.send(json!({ "final": true })).await?;
        }
        Ok(())
    }

    async fn on_chunk(
        &mut self,
        chunk: BidiChunk,
        sender: &BidiSender<Value>,
    ) -> Result<(), BackendError> {
        self.chunks.lock().unwrap().push(chunk.clone());
        if self.fail_on_chunk {
            return Err(BackendError::internal("chunk failed"));
        }
        // The marker is a JSON object: a default (JSON) session parses every
        // chunk before on_chunk, so a bare non-JSON marker would now be a
        // terminal 400.
        if chunk.data.as_ref() == b"{\"from-open\":true}" {
            let on_open = self.stash.lock().unwrap().clone();
            return on_open
                .expect("on_open sender was stashed")
                .send(json!({ "open_late": true }))
                .await;
        }
        // Only marker chunks stash a sender clone: a held clone keeps the
        // output channel open, so an unconditional stash would park the
        // drain join of every bidi test that closes its session.
        if chunk.data.windows(5).any(|window| window == b"stash") {
            *self.stash.lock().unwrap() = Some(sender.clone());
        }
        sender.send(json!({ "echo": true })).await
    }
}

/// Forwards `on_stream_close` reasons to the test.
struct CloseRecorder(tokio::sync::mpsc::UnboundedSender<StreamCloseReason>);

#[async_trait::async_trait]
impl Callback<Probe> for CloseRecorder {
    async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
        let _ = self.0.send(reason);
    }
}

/// Reports when the backend stream it rides on is dropped; a parked stream
/// that is never reclaimed never reports.
struct DropNote {
    label: &'static str,
    drops: tokio::sync::mpsc::UnboundedSender<&'static str>,
}

impl Drop for DropNote {
    fn drop(&mut self) {
        let _ = self.drops.send(self.label);
    }
}

/// Typed OpenAI probe: chat/completion streams read their gate from the
/// request's passthrough fields. "token" yields one more chunk after the
/// cancel token flips (it must never reach the wire); "park" never yields
/// again, so only an interruptible runtime wait can reclaim the stream.
struct OpenAiProbe {
    drops: tokio::sync::mpsc::UnboundedSender<&'static str>,
    chat_stream_calls: Arc<AtomicUsize>,
}

fn openai_gate(extra: &serde_json::Map<String, Value>) -> String {
    extra
        .get("gate")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn chat_chunk(content: &str) -> worker_protocol::ChatChunk {
    worker_protocol::ChatChunk {
        id: "chatcmpl-1".to_string(),
        object: "chat.completion.chunk".to_string(),
        created: 1,
        model: "echo".to_string(),
        choices: vec![worker_protocol::ChatChunkChoice {
            index: 0,
            delta: worker_protocol::ChatDelta {
                role: None,
                content: Some(content.to_string()),
                tool_calls: None,
                extra: serde_json::Map::new(),
            },
            finish_reason: None,
            logprobs: None,
            extra: serde_json::Map::new(),
        }],
        usage: None,
        extra: serde_json::Map::new(),
    }
}

/// A chunk carrying the vendor extensions a provider may emit at every level:
/// delta fields, the choice, the chunk top level, and usage detail maps.
fn extension_chunk() -> worker_protocol::ChatChunk {
    let mut chunk = chat_chunk("extended");
    let choice = &mut chunk.choices[0];
    choice
        .delta
        .extra
        .insert("reasoning_content".to_string(), json!("because"));
    choice
        .delta
        .extra
        .insert("refusal".to_string(), Value::Null);
    choice
        .extra
        .insert("service_tier".to_string(), json!("default"));
    chunk
        .extra
        .insert("system_fingerprint".to_string(), json!("fp_123"));
    let mut usage = worker_protocol::ChatUsage::new(2, 4);
    usage.extra.insert(
        "prompt_tokens_details".to_string(),
        json!({"cached_tokens": 1}),
    );
    usage.extra.insert(
        "completion_tokens_details".to_string(),
        json!({"reasoning_tokens": 3}),
    );
    chunk.usage = Some(usage);
    chunk
}

fn completion_chunk(text: &str) -> worker_protocol::CompletionChunk {
    worker_protocol::CompletionChunk {
        id: "cmpl-1".to_string(),
        object: "text_completion".to_string(),
        created: 1,
        model: "echo".to_string(),
        choices: vec![worker_protocol::CompletionChoice {
            index: 0,
            text: text.to_string(),
            finish_reason: None,
            logprobs: None,
        }],
        usage: None,
    }
}

impl worker_backend::chat::ChatBackend for OpenAiProbe {
    fn chat<'a>(
        &'a self,
        request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> worker_backend::chat::OpenAiFuture<'a, worker_protocol::ChatResponse> {
        async move {
            let usage = request
                .extra
                .get("usage")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                .then(|| worker_protocol::ChatUsage::new(3, 5));
            Ok(worker_protocol::ChatResponse {
                id: "chatcmpl-1".to_string(),
                object: "chat.completion".to_string(),
                created: 1,
                model: "echo".to_string(),
                choices: Vec::new(),
                usage,
                extra: serde_json::Map::new(),
            })
        }
        .boxed()
    }

    fn chat_stream<'a>(
        &'a self,
        request: ChatRequest,
        ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<worker_protocol::ChatChunk, BackendError>> {
        self.chat_stream_calls.fetch_add(1, Ordering::SeqCst);
        let gate = openai_gate(&request.extra);
        let token = ctx.cancellation.clone();
        let note = DropNote {
            label: "chat",
            drops: self.drops.clone(),
        };
        Box::pin(futures::stream::unfold(
            (0u8, gate, token, note),
            |(step, gate, token, note)| async move {
                match step {
                    0 => Some((Ok(chat_chunk("zero")), (1, gate, token, note))),
                    1 if gate == "token" => {
                        token.cancelled().await;
                        Some((Ok(chat_chunk("late")), (2, gate, token, note)))
                    }
                    1 if gate == "usage" => Some((
                        Ok(worker_protocol::ChatChunk {
                            usage: Some(worker_protocol::ChatUsage::new(3, 5)),
                            ..chat_chunk("done")
                        }),
                        (2, gate, token, note),
                    )),
                    1 if gate == "extensions" => {
                        Some((Ok(extension_chunk()), (2, gate, token, note)))
                    }
                    1 if gate == "park" => {
                        futures::future::pending::<()>().await;
                        None
                    }
                    _ => None,
                }
            },
        ))
    }

    fn completion_stream<'a>(
        &'a self,
        request: CompletionRequest,
        ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<worker_protocol::CompletionChunk, BackendError>> {
        let gate = openai_gate(&request.extra);
        let token = ctx.cancellation.clone();
        let note = DropNote {
            label: "completion",
            drops: self.drops.clone(),
        };
        Box::pin(futures::stream::unfold(
            (0u8, gate, token, note),
            |(step, gate, token, note)| async move {
                match step {
                    0 => Some((Ok(completion_chunk("zero")), (1, gate, token, note))),
                    1 if gate == "token" => {
                        token.cancelled().await;
                        Some((Ok(completion_chunk("late")), (2, gate, token, note)))
                    }
                    _ => None,
                }
            },
        ))
    }
}

struct Harness {
    state: Arc<RuntimeState<Probe>>,
    outbound: Outbound,
    frames: std::sync::mpsc::Receiver<Vec<u8>>,
    closes: UnboundedReceiver<StreamCloseReason>,
    openai_drops: UnboundedReceiver<&'static str>,
    release: Arc<Notify>,
    stream_predict_calls: Arc<AtomicUsize>,
    predict_decoupled_calls: Arc<AtomicUsize>,
    chat_stream_calls: Arc<AtomicUsize>,
    decoupled_stash: Arc<Mutex<Option<ResponseSender<Value>>>>,
    bidi_stash: Arc<Mutex<Option<BidiSender<Value>>>>,
    bidi_close_calls: Arc<Mutex<usize>>,
    bidi_opens: Arc<Mutex<Vec<BidiOpen>>>,
    bidi_chunks: Arc<Mutex<Vec<BidiChunk>>>,
    _zmq: zmq::Context,
}

fn harness() -> Harness {
    harness_with(Vec::new())
}

/// Harness with extra callbacks registered after the close recorder.
fn harness_with(extra: Vec<Arc<dyn Callback<Probe>>>) -> Harness {
    let release = Arc::new(Notify::new());
    let (close_tx, closes) = tokio::sync::mpsc::unbounded_channel();
    let (drop_tx, openai_drops) = tokio::sync::mpsc::unbounded_channel();
    let stream_predict_calls = Arc::new(AtomicUsize::new(0));
    let predict_decoupled_calls = Arc::new(AtomicUsize::new(0));
    let chat_stream_calls = Arc::new(AtomicUsize::new(0));
    let decoupled_stash = Arc::new(Mutex::new(None));
    let bidi_stash = Arc::new(Mutex::new(None));
    let bidi_close_calls = Arc::new(Mutex::new(0));
    let bidi_opens = Arc::new(Mutex::new(Vec::new()));
    let bidi_chunks = Arc::new(Mutex::new(Vec::new()));
    let mut callbacks: Vec<Arc<dyn Callback<Probe>>> = vec![Arc::new(CloseRecorder(close_tx))];
    callbacks.extend(extra);
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(Probe {
            release: release.clone(),
            stream_predict_calls: stream_predict_calls.clone(),
            predict_decoupled_calls: predict_decoupled_calls.clone(),
            decoupled_stash: decoupled_stash.clone(),
            bidi_stash: bidi_stash.clone(),
            bidi_close_calls: bidi_close_calls.clone(),
            bidi_opens: bidi_opens.clone(),
            bidi_chunks: bidi_chunks.clone(),
        })),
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
        openai: Some(Arc::new(OpenAiProbe {
            drops: drop_tx,
            chat_stream_calls: chat_stream_calls.clone(),
        })),
    });
    let (outbound, frames, zmq_context) = crate::runtime::outbound::test_channel(64);
    Harness {
        state,
        outbound,
        frames,
        closes,
        openai_drops,
        release,
        stream_predict_calls,
        predict_decoupled_calls,
        chat_stream_calls,
        decoupled_stash,
        bidi_stash,
        bidi_close_calls,
        bidi_opens,
        bidi_chunks,
        _zmq: zmq_context,
    }
}

fn stream_request(stream_id: &str, action: pb::stream_request::Action) -> pb::StreamRequest {
    pb::StreamRequest {
        stream_id: stream_id.to_string(),
        action: Some(action),
    }
}

fn open_action(data: Value, decoupled: bool, bidi: bool) -> pb::stream_request::Action {
    pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from(serde_json::to_vec(&data).unwrap()),
        meta: Some(pb::RequestMeta::default()),
        decoupled: decoupled.then_some(true),
        bidi: bidi.then_some(true),
    })
}

fn cancel_action(grace_ms: Option<u32>) -> pb::stream_request::Action {
    pb::stream_request::Action::Cancel(pb::StreamCancel {
        reason: Some("recycle".to_string()),
        grace_ms,
    })
}

/// Spawn an open frame the way the socket loop does (one task per frame).
fn spawn_open(h: &Harness, stream_id: &str, data: Value, decoupled: bool) {
    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let request = stream_request(stream_id, open_action(data, decoupled, false));
    tokio::spawn(async move {
        state.handle_stream(request, &outbound).await;
    });
}

/// Open frame carrying explicit meta (deadline, typed operation).
fn spawn_open_with_meta(h: &Harness, stream_id: &str, data: Value, meta: pb::RequestMeta) {
    let state = h.state.clone();
    let outbound = h.outbound.clone();
    let action = pb::stream_request::Action::Open(pb::StreamOpen {
        data: Bytes::from(serde_json::to_vec(&data).unwrap()),
        meta: Some(meta),
        decoupled: None,
        bidi: None,
    });
    let request = stream_request(stream_id, action);
    tokio::spawn(async move {
        state.handle_stream(request, &outbound).await;
    });
}

fn open_meta(operation: Option<&str>, deadline_unix_ns: Option<i64>) -> pb::RequestMeta {
    pb::RequestMeta {
        operation: operation.map(str::to_string),
        deadline_unix_ns,
        ..Default::default()
    }
}

/// Mimic the socket thread for chunk/close frames: queue, then dispatch.
async fn drive(h: &Harness, request: pb::StreamRequest) {
    let frame = pb::Request {
        uid: String::new(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(request.clone())),
    };
    h.state.enqueue_stream_action(&frame);
    h.state.handle_stream(request, &h.outbound).await;
}

/// Poll the sync outbound receiver without parking the test's runtime
/// thread; the channel is std because production senders span both sync and
/// async contexts.
async fn recv_frame(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) -> pb::Response {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let bytes = loop {
        match frames.try_recv() {
            Ok(bytes) => break bytes,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for a worker frame"
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                panic!("outbound channel closed")
            }
        }
    };
    pb::Response::decode(bytes.as_slice()).expect("decode worker frame")
}

async fn recv_chunk(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) -> Value {
    match recv_frame(frames).await.payload {
        Some(pb::response::Payload::Stream(stream)) => match stream.payload {
            Some(pb::stream_response::Payload::Chunk(chunk)) => {
                serde_json::from_slice(&chunk.data).expect("chunk JSON")
            }
            other => panic!("expected a chunk frame, got {other:?}"),
        },
        other => panic!("expected a stream frame, got {other:?}"),
    }
}

async fn recv_done(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) {
    let response = recv_frame(frames).await;
    let Some(pb::response::Payload::Stream(stream)) = response.payload else {
        panic!("expected a stream frame, got {:?}", response.payload);
    };
    assert!(
        matches!(stream.payload, Some(pb::stream_response::Payload::Done(_))),
        "expected a Done frame, got {:?}",
        stream.payload
    );
}

/// Receive a StreamError frame and parse its structured JSON body.
async fn recv_stream_error(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) -> Value {
    match recv_frame(frames).await.payload {
        Some(pb::response::Payload::Stream(stream)) => match stream.payload {
            Some(pb::stream_response::Payload::Error(error)) => {
                serde_json::from_str(&error.message).expect("stream error JSON")
            }
            other => panic!("expected an error frame, got {other:?}"),
        },
        other => panic!("expected a stream frame, got {other:?}"),
    }
}

async fn recv_close(closes: &mut UnboundedReceiver<StreamCloseReason>) -> StreamCloseReason {
    tokio::time::timeout(Duration::from_secs(5), closes.recv())
        .await
        .expect("timed out waiting for on_stream_close")
        .expect("close recorder dropped")
}

/// Assert nothing else reaches the wire. The bounded wait only guards
/// this negative check; every positive signal above is event-driven.
async fn assert_no_frame(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) {
    let deadline = std::time::Instant::now() + Duration::from_millis(200);
    while std::time::Instant::now() < deadline {
        if let Ok(frame) = frames.try_recv() {
            panic!("unexpected frame after the terminal decision: {frame:?}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn registered(h: &Harness, stream_id: &str) -> bool {
    h.state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(stream_id)
}

#[tokio::test]
async fn uni_grace_cancel_lets_the_stream_finish_inside_the_window() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "release"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    // A long window: expiry must not interfere with the wrap-up.
    h.state
        .handle_stream(
            stream_request("s1", cancel_action(Some(30_000))),
            &h.outbound,
        )
        .await;
    assert!(
        registered(&h, "s1"),
        "a grace cancel must not reclaim the stream inside the window"
    );

    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn uni_grace_cancel_forces_cancellation_at_expiry() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "token"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    h.state
        .handle_stream(stream_request("s1", cancel_action(Some(60))), &h.outbound)
        .await;
    assert!(
        registered(&h, "s1"),
        "a grace cancel must not reclaim the stream before the window expires"
    );

    // The model never wraps up: the hard cancel fires at expiry, with no
    // terminal frame on the wire.
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn decoupled_grace_cancel_lets_the_model_close_inside_the_window() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "release"}), true);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    h.state
        .handle_stream(
            stream_request("s1", cancel_action(Some(30_000))),
            &h.outbound,
        )
        .await;
    assert!(
        registered(&h, "s1"),
        "a grace cancel must not reclaim the stream inside the window"
    );

    // The sender stays usable inside the window: the model pushes one
    // more chunk and ends the stream with a normal Done.
    h.release.notify_one();
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 1}));
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn decoupled_grace_cancel_forces_cancellation_at_expiry() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "token"}), true);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    h.state
        .handle_stream(stream_request("s1", cancel_action(Some(60))), &h.outbound)
        .await;
    assert!(
        registered(&h, "s1"),
        "a grace cancel must not reclaim the stream before the window expires"
    );

    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn cancel_without_grace_stays_immediate() {
    let mut h = harness();
    for (stream_id, grace_ms) in [("s-absent", None), ("s-zero", Some(0))] {
        spawn_open(&h, stream_id, json!({"gate": "token"}), false);
        assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));
        h.state
            .handle_stream(
                stream_request(stream_id, cancel_action(grace_ms)),
                &h.outbound,
            )
            .await;
        assert!(
            !registered(&h, stream_id),
            "grace_ms {grace_ms:?} must cancel immediately"
        );
        assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    }
}

#[tokio::test]
async fn bidi_grace_cancel_is_a_no_op() {
    let mut h = harness();
    h.state
        .handle_stream(
            stream_request("b1", open_action(json!({}), false, true)),
            &h.outbound,
        )
        .await;

    // Python parity: a grace cancel never touches a bidi session (the
    // core evicts those client-side after the window).
    h.state
        .handle_stream(stream_request("b1", cancel_action(Some(60))), &h.outbound)
        .await;
    assert!(
        registered(&h, "b1"),
        "a grace cancel must not touch a bidi session"
    );

    // The session still answers chunks and a client close ends it.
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
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"echo": true}));
    drive(
        &h,
        stream_request("b1", pb::stream_request::Action::Close(pb::StreamClose {})),
    )
    .await;
    recv_done(&mut h.frames).await;
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Done);
}

#[tokio::test]
async fn grace_cancel_that_beats_the_open_still_expires() {
    let mut h = harness();
    // The cancel frame is handled before the open task registered its
    // stream (each frame runs in its own task).
    h.state
        .handle_stream(stream_request("s1", cancel_action(Some(250))), &h.outbound)
        .await;
    spawn_open(&h, "s1", json!({"gate": "token"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    // The deferred hard cancel still reclaims the stream at expiry.
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    assert!(!registered(&h, "s1"));
}

#[tokio::test]
async fn repeated_grace_cancels_reclaim_the_stream_once() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "token"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    for _ in 0..2 {
        h.state
            .handle_stream(stream_request("s1", cancel_action(Some(60))), &h.outbound)
            .await;
    }
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    // Both timers expire; the later one finds the stream already
    // reclaimed and must not fire on_stream_close a second time.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), h.closes.recv())
            .await
            .is_err(),
        "on_stream_close must fire exactly once"
    );
}

#[tokio::test]
async fn immediate_cancel_inside_the_grace_window_wins() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "token"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    h.state
        .handle_stream(stream_request("s1", cancel_action(Some(200))), &h.outbound)
        .await;
    assert!(registered(&h, "s1"));
    h.state
        .handle_stream(stream_request("s1", cancel_action(None)), &h.outbound)
        .await;
    assert!(
        !registered(&h, "s1"),
        "an immediate cancel inside the window terminates now"
    );

    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    // The pending grace timer expires against an already-reclaimed
    // stream and must not fire a second close.
    assert!(
        tokio::time::timeout(Duration::from_millis(500), h.closes.recv())
            .await
            .is_err(),
        "on_stream_close must fire exactly once"
    );
}

// ===== Cooperative cancellation and deadline enforcement =====

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64)
        .unwrap_or_default()
}

/// The Python-compatible mid-stream deadline cut body.
fn deadline_error_body() -> Value {
    json!({
        "error": {
            "type": "deadline_exceeded",
            "message": "deadline exceeded",
            "code": null,
            "param": null,
        }
    })
}

#[tokio::test]
async fn uni_cancel_while_parked_reclaims_the_stream() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "park"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    h.state
        .handle_stream(stream_request("s1", cancel_action(None)), &h.outbound)
        .await;

    // The generator never yields again; only an interruptible wait for the
    // next chunk can observe the token and close the stream.
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Cancel);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn uni_deadline_cut_between_chunks_ships_the_crossing_chunk() {
    let mut h = harness();
    // The deadline has already passed: Python still ships the chunk that
    // crossed it, then cuts the stream with a structured error.
    spawn_open_with_meta(&h, "s1", json!({}), open_meta(None, Some(now_ns() - 1)));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    assert_eq!(recv_stream_error(&mut h.frames).await, deadline_error_body());
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "s1"));
    // No second chunk and no Done after the cut.
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn uni_deadline_cut_while_parked_reclaims_the_stream() {
    let mut h = harness();
    // 100ms of headroom lets chunk 0 ship before the deadline passes; the
    // parked wait must then observe the deadline without another chunk.
    let deadline = now_ns() + 100_000_000;
    spawn_open_with_meta(&h, "s1", json!({"gate": "park"}), open_meta(None, Some(deadline)));
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    assert_eq!(recv_stream_error(&mut h.frames).await, deadline_error_body());
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
    assert!(!registered(&h, "s1"));
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn chat_stream_cancel_between_chunks_emits_no_late_frames() {
    let mut h = harness();
    spawn_open_with_meta(&h, "c1", json!({"gate": "token"}), open_meta(Some("chat"), None));
    let chunk = recv_chunk(&mut h.frames).await;
    assert_eq!(chunk["choices"][0]["delta"]["content"], json!("zero"));

    h.state
        .handle_stream(stream_request("c1", cancel_action(None)), &h.outbound)
        .await;
    assert!(!registered(&h, "c1"));

    // The backend stream yields one more chunk after the token flips; a
    // cancelled stream must ship neither it nor a Done.
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn chat_stream_forwards_vendor_extension_fields() {
    let mut h = harness();
    spawn_open_with_meta(
        &h,
        "c1",
        json!({"gate": "extensions"}),
        open_meta(Some("chat"), None),
    );
    // The opening backend chunk is forwarded verbatim.
    let first = recv_chunk(&mut h.frames).await;
    assert_eq!(first["choices"][0]["delta"]["content"], json!("zero"));

    let extended = recv_chunk(&mut h.frames).await;
    let delta = &extended["choices"][0]["delta"];
    assert_eq!(delta["content"], json!("extended"));
    assert_eq!(delta["reasoning_content"], json!("because"));
    assert!(delta["refusal"].is_null());
    assert_eq!(extended["choices"][0]["service_tier"], json!("default"));
    assert_eq!(extended["system_fingerprint"], json!("fp_123"));
    assert_eq!(
        extended["usage"]["prompt_tokens_details"]["cached_tokens"],
        json!(1)
    );
    assert_eq!(
        extended["usage"]["completion_tokens_details"]["reasoning_tokens"],
        json!(3)
    );
    assert_eq!(extended["usage"]["total_tokens"], json!(6));
    recv_done(&mut h.frames).await;
}

#[tokio::test]
async fn chat_stream_cancel_while_parked_drops_the_backend_stream() {
    let mut h = harness();
    spawn_open_with_meta(&h, "c1", json!({"gate": "park"}), open_meta(Some("chat"), None));
    let chunk = recv_chunk(&mut h.frames).await;
    assert_eq!(chunk["choices"][0]["delta"]["content"], json!("zero"));

    h.state
        .handle_stream(stream_request("c1", cancel_action(None)), &h.outbound)
        .await;

    // The reclaim drops the backend stream even though it never yields
    // again; without an interruptible wait it would park forever.
    let dropped = tokio::time::timeout(Duration::from_secs(5), h.openai_drops.recv())
        .await
        .expect("timed out waiting for the chat stream drop")
        .expect("drop channel closed");
    assert_eq!(dropped, "chat");
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn chat_stream_deadline_cut_emits_the_python_error_frame() {
    let mut h = harness();
    spawn_open_with_meta(&h, "c1", json!({}), open_meta(Some("chat"), Some(now_ns() - 1)));
    let chunk = recv_chunk(&mut h.frames).await;
    assert_eq!(chunk["choices"][0]["delta"]["content"], json!("zero"));

    assert_eq!(recv_stream_error(&mut h.frames).await, deadline_error_body());
    // The deadline error frame is terminal: no second chunk, no Done.
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn completion_stream_cancel_between_chunks_emits_no_late_frames() {
    let mut h = harness();
    spawn_open_with_meta(
        &h,
        "p1",
        json!({"gate": "token", "prompt": "hi"}),
        open_meta(Some("completions"), None),
    );
    let chunk = recv_chunk(&mut h.frames).await;
    assert_eq!(chunk["choices"][0]["text"], json!("zero"));

    h.state
        .handle_stream(stream_request("p1", cancel_action(None)), &h.outbound)
        .await;
    assert!(!registered(&h, "p1"));

    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn completion_stream_deadline_cut_emits_the_python_error_frame() {
    let mut h = harness();
    spawn_open_with_meta(
        &h,
        "p1",
        json!({"prompt": "hi"}),
        open_meta(Some("completions"), Some(now_ns() - 1)),
    );
    let chunk = recv_chunk(&mut h.frames).await;
    assert_eq!(chunk["choices"][0]["text"], json!("zero"));

    assert_eq!(recv_stream_error(&mut h.frames).await, deadline_error_body());
    assert_no_frame(&mut h.frames).await;
}

#[tokio::test]
async fn model_deadline_error_keeps_the_generic_error_shape() {
    let mut h = harness();
    spawn_open(&h, "s1", json!({"gate": "model_deadline"}), false);
    assert_eq!(recv_chunk(&mut h.frames).await, json!({"chunk": 0}));

    assert_eq!(
        recv_stream_error(&mut h.frames).await,
        json!({
            "error": {
                "type": "server_error",
                "message": "model deadline",
                "code": "deadline_exceeded",
                "param": null,
            }
        })
    );
    assert_eq!(recv_close(&mut h.closes).await, StreamCloseReason::Error);
}
