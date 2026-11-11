//! Worker-protocol frame dispatch.
//!
//! Converts protobuf frames into SDK values, runs the pipeline, and encodes the
//! reply. The wire-shape decisions (JSON vs raw vs Triton-binary request,
//! structured error body, metrics projection) live here so the backend never
//! sees protobuf types.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::StreamExt;
use worker_protocol::{ChatRequest, CompletionRequest, EmbeddingRequest};
use prost::Message;
use tokio::sync::mpsc;

use worker_backend::backend::Backend;
use worker_backend::callback::{Callback, StreamCloseReason};
use worker_sdk::context::{Cancellation, ChangeContext, ChangeOutcome, RequestContext, TeardownContext};
use worker_sdk::error::BackendError;
use worker_sdk::metrics::{AcceleratorReading, MetricsHandle};
use crate::pb::liteserver as pb;
use worker_sdk::sender::{
    ActiveSequence, BidiChunk, BidiCommand, BidiOpen, BidiSender, DecoupledEvent, DecoupledSender,
    SequenceId,
};
use worker_sdk::wire::{Headers, InboundPayload, InboundRequest, Method, RequestMeta};

use super::pipeline::{DecodedStream, Pipeline};
use super::Outbound;

/// One open stream, keyed by the core's stream id.
pub(crate) enum ActiveStream {
    /// Uni-directional `stream_predict`; a cancel flips the token.
    Uni { cancellation: Cancellation },
    /// Bidirectional session driven by chunk/close frames.
    Bidi {
        cancellation: Cancellation,
        commands: mpsc::Sender<BidiCommand>,
    },
    /// Model-controlled `predict_decoupled`; a cancel flips the token.
    Decoupled { cancellation: Cancellation },
}

impl ActiveStream {
    fn cancellation(&self) -> &Cancellation {
        match self {
            Self::Uni { cancellation }
            | Self::Bidi { cancellation, .. }
            | Self::Decoupled { cancellation } => cancellation,
        }
    }
}

/// One active continuous-batching sequence.
pub(crate) struct CbSequence<Input> {
    pub(crate) seq: worker_sdk::sender::SequenceId,
    pub(crate) ctx: RequestContext,
    pub(crate) output: Vec<Bytes>,
    pub(crate) prefilled: bool,
    pub(crate) active: Option<worker_sdk::sender::ActiveSequence<Input>>,
}

/// Continuous-batching state owned by the step loop.
pub(crate) struct CbState<Input> {
    pub(crate) active: HashMap<String, CbSequence<Input>>,
    pub(crate) next_seq: u64,
}

impl<Input> Default for CbState<Input> {
    fn default() -> Self {
        Self {
            active: HashMap::new(),
            next_seq: 0,
        }
    }
}

/// Runtime state shared by every in-flight request.
pub(crate) struct RuntimeState<B: Backend> {
    /// Request paths take a read guard; lifecycle edges (`on_file_changed`,
    /// continuous batching) take a write guard.
    pub(crate) backend: Arc<tokio::sync::RwLock<B>>,
    pub(crate) callbacks: Arc<Vec<Arc<dyn Callback<B>>>>,
    pub(crate) metrics: MetricsHandle,
    pub(crate) config: worker_sdk::context::WorkerConfig,
    /// Open stream state; a cancel/close frame finds the session here.
    pub(crate) streams: Mutex<HashMap<String, ActiveStream>>,
    /// Chunk/close frames that beat their open frame. The socket loop spawns
    /// each frame independently, so a fast client can deliver data before the
    /// open task registered its session; the open drains this queue.
    pub(crate) pending_commands: Mutex<HashMap<String, Vec<BidiCommand>>>,
    /// `None` unless the worker was launched in continuous-batching mode.
    pub(crate) cb: tokio::sync::Mutex<Option<CbState<B::Input>>>,
    /// Typed OpenAI adapter; `None` when the worker serves inference only.
    pub(crate) openai: Option<Arc<dyn worker_backend::chat::ChatBackend>>,
}

/// Outcome of one worker-protocol frame.
// The reply is the protobuf response itself; boxing it would add an
// allocation to every request just to satisfy the lint.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Outcome {
    Reply(pb::Response),
    Shutdown,
    /// The frame (a stream open/cancel/close) was fully handled and any
    /// replies were written through `Outbound`.
    Consumed,
}

impl<B: Backend> RuntimeState<B> {
    /// Build a request context wired to the worker's metric registry.
    ///
    /// `RequestContext::new` starts with an empty handle; a backend that
    /// reports metrics would otherwise write into a private registry that
    /// never reaches the response. Every runtime entry point goes through
    /// this constructor (Python parity: `ctx.metrics` is always live).
    fn request_context(&self, meta: RequestMeta) -> RequestContext {
        let mut ctx = RequestContext::new(meta);
        ctx.metrics = self.metrics.clone();
        ctx
    }

    pub(crate) async fn handle(
        self: &Arc<Self>,
        outbound: &Outbound,
        request: pb::Request,
    ) -> Outcome {
        let uid = request.uid.clone();
        let request_meta = request.meta;
        match request.payload {
            Some(pb::request::Payload::Single(single)) if self.config.continuous_batching => {
                self.handle_cb_add(uid, request_meta.as_ref(), single).await
            }
            Some(pb::request::Payload::Single(single)) => {
                let reply = self.handle_single(uid, request_meta.as_ref(), single).await;
                Outcome::Reply(reply)
            }
            Some(pb::request::Payload::Stop(_)) => Outcome::Shutdown,
            Some(pb::request::Payload::FileChanged(changed)) => {
                Outcome::Reply(self.handle_file_changed(uid, changed).await)
            }
            Some(pb::request::Payload::Batch(batch)) => {
                Outcome::Reply(self.handle_batch(uid, request_meta.as_ref(), batch).await)
            }
            Some(pb::request::Payload::Stream(stream)) if self.config.continuous_batching => {
                self.handle_cb_stream(stream)
            }
            Some(pb::request::Payload::Stream(stream)) => {
                self.handle_stream(stream, outbound).await
            }
            Some(pb::request::Payload::RouteCall(route)) => {
                self.handle_route(uid, request_meta.as_ref(), route, outbound)
                    .await
            }
            Some(pb::request::Payload::CbAdd(add)) if self.config.continuous_batching => {
                let uid = if add.uid.is_empty() { uid } else { add.uid };
                self.handle_cb_add(uid, add.meta.as_ref(), pb::SingleRequest { data: add.data })
                    .await
            }
            Some(pb::request::Payload::CbRemove(remove)) => {
                self.handle_cb_remove(&remove.uid).await;
                Outcome::Consumed
            }
            Some(pb::request::Payload::CbAdd(_)) => Outcome::Reply(error_response(
                uid,
                &BackendError::unsupported("continuous batching"),
            )),
            None => Outcome::Reply(error_response(
                uid,
                &BackendError::invalid_request("request has no payload"),
            )),
        }
    }

    async fn handle_single(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        single: pb::SingleRequest,
    ) -> pb::Response {
        let meta = request_meta(&self.config, meta);
        let ctx_meta = meta.clone();

        if meta.is_health_probe() {
            return ok_response(
                uid,
                worker_sdk::wire::WorkerResponse::json(&serde_json::json!({})).unwrap_or_else(|_| {
                    worker_sdk::wire::WorkerResponse::new(Bytes::from_static(b"{}"), 200)
                }),
                None,
            );
        }

        if let Some(operation) = meta.operation.clone() {
            if matches!(operation.as_str(), "chat" | "completions" | "embeddings") {
                return self
                    .handle_openai_unary(uid, &operation, single.data, meta)
                    .await;
            }
        }

        let payload = match inbound_payload(single.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => return error_response(uid, &error),
        };
        let request = InboundRequest { payload, meta };

        let mut ctx = self.request_context(ctx_meta);
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        match pipeline.run_unary(request, &mut ctx).await {
            Ok(response) => ok_response(uid, response, pb_metrics(&self.metrics)),
            Err(error) => error_response(uid, &error),
        }
    }

    /// Dispatch one typed OpenAI unary request through the registered adapter.
    async fn handle_openai_unary(
        &self,
        uid: String,
        operation: &str,
        data: Bytes,
        meta: RequestMeta,
    ) -> pb::Response {
        let Some(adapter) = self.openai.as_ref() else {
            return error_response(uid, &BackendError::unsupported("the OpenAI surface"));
        };
        let ctx = self.request_context(meta);
        let invalid = |error: serde_json::Error| {
            BackendError::invalid_request(format!("invalid {operation} request: {error}"))
        };
        let response = match operation {
            "chat" => match serde_json::from_slice::<ChatRequest>(&data) {
                Ok(request) => adapter.chat(request, &ctx).await.and_then(|response| {
                    serde_json::to_vec(&response).map_err(|error| {
                        BackendError::internal(format!("serialize chat response: {error}"))
                    })
                }),
                Err(error) => Err(invalid(error)),
            },
            "completions" => match serde_json::from_slice::<CompletionRequest>(&data) {
                Ok(request) => adapter
                    .completion(request, &ctx)
                    .await
                    .and_then(|response| {
                        serde_json::to_vec(&response).map_err(|error| {
                            BackendError::internal(format!(
                                "serialize completion response: {error}"
                            ))
                        })
                    }),
                Err(error) => Err(invalid(error)),
            },
            "embeddings" => match serde_json::from_slice::<EmbeddingRequest>(&data) {
                Ok(request) => adapter
                    .embeddings(request, &ctx)
                    .await
                    .and_then(|response| {
                        serde_json::to_vec(&response).map_err(|error| {
                            BackendError::internal(format!("serialize embedding response: {error}"))
                        })
                    }),
                Err(error) => Err(invalid(error)),
            },
            other => Err(BackendError::unsupported(other)),
        };
        match response {
            Ok(bytes) => ok_response(
                uid,
                worker_sdk::wire::WorkerResponse::new(Bytes::from(bytes), 200),
                None,
            ),
            Err(error) => error_response(uid, &error),
        }
    }

    async fn handle_batch(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        batch: pb::BatchRequest,
    ) -> pb::Response {
        let mut ctxs = Vec::with_capacity(batch.items.len());
        let mut requests = Vec::with_capacity(batch.items.len());
        let mut item_results: Vec<Option<Result<worker_sdk::wire::WorkerResponse, BackendError>>> =
            (0..batch.items.len()).map(|_| None).collect();
        let mut valid_indices = Vec::with_capacity(batch.items.len());
        let base = request_meta(&self.config, meta);

        for (index, item) in batch.items.iter().enumerate() {
            let meta = RequestMeta {
                request_id: item.uid.clone(),
                ..base.clone()
            };
            match inbound_payload(item.data.clone(), &meta.headers) {
                Ok(payload) => {
                    valid_indices.push(index);
                    requests.push(InboundRequest {
                        payload,
                        meta: meta.clone(),
                    });
                    ctxs.push(self.request_context(meta));
                }
                // A malformed item is a per-item error, not a batch-wide one.
                Err(error) => item_results[index] = Some(Err(error)),
            }
        }

        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        let results = pipeline.run_batch(requests, &mut ctxs).await;
        for (index, result) in valid_indices.into_iter().zip(results) {
            item_results[index] = Some(result);
        }

        let items = batch
            .items
            .iter()
            .zip(item_results)
            .map(|(item, result)| match result {
                Some(Ok(response)) => batch_item_ok(item.uid.clone(), response),
                Some(Err(error)) => batch_item_error(item.uid.clone(), &error),
                None => batch_item_error(
                    item.uid.clone(),
                    &BackendError::internal("batch item was not run"),
                ),
            })
            .collect();
        pb::Response {
            uid,
            metrics: pb_metrics(&self.metrics),
            payload: Some(pb::response::Payload::Batch(pb::BatchResponse {
                items,
                headers: HashMap::new(),
            })),
        }
    }

    /// Handle a custom-route call.
    ///
    /// A unary reply goes back as one `SingleResponse`; a streaming reply is
    /// rendered as `StreamStart` (metadata from the first encoded response),
    /// chunk frames, and a terminal `StreamDone`. The core keys stream frames
    /// by `stream_id`, which the route path sets to the request uid.
    async fn handle_route(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        route: pb::SingleRequest,
        outbound: &Outbound,
    ) -> Outcome {
        use futures::StreamExt;

        let meta = request_meta(&self.config, meta);
        let request = worker_sdk::routes::RouteRequest {
            method: meta.method,
            path: meta.route.clone(),
            path_params: meta.path_params.clone(),
            query: meta.query.clone(),
            headers: meta.headers.clone(),
            body: route.data,
            meta: meta.clone(),
        };
        let ctx = worker_sdk::routes::RouteContext {
            meta: meta.clone(),
            path_params: request.path_params.clone(),
            query: request.query.clone(),
            headers: request.headers.clone(),
            server: worker_sdk::routes::ServerProxy::new(
                self.config.server_http_base.clone().unwrap_or_default(),
            )
            .for_model(self.config.model.clone(), self.config.version.clone()),
            metrics: self.metrics.clone(),
            cancellation: Cancellation::default(),
        };

        let backend = self.backend.read().await;
        match backend.handle_route(request, &ctx).await {
            Ok(worker_sdk::routes::RouteResponse::Unary(response)) => {
                Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
            }
            Ok(worker_sdk::routes::RouteResponse::Stream(mut stream)) => {
                let mut started = false;
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(response) => {
                            if !started {
                                outbound.send(route_start_frame(&uid, &response).encode_to_vec());
                                started = true;
                            }
                            outbound.send(stream_chunk_frame(&uid, response).encode_to_vec());
                        }
                        Err(error) => {
                            outbound
                                .send(stream_error_response(uid.clone(), &error).encode_to_vec());
                            return Outcome::Consumed;
                        }
                    }
                }
                // An empty stream still needs a start frame so the server can
                // build a response instead of waiting for the first chunk.
                if !started {
                    outbound.send(default_route_start_frame(&uid).encode_to_vec());
                }
                outbound.send(stream_done_frame(&uid, pb_metrics(&self.metrics)).encode_to_vec());
                Outcome::Consumed
            }
            Err(error) => Outcome::Reply(error_response(uid, &error)),
        }
    }

    async fn handle_stream(
        self: &Arc<Self>,
        stream: pb::StreamRequest,
        outbound: &Outbound,
    ) -> Outcome {
        let stream_id = stream.stream_id.clone();
        match stream.action {
            Some(pb::stream_request::Action::Open(open)) => {
                self.open_stream(stream_id, open, outbound).await;
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Cancel(_)) => {
                self.cancel_stream(&stream_id);
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Close(_)) => {
                // The socket thread already queued this close in stream order.
                // A bidi session consumes it; every other stream shape treats
                // close as a cancel. An absent session means the open is still
                // in flight, so the queue keeps the close for it.
                let bidi_or_opening = {
                    let streams = self.streams.lock().expect("stream table poisoned");
                    matches!(
                        streams.get(&stream_id),
                        Some(ActiveStream::Bidi { .. }) | None
                    )
                };
                if bidi_or_opening {
                    self.flush_pending_commands(&stream_id);
                } else {
                    self.cancel_stream(&stream_id);
                }
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Chunk(_)) => {
                // Queued in receive order by the socket thread; deliver it to
                // a live session now, or let a still-opening session drain it.
                self.flush_pending_commands(&stream_id);
                Outcome::Consumed
            }
            None => Outcome::Reply(stream_error_response(
                stream_id,
                &BackendError::invalid_request("empty stream frame"),
            )),
        }
    }

    fn cancel_stream(&self, stream_id: &str) {
        if let Some(stream) = self
            .streams
            .lock()
            .expect("stream table poisoned")
            .remove(stream_id)
        {
            stream.cancellation().cancel();
        }
        self.pending_commands
            .lock()
            .expect("pending stream table poisoned")
            .remove(stream_id);
    }

    /// Append one chunk/close frame to a stream's ordered queue.
    ///
    /// This runs on the socket thread, before any per-frame task is spawned,
    /// so frames keep the order the worker received them in. The open drains
    /// the queue once its session exists; later frames are flushed by their
    /// own handler.
    pub(crate) fn enqueue_stream_action(&self, request: &pb::Request) {
        let Some(pb::request::Payload::Stream(stream)) = &request.payload else {
            return;
        };
        let command = match &stream.action {
            Some(pb::stream_request::Action::Chunk(chunk)) => BidiCommand::Chunk(BidiChunk {
                data: chunk.data.clone(),
            }),
            Some(pb::stream_request::Action::Close(_)) => BidiCommand::Close,
            _ => return,
        };
        let mut pending = self
            .pending_commands
            .lock()
            .expect("pending stream table poisoned");
        let queue = pending.entry(stream.stream_id.clone()).or_default();
        // A buffered frame is only a reordering artifact; cap the queue so a
        // malformed client cannot grow it without bound.
        if queue.len() < 64 {
            queue.push(command);
        }
    }

    /// Deliver buffered frames to a session that registered after they were
    /// queued (no-op while no session exists yet).
    fn flush_pending_commands(&self, stream_id: &str) {
        let commands = {
            let streams = self.streams.lock().expect("stream table poisoned");
            match streams.get(stream_id) {
                Some(ActiveStream::Bidi { commands, .. }) => Some(commands.clone()),
                _ => None,
            }
        };
        let Some(commands) = commands else {
            return;
        };
        for command in self.take_pending_commands(stream_id) {
            let _ = commands.try_send(command);
        }
    }

    fn take_pending_commands(&self, stream_id: &str) -> Vec<BidiCommand> {
        self.pending_commands
            .lock()
            .expect("pending stream table poisoned")
            .remove(stream_id)
            .unwrap_or_default()
    }

    fn remove_stream(&self, stream_id: &str) {
        self.streams
            .lock()
            .expect("stream table poisoned")
            .remove(stream_id);
    }

    async fn open_stream(
        self: &Arc<Self>,
        stream_id: String,
        open: pb::StreamOpen,
        outbound: &Outbound,
    ) {
        let meta = request_meta(&self.config, open.meta.as_ref());
        if let Some(operation) = meta.operation.clone() {
            if matches!(operation.as_str(), "chat" | "completions") {
                self.open_openai_stream(stream_id, operation, open.data, meta, outbound)
                    .await;
                return;
            }
        }
        let payload = match inbound_payload(open.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => {
                outbound.send(stream_error_response(stream_id, &error).encode_to_vec());
                return;
            }
        };
        let request = InboundRequest { payload, meta };

        if !open.bidi.unwrap_or(false) {
            // Chunk frames are only meaningful for a bidi session; anything
            // buffered for a uni or decoupled open is dropped.
            self.take_pending_commands(&stream_id);
        }
        if open.decoupled.unwrap_or(false) {
            self.open_decoupled(stream_id, request, outbound).await;
            return;
        }
        if open.bidi.unwrap_or(false) {
            self.open_bidi(stream_id, request, outbound).await;
            return;
        }

        let cancellation = Cancellation::default();
        self.streams.lock().expect("stream table poisoned").insert(
            stream_id.clone(),
            ActiveStream::Uni {
                cancellation: cancellation.clone(),
            },
        );

        let mut ctx = self.request_context(request.meta.clone());
        ctx.cancellation = cancellation.clone();

        // The stream borrows the backend for its lifetime, so it holds the
        // read guard until the last chunk is emitted.
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        let out = outbound.clone();
        let sid = stream_id.clone();
        let result = pipeline
            .run_stream(request, &mut ctx, |response| {
                out.send(stream_chunk_frame(&sid, response).encode_to_vec());
            })
            .await;
        drop(backend);

        match result {
            Ok(()) if !cancellation.is_cancelled() => {
                let metrics = pb_metrics(&self.metrics);
                outbound.send(stream_done_frame(&stream_id, metrics).encode_to_vec());
            }
            // A cancelled stream ends without a terminal frame: the server
            // already closed its side (python parity).
            Ok(()) => {}
            Err(error) => {
                outbound.send(stream_error_response(stream_id.clone(), &error).encode_to_vec());
            }
        }
        self.remove_stream(&stream_id);
    }

    /// Open a typed OpenAI stream (`chat_stream` or `completion_stream`).
    async fn open_openai_stream(
        self: &Arc<Self>,
        stream_id: String,
        operation: String,
        data: Bytes,
        meta: RequestMeta,
        outbound: &Outbound,
    ) {
        let Some(adapter) = self.openai.clone() else {
            outbound.send(
                stream_error_response(stream_id, &BackendError::unsupported("the OpenAI surface"))
                    .encode_to_vec(),
            );
            return;
        };
        let cancellation = Cancellation::default();
        self.streams.lock().expect("stream table poisoned").insert(
            stream_id.clone(),
            ActiveStream::Uni {
                cancellation: cancellation.clone(),
            },
        );
        let mut ctx = self.request_context(meta);
        ctx.cancellation = cancellation.clone();
        let out = outbound.clone();
        let sid = stream_id.clone();

        match operation.as_str() {
            "chat" => match serde_json::from_slice::<ChatRequest>(&data) {
                Ok(request) => {
                    let mut stream = adapter.chat_stream(request, &ctx);
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(chunk) => match serde_json::to_vec(&chunk) {
                                Ok(bytes) => {
                                    out.send(stream_chunk_bytes(&sid, bytes).encode_to_vec())
                                }
                                Err(error) => {
                                    out.send(
                                        stream_error_response(
                                            sid.clone(),
                                            &BackendError::internal(format!(
                                                "serialize chat chunk: {error}"
                                            )),
                                        )
                                        .encode_to_vec(),
                                    );
                                    break;
                                }
                            },
                            Err(error) => {
                                out.send(
                                    stream_error_response(sid.clone(), &error).encode_to_vec(),
                                );
                                break;
                            }
                        }
                    }
                }
                Err(error) => out.send(
                    stream_error_response(
                        sid.clone(),
                        &BackendError::invalid_request(format!("invalid chat request: {error}")),
                    )
                    .encode_to_vec(),
                ),
            },
            "completions" => match serde_json::from_slice::<CompletionRequest>(&data) {
                Ok(request) => {
                    let mut stream = adapter.completion_stream(request, &ctx);
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(chunk) => match serde_json::to_vec(&chunk) {
                                Ok(bytes) => {
                                    out.send(stream_chunk_bytes(&sid, bytes).encode_to_vec())
                                }
                                Err(error) => {
                                    out.send(
                                        stream_error_response(
                                            sid.clone(),
                                            &BackendError::internal(format!(
                                                "serialize completion chunk: {error}"
                                            )),
                                        )
                                        .encode_to_vec(),
                                    );
                                    break;
                                }
                            },
                            Err(error) => {
                                out.send(
                                    stream_error_response(sid.clone(), &error).encode_to_vec(),
                                );
                                break;
                            }
                        }
                    }
                }
                Err(error) => out.send(
                    stream_error_response(
                        sid.clone(),
                        &BackendError::invalid_request(format!(
                            "invalid completion request: {error}"
                        )),
                    )
                    .encode_to_vec(),
                ),
            },
            other => out.send(
                stream_error_response(sid.clone(), &BackendError::unsupported(other))
                    .encode_to_vec(),
            ),
        }

        if !cancellation.is_cancelled() {
            let metrics = pb_metrics(&self.metrics);
            outbound.send(stream_done_frame(&stream_id, metrics).encode_to_vec());
        }
        self.remove_stream(&stream_id);
    }

    /// Open a model-controlled 1:N stream (`predict_decoupled`).
    ///
    /// The model pushes through [`DecoupledSender`]; the runtime encodes every
    /// pushed output and emits it as a chunk. `close()` ends the stream with
    /// Done; returning without closing leaves it open for background pushing
    /// until the server reclaims it.
    async fn open_decoupled(
        self: &Arc<Self>,
        stream_id: String,
        request: InboundRequest,
        outbound: &Outbound,
    ) {
        let cancellation = Cancellation::default();
        self.streams.lock().expect("stream table poisoned").insert(
            stream_id.clone(),
            ActiveStream::Decoupled {
                cancellation: cancellation.clone(),
            },
        );

        let state = Arc::clone(self);
        let out = outbound.clone();
        tokio::spawn(async move {
            let sid = stream_id.clone();
            let mut ctx = state.request_context(request.meta.clone());
            ctx.cancellation = cancellation.clone();

            let decoded = {
                let backend = state.backend.read().await;
                let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
                pipeline.decode_stream(request, &mut ctx).await
            };
            let input = match decoded {
                Ok(DecodedStream::Input(input)) => input,
                Ok(DecodedStream::Early(response)) => {
                    out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                    out.send(stream_done_frame(&sid, pb_metrics(&state.metrics)).encode_to_vec());
                    notify_stream_close(&state, &ctx, StreamCloseReason::Done).await;
                    state.remove_stream(&sid);
                    return;
                }
                Err(error) => {
                    out.send(stream_error_response(sid.clone(), &error).encode_to_vec());
                    notify_stream_close(&state, &ctx, StreamCloseReason::Error).await;
                    state.remove_stream(&sid);
                    return;
                }
            };

            let (tx, mut rx) = mpsc::channel::<DecoupledEvent<B::Output>>(16);
            let sender = DecoupledSender::new(tx, cancellation.clone());

            let predict_state = Arc::clone(&state);
            let predict_ctx = ctx.clone();
            let mut predict = tokio::spawn(async move {
                let backend = predict_state.backend.read().await;
                backend.predict_decoupled(input, &predict_ctx, sender).await
            });

            let mut reason = StreamCloseReason::Done;
            let mut error: Option<BackendError> = None;
            let mut predict_done = false;
            loop {
                if cancellation.is_cancelled() {
                    reason = StreamCloseReason::Cancel;
                    break;
                }
                tokio::select! {
                    _ = cancellation.cancelled() => {
                        reason = StreamCloseReason::Cancel;
                        break;
                    }
                    result = &mut predict, if !predict_done => {
                        predict_done = true;
                        match result {
                            Ok(Err(predict_error)) => {
                                error = Some(predict_error);
                                reason = StreamCloseReason::Error;
                                break;
                            }
                            Ok(Ok(())) => {
                                // Keep draining: the model may still hold a
                                // clone of the sender for background pushing.
                            }
                            Err(join_error) => {
                                error = Some(BackendError::internal(format!(
                                    "predict_decoupled task failed: {join_error}"
                                )));
                                reason = StreamCloseReason::Error;
                                break;
                            }
                        }
                    }
                    event = rx.recv() => {
                        match event {
                            Some(DecoupledEvent::Item(output)) => {
                                if cancellation.is_cancelled() {
                                    reason = StreamCloseReason::Cancel;
                                    break;
                                }
                                match encode_stream_output(&state, output, &ctx).await {
                                    Ok(response) => {
                                        out.send(stream_chunk_frame(&sid, response).encode_to_vec());
                                    }
                                    Err(encode_error) => {
                                        error = Some(encode_error);
                                        reason = StreamCloseReason::Error;
                                        break;
                                    }
                                }
                            }
                            Some(DecoupledEvent::Close) => break,
                            Some(DecoupledEvent::Error(event_error)) => {
                                error = Some(event_error);
                                reason = StreamCloseReason::Error;
                                break;
                            }
                            None => break,
                        }
                    }
                }
            }

            // The model must not keep streaming after a terminal decision.
            predict.abort();
            if reason == StreamCloseReason::Cancel {
                // A cancelled stream emits no terminal frame.
            } else if let Some(error) = &error {
                out.send(stream_error_response(sid.clone(), error).encode_to_vec());
            } else {
                out.send(stream_done_frame(&sid, pb_metrics(&state.metrics)).encode_to_vec());
            }
            notify_stream_close(&state, &ctx, reason).await;
            state.remove_stream(&sid);
        });
    }

    /// Open a bidirectional session (`Backend::bidi`).
    async fn open_bidi(
        self: &Arc<Self>,
        stream_id: String,
        request: InboundRequest,
        outbound: &Outbound,
    ) {
        let cancellation = Cancellation::default();
        let mut ctx = self.request_context(request.meta.clone());
        ctx.cancellation = cancellation.clone();

        // Register before awaiting the backend so chunk/close frames that
        // overtook the open can find (and enqueue behind) this session.
        let (commands_tx, mut commands_rx) = mpsc::channel::<BidiCommand>(16);
        self.streams.lock().expect("stream table poisoned").insert(
            stream_id.clone(),
            ActiveStream::Bidi {
                cancellation: cancellation.clone(),
                commands: commands_tx.clone(),
            },
        );
        let pending = self.take_pending_commands(&stream_id);
        tracing::debug!(stream_id = %stream_id, pending = pending.len(), "bidi session registered");
        for command in pending {
            let _ = commands_tx.try_send(command);
        }

        let session = {
            let backend = self.backend.read().await;
            backend.bidi(&ctx)
        };
        let mut session = match session {
            Ok(session) => session,
            Err(error) => {
                self.remove_stream(&stream_id);
                outbound.send(stream_error_response(stream_id, &error).encode_to_vec());
                return;
            }
        };

        let (output_tx, mut output_rx) = mpsc::channel::<B::Output>(16);
        let sender = BidiSender::new(output_tx, cancellation.clone());
        let state = Arc::clone(self);
        let out = outbound.clone();
        let initial = BidiOpen {
            meta: request.meta.clone(),
            payload: request.payload,
        };

        tokio::spawn(async move {
            let sid = stream_id.clone();
            let mut reason = StreamCloseReason::Done;
            let mut error: Option<BackendError> = None;

            let drain_state = Arc::clone(&state);
            let drain_ctx = ctx.clone();
            let drain_out = out.clone();
            let drain_cancel = cancellation.clone();
            let drain_sid = sid.clone();
            let drain = tokio::spawn(async move {
                while let Some(output) = output_rx.recv().await {
                    if drain_cancel.is_cancelled() {
                        return None;
                    }
                    match encode_stream_output(&drain_state, output, &drain_ctx).await {
                        Ok(response) => {
                            drain_out.send(stream_chunk_frame(&drain_sid, response).encode_to_vec())
                        }
                        Err(encode_error) => return Some(encode_error),
                    }
                }
                None
            });

            tracing::debug!(stream_id = %sid, "bidi on_open");
            if let Err(open_error) = session.on_open(initial, &sender).await {
                tracing::debug!(stream_id = %sid, error = %open_error, "bidi on_open failed");
                error = Some(open_error);
                reason = StreamCloseReason::Error;
            } else {
                loop {
                    let command = if cancellation.is_cancelled() {
                        // The session was removed from the table: the core
                        // cancelled it. Balance on_close without a terminal
                        // frame.
                        None
                    } else {
                        commands_rx.recv().await
                    };
                    match command {
                        Some(BidiCommand::Chunk(chunk)) => {
                            if let Err(chunk_error) = session.on_chunk(chunk, &sender).await {
                                error = Some(chunk_error);
                                reason = StreamCloseReason::Error;
                                break;
                            }
                        }
                        Some(BidiCommand::Close) => {
                            if let Err(close_error) = session.on_close(&sender).await {
                                error = Some(close_error);
                                reason = StreamCloseReason::Error;
                            }
                            break;
                        }
                        None => {
                            let _ = session.on_close(&sender).await;
                            if cancellation.is_cancelled() {
                                reason = StreamCloseReason::Cancel;
                            }
                            break;
                        }
                    }
                }
            }

            // Drop the sender so the encoder task can finish flushing.
            drop(sender);
            let drain_error = match drain.await {
                Ok(error) => error,
                Err(join_error) => Some(BackendError::internal(format!(
                    "bidi encoder task failed: {join_error}"
                ))),
            };
            if let Some(drain_error) = drain_error {
                error = Some(drain_error);
                reason = StreamCloseReason::Error;
            }
            if cancellation.is_cancelled() {
                reason = StreamCloseReason::Cancel;
            }

            if reason == StreamCloseReason::Cancel {
                // A cancelled session emits no terminal frame.
            } else if let Some(error) = &error {
                out.send(stream_error_response(sid.clone(), error).encode_to_vec());
            } else {
                out.send(stream_done_frame(&sid, pb_metrics(&state.metrics)).encode_to_vec());
            }
            notify_stream_close(&state, &ctx, reason).await;
            state.remove_stream(&sid);
        });
    }

    /// Continuous-batching add: decode + prefill, then leave the sequence to
    /// the step loop. Only an early response or a decode/prefill failure emits
    /// a frame now; the completion frame arrives from the step loop.
    async fn handle_cb_add(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        single: pb::SingleRequest,
    ) -> Outcome {
        let meta = request_meta(&self.config, meta);
        // An already-expired request is dropped without a frame: the server's
        // own deadline wait produces the client-facing timeout.
        if deadline_passed(&meta) {
            return Outcome::Consumed;
        }
        if meta.is_health_probe() {
            let response = worker_sdk::wire::WorkerResponse::json(&serde_json::json!({}))
                .unwrap_or_else(|_| {
                    worker_sdk::wire::WorkerResponse::new(Bytes::from_static(b"{}"), 200)
                });
            return Outcome::Reply(ok_response(uid, response, None));
        }
        let payload = match inbound_payload(single.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => return Outcome::Reply(error_response(uid, &error)),
        };
        let request = InboundRequest { payload, meta };
        let mut ctx = self.request_context(request.meta.clone());

        let decoded = {
            let backend = self.backend.read().await;
            let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
            pipeline.decode_stream(request, &mut ctx).await
        };
        let input = match decoded {
            Ok(DecodedStream::Input(input)) => input,
            Ok(DecodedStream::Early(response)) => {
                return Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
            }
            Err(error) => return Outcome::Reply(error_response(uid, &error)),
        };

        let mut guard = self.cb.lock().await;
        let Some(cb) = guard.as_mut() else {
            return Outcome::Reply(error_response(
                uid,
                &BackendError::unsupported("continuous batching"),
            ));
        };
        let seq = SequenceId(cb.next_seq);
        cb.next_seq += 1;
        cb.active.insert(
            uid.clone(),
            CbSequence {
                seq,
                ctx,
                output: Vec::new(),
                prefilled: false,
                active: Some(ActiveSequence { id: seq, input }),
            },
        );

        let prefill = {
            let sequence = cb.active.get(&uid).expect("sequence was just inserted");
            let input = &sequence
                .active
                .as_ref()
                .expect("sequence input was just inserted")
                .input;
            let mut backend = self.backend.write().await;
            backend.prefill(sequence.seq, input, &sequence.ctx).await
        };
        match prefill {
            Ok(()) => {
                if let Some(sequence) = cb.active.get_mut(&uid) {
                    sequence.prefilled = true;
                }
                Outcome::Consumed
            }
            Err(error) => {
                cb.active.remove(&uid);
                Outcome::Reply(error_response(uid, &error))
            }
        }
    }

    async fn handle_cb_remove(&self, uid: &str) {
        let mut guard = self.cb.lock().await;
        if let Some(cb) = guard.as_mut() {
            cb.active.remove(uid);
        }
    }

    /// Continuous-batching workers do not serve streams; answer the open with
    /// an explicit terminal error so the client does not wait for its deadline.
    fn handle_cb_stream(&self, stream: pb::StreamRequest) -> Outcome {
        if matches!(stream.action, Some(pb::stream_request::Action::Open(_))) {
            return Outcome::Reply(stream_error_response(
                stream.stream_id,
                &BackendError::unsupported("streaming on a continuous-batching model"),
            ));
        }
        Outcome::Consumed
    }

    async fn handle_file_changed(
        &self,
        uid: String,
        changed: pb::FileChangedRequest,
    ) -> pb::Response {
        // The backend owns weight/config hot-swap; source changes restart the
        // worker (the core falls back to a restart unless every worker replies
        // handled=true). A hook failure is `handled=false`, never an error
        // status: the restart fallback is the error handling.
        let paths: Vec<std::path::PathBuf> = changed.paths.into_iter().map(Into::into).collect();
        let cancellation = Cancellation::default();
        let ctx = ChangeContext {
            changed: &paths,
            metrics: &self.metrics,
            cancellation: &cancellation,
        };
        let mut backend = self.backend.write().await;
        let reloaded = matches!(
            backend.on_file_changed(&paths, &ctx).await,
            Ok(ChangeOutcome::Reloaded)
        );
        // Compiled code cannot be replaced in a running process: a source
        // change is restart-only even when the backend claims a reload.
        let source_changed = paths
            .iter()
            .any(|path| path.extension().and_then(|ext| ext.to_str()) == Some("py"));
        let handled = reloaded && !source_changed;
        let body = serde_json::json!({ "handled": handled });
        let response = worker_sdk::wire::WorkerResponse::json(&body)
            .unwrap_or_else(|_| worker_sdk::wire::WorkerResponse::new(Bytes::new(), 200));
        ok_response(uid, response, None)
    }
}

/// Run the lifecycle teardown sequence while the builder still owns `B`.
pub(crate) async fn teardown<B: Backend>(
    backend: &mut B,
    callbacks: &[Arc<dyn Callback<B>>],
    config: &worker_sdk::context::WorkerConfig,
    metrics: &MetricsHandle,
) {
    for callback in callbacks {
        callback.before_teardown(backend).await;
    }
    let mut ctx = TeardownContext { config, metrics };
    if let Err(error) = backend.teardown(&mut ctx).await {
        tracing::warn!(%error, "backend teardown failed");
    }
    for callback in callbacks {
        callback.after_teardown(backend).await;
    }
}

/// Continuous-batching step loop.
///
/// One step per idle tick over every prefilled sequence. Sequences are moved
/// out of the shared map for the duration of `step` so the backend can see a
/// contiguous slice; removal/add frames block on the same lock until the step
/// returns, so a completed sequence can never be resurrected.
pub(crate) async fn run_cb_loop<B: Backend>(state: Arc<RuntimeState<B>>, outbound: Outbound) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        let mut guard = state.cb.lock().await;
        let Some(cb) = guard.as_mut() else {
            return;
        };

        let expired: Vec<String> = cb
            .active
            .iter()
            .filter(|(_, sequence)| deadline_passed(&sequence.ctx.meta))
            .map(|(uid, _)| uid.clone())
            .collect();
        for uid in expired {
            cb.active.remove(&uid);
        }

        let ready: Vec<String> = cb
            .active
            .iter()
            .filter(|(_, sequence)| sequence.prefilled)
            .map(|(uid, _)| uid.clone())
            .collect();
        if ready.is_empty() {
            continue;
        }

        let mut taken: Vec<(String, CbSequence<B::Input>)> = Vec::with_capacity(ready.len());
        for uid in ready {
            if let Some(sequence) = cb.active.remove(&uid) {
                taken.push((uid, sequence));
            }
        }
        let mut active: Vec<ActiveSequence<B::Input>> = taken
            .iter_mut()
            .filter_map(|(_, sequence)| sequence.active.take())
            .collect();
        let step_ctx = taken
            .first()
            .map(|(_, sequence)| sequence.ctx.clone())
            .unwrap_or_default();

        let step_result = {
            let mut backend = state.backend.write().await;
            backend.step(&mut active, &step_ctx).await
        };
        let tokens = match step_result {
            Ok(tokens) if tokens.len() == active.len() => tokens,
            Ok(tokens) => {
                let error = BackendError::internal(format!(
                    "step returned {} tokens for {} sequences",
                    tokens.len(),
                    active.len()
                ));
                fail_cb(&state, &outbound, cb, taken, error).await;
                continue;
            }
            Err(error) => {
                fail_cb(&state, &outbound, cb, taken, error).await;
                continue;
            }
        };

        let mut tokens = tokens.into_iter();
        let mut completed: Vec<(String, CbSequence<B::Input>)> = Vec::new();
        for ((uid, mut sequence), active_sequence) in taken.into_iter().zip(active) {
            let Some(token) = tokens.next() else {
                continue;
            };
            sequence.output.push(token.clone());
            sequence.active = Some(active_sequence);

            let finished = {
                let backend = state.backend.read().await;
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    backend.has_finished(
                        &sequence.seq,
                        Some(&token),
                        &sequence.output,
                        &sequence.ctx,
                    )
                }))
            };
            match finished {
                Ok(true) => completed.push((uid, sequence)),
                Ok(false) => {
                    cb.active.insert(uid, sequence);
                }
                Err(_) => {
                    let error = BackendError::internal("has_finished panicked");
                    notify_error(&state, &sequence.ctx, &error).await;
                    outbound.send(error_response(uid, &error).encode_to_vec());
                }
            }
        }

        for (uid, sequence) in completed {
            let encoded = {
                let backend = state.backend.read().await;
                backend
                    .encode_sequence(sequence.output.clone(), &sequence.ctx)
                    .await
            };
            match encoded {
                Ok(response) => {
                    outbound.send(
                        ok_response(uid, response, pb_metrics(&state.metrics)).encode_to_vec(),
                    );
                }
                Err(error) => {
                    notify_error(&state, &sequence.ctx, &error).await;
                    outbound.send(error_response(uid, &error).encode_to_vec());
                }
            }
        }
    }
}

/// Fail every sequence that reached a step, plus every remaining active one,
/// and clear the batch (Python parity: one bad step fails the whole batch).
async fn fail_cb<B: Backend>(
    state: &Arc<RuntimeState<B>>,
    outbound: &Outbound,
    cb: &mut CbState<B::Input>,
    taken: Vec<(String, CbSequence<B::Input>)>,
    error: BackendError,
) {
    for (uid, sequence) in taken {
        notify_error(state, &sequence.ctx, &error).await;
        outbound.send(error_response(uid, &error).encode_to_vec());
    }
    let remaining: Vec<(String, RequestContext)> = cb
        .active
        .iter()
        .map(|(uid, sequence)| (uid.clone(), sequence.ctx.clone()))
        .collect();
    for (uid, ctx) in remaining {
        notify_error(state, &ctx, &error).await;
        outbound.send(error_response(uid, &error).encode_to_vec());
    }
    cb.active.clear();
}

/// Fire `on_error` for a continuous-batching sequence.
async fn notify_error<B: Backend>(
    state: &Arc<RuntimeState<B>>,
    ctx: &RequestContext,
    error: &BackendError,
) {
    let backend = state.backend.read().await;
    let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
    pipeline.notify_error(ctx, error).await;
}

fn deadline_passed(meta: &RequestMeta) -> bool {
    match meta.deadline_unix_ns {
        Some(deadline) => now_ns() >= deadline,
        None => false,
    }
}

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64)
        .unwrap_or_default()
}

// ===== Request decoding =====

fn request_meta(
    config: &worker_sdk::context::WorkerConfig,
    meta: Option<&pb::RequestMeta>,
) -> RequestMeta {
    let headers = meta
        .map(|meta| {
            Headers::from_pairs(
                meta.headers
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone())),
            )
        })
        .unwrap_or_default();
    let method = meta
        .map(|meta| meta.method.as_str())
        .and_then(Method::parse)
        .unwrap_or(Method::Post);
    RequestMeta {
        request_id: meta.map(|m| m.request_id.clone()).unwrap_or_default(),
        model: config.model.clone(),
        version: config.version.clone(),
        route: meta.map(|m| m.route.clone()).unwrap_or_default(),
        headers,
        client_ip: meta.map(|m| m.client_ip.clone()).unwrap_or_default(),
        timestamp_ns: meta.map(|m| m.timestamp_ns).unwrap_or_default(),
        method,
        query: meta
            .map(|m| {
                m.query
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            })
            .unwrap_or_default(),
        path_params: meta
            .map(|m| {
                m.path_params
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            })
            .unwrap_or_default(),
        deadline_unix_ns: meta.and_then(|m| m.deadline_unix_ns),
        sequence_id: meta.and_then(|m| m.sequence_id.clone()),
        operation: meta.and_then(|m| m.operation.clone()),
    }
}

fn inbound_payload(data: Bytes, headers: &Headers) -> Result<InboundPayload, BackendError> {
    // Triton binary extension: the head length selects the split; the tail is
    // sliced by each input's declared `binary_data_size` in declaration order.
    if let Some(raw) = headers.get("inference-header-content-length") {
        if let Ok(header_len) = raw.parse::<usize>() {
            if header_len > 0 && header_len <= data.len() {
                let head: serde_json::Value =
                    serde_json::from_slice(&data[..header_len]).map_err(|e| {
                        BackendError::invalid_request(format!(
                            "invalid JSON in Triton binary head: {e}"
                        ))
                    })?;
                let inputs = split_binary_inputs(&head, &data[header_len..])?;
                return Ok(InboundPayload::TritonBinary { head, inputs });
            }
        }
    }

    let content_type = headers
        .get("content-type")
        .unwrap_or("application/json")
        .to_string();
    if is_json_content_type(&content_type) {
        let value = if data.is_empty() {
            serde_json::Value::Object(Default::default())
        } else {
            serde_json::from_slice(&data).map_err(|e| {
                BackendError::invalid_request(format!("invalid JSON in request body: {e}"))
            })?
        };
        Ok(InboundPayload::Json(value))
    } else {
        Ok(InboundPayload::Raw {
            bytes: data,
            content_type: Some(content_type),
        })
    }
}

/// Mirror of the core's JSON content-type rule: `application/json` and
/// `application/*+json`, case-insensitive, parameters ignored.
pub(crate) fn is_json_content_type(value: &str) -> bool {
    value
        .parse::<mime::Mime>()
        .map(|mime| {
            mime.type_() == mime::APPLICATION
                && (mime.subtype() == mime::JSON || mime.suffix() == Some(mime::JSON))
        })
        .unwrap_or(false)
}

#[derive(serde::Deserialize)]
struct BinaryHeadInput {
    name: Option<String>,
    parameters: Option<BinaryParams>,
}

#[derive(serde::Deserialize)]
struct BinaryParams {
    binary_data_size: Option<i64>,
}

fn split_binary_inputs(
    head: &serde_json::Value,
    tail: &[u8],
) -> Result<BTreeMap<String, Bytes>, BackendError> {
    let inputs: Vec<BinaryHeadInput> = if head.get("inputs").is_none() {
        Vec::new()
    } else {
        serde_json::from_value(head["inputs"].clone()).map_err(|_| {
            BackendError::invalid_request("Triton Binary request head must contain an inputs array")
        })?
    };

    let mut sizes: Vec<(String, usize)> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut total: usize = 0;
    for input in inputs {
        let Some(parameters) = input.parameters else {
            continue;
        };
        let Some(size) = parameters.binary_data_size else {
            continue;
        };
        if size < 0 {
            return Err(BackendError::invalid_request(format!(
                "invalid binary_data_size: {size}"
            )));
        }
        let Some(name) = input.name.filter(|name| !name.is_empty()) else {
            return Err(BackendError::invalid_request(
                "input with binary_data_size must declare a name",
            ));
        };
        if !seen.insert(name.clone()) {
            return Err(BackendError::invalid_request(format!(
                "duplicate binary input name {name:?}"
            )));
        }
        total = total
            .checked_add(size as usize)
            .ok_or_else(|| BackendError::invalid_request("binary_data_size sum overflow"))?;
        sizes.push((name, size as usize));
    }

    if total != tail.len() {
        return Err(BackendError::invalid_request(format!(
            "binary_data_size sum {total} does not match binary tail length {}",
            tail.len()
        )));
    }

    let mut result = BTreeMap::new();
    let mut offset = 0;
    for (name, size) in sizes {
        result.insert(name, Bytes::copy_from_slice(&tail[offset..offset + size]));
        offset += size;
    }
    Ok(result)
}

/// Encode one output produced by a model-controlled stream.
async fn encode_stream_output<B: Backend>(
    state: &Arc<RuntimeState<B>>,
    output: B::Output,
    ctx: &RequestContext,
) -> Result<worker_sdk::wire::WorkerResponse, BackendError> {
    let backend = state.backend.read().await;
    let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
    pipeline.encode_output(output, ctx).await
}

/// Fire `on_stream_close` exactly once for a model-controlled stream.
async fn notify_stream_close<B: Backend>(
    state: &Arc<RuntimeState<B>>,
    ctx: &RequestContext,
    reason: StreamCloseReason,
) {
    let backend = state.backend.read().await;
    let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
    pipeline.notify_stream_close(ctx, reason).await;
}

// ===== Response encoding =====

fn ok_response(
    uid: String,
    response: worker_sdk::wire::WorkerResponse,
    metrics: Option<pb::Metrics>,
) -> pb::Response {
    pb::Response {
        uid,
        metrics,
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            data: response.data,
            status: Some(pb::Status {
                code: "Ok".to_string(),
                message: String::new(),
            }),
            headers: response
                .headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            status_code: i32::from(response.status_code),
            media_type: response.media_type.unwrap_or_default(),
        })),
    }
}

/// Structured error frame matching the Python worker contract: the HTTP status
/// travels in `Status.message` (the core parses it as a model-level error) and
/// the JSON body carries `{"error": {type, message, code, param}}`.
pub(crate) fn error_response(uid: String, error: &BackendError) -> pb::Response {
    let status_code = error.status_code().unwrap_or(500);
    let body = serde_json::json!({
        "error": {
            "type": error.kind().wire_type(),
            "message": error.message(),
            "code": error.code(),
            "param": serde_json::Value::Null,
        }
    });
    pb::Response {
        uid,
        metrics: None,
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            data: Bytes::from(serde_json::to_vec(&body).unwrap_or_default()),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: status_code.to_string(),
            }),
            headers: error
                .headers()
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            status_code: i32::from(status_code),
            media_type: "application/json".to_string(),
        })),
    }
}

fn batch_item_ok(uid: String, response: worker_sdk::wire::WorkerResponse) -> pb::BatchItemResponse {
    pb::BatchItemResponse {
        uid,
        data: response.data,
        status: Some(pb::Status {
            code: "Ok".to_string(),
            message: String::new(),
        }),
        status_code: i32::from(response.status_code),
        media_type: response.media_type.unwrap_or_default(),
        headers: response
            .headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    }
}

fn batch_item_error(uid: String, error: &BackendError) -> pb::BatchItemResponse {
    let status_code = error.status_code().unwrap_or(500);
    let body = serde_json::json!({
        "error": {
            "type": error.kind().wire_type(),
            "message": error.message(),
            "code": error.code(),
            "param": serde_json::Value::Null,
        }
    });
    pb::BatchItemResponse {
        uid,
        data: Bytes::from(serde_json::to_vec(&body).unwrap_or_default()),
        status: Some(pb::Status {
            code: "Error".to_string(),
            message: status_code.to_string(),
        }),
        status_code: i32::from(status_code),
        media_type: "application/json".to_string(),
        headers: error
            .headers()
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    }
}

fn route_start_frame(stream_id: &str, response: &worker_sdk::wire::WorkerResponse) -> pb::Response {
    pb::Response {
        uid: format!("stream-start-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
                status_code: i32::from(response.status_code),
                media_type: response.media_type.clone().unwrap_or_default(),
                headers: response
                    .headers
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            })),
        })),
    }
}

fn default_route_start_frame(stream_id: &str) -> pb::Response {
    pb::Response {
        uid: format!("stream-start-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
                status_code: 200,
                media_type: "text/event-stream".to_string(),
                headers: HashMap::new(),
            })),
        })),
    }
}

/// One already-serialized stream chunk (typed OpenAI frames).
fn stream_chunk_bytes(stream_id: &str, data: Vec<u8>) -> pb::Response {
    pb::Response {
        uid: format!("stream-chunk-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Chunk(
                pb::StreamChunkResponse {
                    data: Bytes::from(data),
                    is_final: false,
                },
            )),
        })),
    }
}

fn stream_chunk_frame(stream_id: &str, response: worker_sdk::wire::WorkerResponse) -> pb::Response {
    pb::Response {
        uid: format!("stream-chunk-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Chunk(
                pb::StreamChunkResponse {
                    data: response.data,
                    is_final: false,
                },
            )),
        })),
    }
}

fn stream_done_frame(stream_id: &str, metrics: Option<pb::Metrics>) -> pb::Response {
    pb::Response {
        uid: format!("stream-done-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Done(pb::StreamDone {
                metrics,
            })),
        })),
    }
}

pub(crate) fn stream_error_response(stream_id: String, error: &BackendError) -> pb::Response {
    let body = serde_json::json!({
        "error": {
            "type": error.kind().wire_type(),
            "message": error.message(),
            "code": error.code(),
            "param": serde_json::Value::Null,
        }
    });
    pb::Response {
        uid: format!("stream-error-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id,
            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                message: serde_json::to_string(&body)
                    .unwrap_or_else(|_| error.message().to_string()),
            })),
        })),
    }
}

fn pb_metrics(metrics: &MetricsHandle) -> Option<pb::Metrics> {
    let snapshot = metrics.snapshot();
    if snapshot.is_empty() {
        return None;
    }
    let values = |entries: Vec<(u32, f64)>| -> Vec<pb::MetricValue> {
        entries
            .into_iter()
            .map(|(id, value)| pb::MetricValue {
                id: id as i32,
                value: value as f32,
            })
            .collect()
    };
    Some(pb::Metrics {
        gauges: values(snapshot.gauges),
        counters: values(snapshot.counters),
        histograms: values(snapshot.histograms),
        tokens_generated: snapshot.tokens_generated as i32,
        accelerator: snapshot
            .accelerator
            .into_iter()
            .map(|reading: AcceleratorReading| pb::AcceleratorReading {
                device: reading.device,
                accel: reading.accel,
                utilization_percent: reading.utilization_percent,
                memory_used_bytes: reading.memory_used_bytes,
                memory_total_bytes: reading.memory_total_bytes,
                temperature_celsius: reading.temperature_celsius,
            })
            .collect(),
        ..Default::default()
    })
}

/// Decode one frame. Exposed for the socket loop.
pub(crate) fn decode_frame(bytes: &[u8]) -> Result<pb::Request, BackendError> {
    pb::Request::decode(bytes)
        .map_err(|e| BackendError::invalid_request(format!("protobuf parse: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_meta_projects_every_wire_field() {
        let mut headers = HashMap::new();
        headers.insert("traceparent".to_string(), "00-abc-def-01".to_string());
        let mut query = HashMap::new();
        query.insert("q".to_string(), "1".to_string());
        let mut path_params = HashMap::new();
        path_params.insert("model".to_string(), "echo".to_string());
        let raw = pb::RequestMeta {
            request_id: "req-1".to_string(),
            route: "/v2/models/echo/infer".to_string(),
            headers,
            client_ip: "127.0.0.1".to_string(),
            timestamp_ns: 42,
            method: "PATCH".to_string(),
            query,
            path_params,
            sequence_id: Some("seq-7".to_string()),
            deadline_unix_ns: Some(1234),
            operation: Some("chat".to_string()),
            ..Default::default()
        };
        let config = worker_sdk::context::WorkerConfig {
            model: "echo".to_string(),
            version: Some("1".to_string()),
            ..Default::default()
        };

        let meta = request_meta(&config, Some(&raw));
        assert_eq!(meta.request_id, "req-1");
        assert_eq!(meta.model, "echo");
        assert_eq!(meta.version.as_deref(), Some("1"));
        assert_eq!(meta.route, "/v2/models/echo/infer");
        assert_eq!(
            meta.headers.get("traceparent"),
            Some("00-abc-def-01"),
            "traceparent must ride the header map"
        );
        assert_eq!(meta.method, Method::Patch);
        assert_eq!(meta.query.get("q").map(String::as_str), Some("1"));
        assert_eq!(
            meta.path_params.get("model").map(String::as_str),
            Some("echo")
        );
        assert_eq!(meta.sequence_id.as_deref(), Some("seq-7"));
        assert_eq!(meta.deadline_unix_ns, Some(1234));
        assert_eq!(meta.operation.as_deref(), Some("chat"));
    }

    #[test]
    fn json_content_types_match_the_core_rule() {
        assert!(is_json_content_type("application/json"));
        assert!(is_json_content_type("Application/JSON; charset=utf-8"));
        assert!(is_json_content_type("application/vnd.api+json"));
        assert!(!is_json_content_type("text/json"));
        assert!(!is_json_content_type("application/octet-stream"));
        assert!(!is_json_content_type("not a mime"));
    }

    #[test]
    fn triton_binary_splits_by_declaration_order() {
        let head = serde_json::json!({
            "inputs": [
                {"name": "a", "parameters": {"binary_data_size": 2}},
                {"name": "b"},
                {"name": "c", "parameters": {"binary_data_size": 3}}
            ]
        });
        let tail = b"hello";
        let inputs = split_binary_inputs(&head, tail).unwrap();
        assert_eq!(inputs["a"], Bytes::from_static(b"he"));
        assert_eq!(inputs["c"], Bytes::from_static(b"llo"));
        assert_eq!(inputs.len(), 2);
    }

    #[test]
    fn triton_binary_rejects_a_size_mismatch() {
        let head = serde_json::json!({
            "inputs": [{"name": "a", "parameters": {"binary_data_size": 10}}]
        });
        let error = split_binary_inputs(&head, b"hi").unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        assert!(error.message().contains("does not match"), "{error}");
    }

    #[test]
    fn raw_payload_is_used_for_non_json_content_types() {
        let mut headers = Headers::new();
        headers.insert("content-type", "application/octet-stream");
        let payload = inbound_payload(Bytes::from_static(&[0, 1, 2]), &headers).unwrap();
        assert!(matches!(
            payload,
            InboundPayload::Raw { bytes, .. } if bytes.as_ref() == [0, 1, 2]
        ));
    }

    #[test]
    fn invalid_json_is_a_400() {
        let headers = Headers::new();
        let error = inbound_payload(Bytes::from_static(b"{oops"), &headers).unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        assert!(error.message().contains("invalid JSON"), "{error}");
    }

    #[test]
    fn error_frame_matches_python_shape() {
        let response = error_response(
            "u".to_string(),
            &BackendError::model_error(422, "too_long", "nope", Headers::new()),
        );
        let Some(pb::response::Payload::Single(single)) = response.payload else {
            panic!("expected single");
        };
        assert_eq!(single.status_code, 422);
        assert_eq!(single.status.unwrap().code, "Error");
        let body: serde_json::Value = serde_json::from_slice(&single.data).unwrap();
        assert_eq!(body["error"]["message"], "nope");
        assert_eq!(body["error"]["code"], "too_long");
        assert_eq!(body["error"]["type"], "model_error");
    }
}
