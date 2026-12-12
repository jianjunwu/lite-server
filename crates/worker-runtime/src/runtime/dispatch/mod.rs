//! Worker-protocol frame dispatch.
//!
//! Converts protobuf frames into SDK values, runs the pipeline, and encodes the
//! reply. The wire-shape decisions (JSON vs raw vs Triton-binary request,
//! structured error body, metrics projection) live here so the backend never
//! sees protobuf types.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use prost::Message;
use tokio::sync::mpsc;
use worker_protocol::{ChatRequest, CompletionRequest, EmbeddingRequest};

use crate::pb::liteserver as pb;
use worker_backend::backend::Backend;
use worker_backend::callbacks::{Callback, StreamCloseReason};
use worker_sdk::context::{
    Cancellation, ChangeContext, ChangeOutcome, RequestContext, RequestMode, TeardownContext,
};
use worker_sdk::error::BackendError;
use worker_sdk::metrics::{AcceleratorReading, MetricsHandle};
use worker_sdk::sender::{
    BidiChunk, BidiCommand, BidiEvent, BidiOpen, BidiSender, CBSequence, DecoupledEvent,
    ResponseSender, SequenceId,
};
use worker_sdk::wire::{Headers, InboundPayload, InboundRequest, Method, RequestMeta};

use super::pipeline::{
    deadline_passed, wait_for_deadline, ChunkOutcome, DecodedStream, Pipeline, RouteDecoded,
    StreamTerminal, StreamTermination, UnaryOutcome,
};
use super::Outbound;

mod batch;
mod bidi;
mod cancel;
#[cfg(test)]
mod error_origin_tests;
mod lifecycle;
mod pending;
mod stream;
mod unary;

pub(crate) use cancel::InflightRegistration;
pub(crate) use pending::{FlushPending, PendingCommands, PENDING_OVERFLOW_MESSAGE};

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
    /// A custom-route response stream; keyed by the request uid (the core's
    /// stream id for routes) and registered before the handler runs, since a
    /// cancel can arrive on the first-frame timeout. A cancel flips the
    /// token, which stops the iteration.
    Route { cancellation: Cancellation },
}

impl ActiveStream {
    fn cancellation(&self) -> &Cancellation {
        match self {
            Self::Uni { cancellation }
            | Self::Bidi { cancellation, .. }
            | Self::Decoupled { cancellation }
            | Self::Route { cancellation } => cancellation,
        }
    }
}

/// State of an accepted stream open whose session has not registered yet.
///
/// The socket thread marks every accepted stream open (and every route call,
/// whose uid is the stream id) synchronously, before the per-frame tasks race,
/// so this is the only in-order decision point. A cancel and the open's
/// registration both take the `streams` lock and then this map, so whichever
/// runs first decides the session: a cancel that wins leaves
/// [`OpeningMark::Cancelled`], and a registration that wins clears the mark and
/// is then found by the cancel, which flips the session token.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OpeningMark {
    /// The open task is still running. Only a bidi open buffers overtaking
    /// chunk/close frames; for every other shape they keep the unknown-id
    /// behavior (an explicit error for a chunk, a quiet drop for a close).
    Pending { bidi: bool },
    /// A cancel reached the runtime before the open registered. The open must
    /// abandon without starting user code when it reaches the stream table.
    Cancelled,
}

/// One active continuous-batching sequence.
///
/// The generated-token history lives inside `active` (the SDK
/// [`CBSequence`]): the step loop moves it into the backend's view and
/// back out around every step, so observing the history never clones it
/// (Python `CBSequence.output` parity, O(tokens produced) total).
pub(crate) struct CbSequence<Input> {
    pub(crate) seq: worker_sdk::sender::SequenceId,
    pub(crate) ctx: RequestContext,
    pub(crate) prefilled: bool,
    pub(crate) active: Option<worker_sdk::sender::CBSequence<Input>>,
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
    /// In-flight unary/batch requests keyed by request uid; a `Cancel` frame
    /// flips the token and the running pipeline races against it.
    pub(crate) inflight: Mutex<HashMap<String, Cancellation>>,
    /// Cancels that arrived before their request registered. The request task
    /// consumes its tombstone and starts already cancelled; entries are
    /// bounded by age and count so late cancels for finished requests cannot
    /// grow the map.
    pub(crate) cancel_tombstones: Mutex<cancel::CancelTombstones>,
    /// Chunk/close frames that beat their open frame. The socket loop spawns
    /// each frame independently, so a fast client can deliver data before the
    /// open task registered its session; the open drains this queue.
    pub(crate) pending_commands: Mutex<HashMap<String, PendingCommands>>,
    /// Stream opens the socket thread accepted whose session has not registered
    /// yet, plus the route calls that will register under their request uid. A
    /// chunk for a pending bidi open queues behind it; a chunk for any other
    /// unknown id is an explicit "bidi stream not found" error (Python parity),
    /// never a silent buffer. A cancel that arrives while the open is in flight
    /// leaves [`OpeningMark::Cancelled`] here, which the open observes
    /// atomically with registration so the session never starts. The mark is
    /// cleared when the session registers and on every open failure/close
    /// path.
    pub(crate) opening: Mutex<HashMap<String, OpeningMark>>,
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
            // Cooperative unary/batch cancellation: mark the uid and never
            // reply (the core already dropped the waiter). An unknown uid is
            // a no-op — the request may have finished moments ago.
            Some(pb::request::Payload::Cancel(_)) => {
                self.cancel_inflight(&uid);
                Outcome::Consumed
            }
            Some(pb::request::Payload::CbAdd(_)) => Outcome::Reply(error_response(
                uid,
                &BackendError::not_implemented("continuous batching"),
            )),
            None => Outcome::Reply(error_response(
                uid,
                &BackendError::bad_request("request has no payload"),
            )),
        }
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
    let mut ctx = TeardownContext {
        config: &config.settings,
        worker: config,
        metrics,
    };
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
        let mut active: Vec<CBSequence<B::Input>> = taken
            .iter_mut()
            .filter_map(|(_, sequence)| sequence.active.take())
            .collect();

        // No batch-level context: each CBSequence carries its own ctx,
        // so one sequence's metadata/state can never be attributed to the
        // whole batch (Python parity: `step` is validated to take no ctx).
        // A panicking step must not kill the only step loop either: the
        // panic becomes an internal error for the taken batch (Python
        // parity: one bad step fails the whole batch) and the loop keeps
        // serving later requests — otherwise every subsequent CB request
        // would hang while health probes keep answering 200.
        let step_result = {
            let mut backend = state.backend.write().await;
            std::panic::AssertUnwindSafe(backend.step(&mut active))
                .catch_unwind()
                .await
        };
        let step_result = match step_result {
            Ok(result) => result,
            Err(_) => Err(BackendError::internal("step panicked")),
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
        for ((uid, mut sequence), mut active_sequence) in taken.into_iter().zip(active) {
            let Some(token) = tokens.next() else {
                continue;
            };
            active_sequence.output.push(token.clone());

            let finished = {
                let backend = state.backend.read().await;
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    backend.has_finished(
                        &sequence.seq,
                        Some(&token),
                        &active_sequence.output,
                        &sequence.ctx,
                    )
                }))
            };
            sequence.active = Some(active_sequence);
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

        for (uid, mut sequence) in completed {
            // The history moves out of the active view into the encoder —
            // no clone of the accumulated tokens (they are O(request
            // length) and this is the sequence's terminal step anyway).
            let generated = sequence
                .active
                .take()
                .map(|active| active.output)
                .unwrap_or_default();
            let encoded = {
                let backend = state.backend.read().await;
                backend.encode_sequence(generated, &sequence.ctx).await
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

/// Fire `on_error` for a continuous-batching sequence. The CB wire contract
/// has no error-response override (the sequence already streams tokens), so
/// any `on_error` replacement is deliberately discarded here.
async fn notify_error<B: Backend>(
    state: &Arc<RuntimeState<B>>,
    ctx: &RequestContext,
    error: &BackendError,
) {
    let backend = state.backend.read().await;
    let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
    let _ = pipeline.notify_error(ctx, error).await;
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
        // Triton sequence-lifecycle markers: presence on the wire is the
        // signal (an explicit `false` means not-a-boundary, not absent).
        // Admission/finalization semantics stay core-side; the runtime only
        // carries them into the backend's view of the request.
        sequence_start: meta.and_then(|m| m.sequence_start),
        sequence_end: meta.and_then(|m| m.sequence_end),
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
                        BackendError::bad_request(format!(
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
                BackendError::bad_request(format!("invalid JSON in request body: {e}"))
                    .with_code("invalid_json")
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

/// Route body decoding (Python `_handle_route_call` parity): JSON by
/// default — an empty body is `{}` even under a non-JSON content type — and
/// raw bytes only for a declared non-JSON content type. Malformed JSON is a
/// 400 before any callback runs. Routes never parse the Triton binary
/// extension.
fn route_payload(data: &Bytes, headers: &Headers) -> Result<InboundPayload, BackendError> {
    let content_type = headers.get("content-type").unwrap_or("application/json");
    if !data.is_empty() && !is_json_content_type(content_type) {
        return Ok(InboundPayload::Raw {
            bytes: data.clone(),
            content_type: Some(content_type.to_string()),
        });
    }
    let value = if data.is_empty() {
        serde_json::Value::Object(Default::default())
    } else {
        serde_json::from_slice(data)
            .map_err(|e| BackendError::bad_request(format!("invalid JSON in request body: {e}")))?
    };
    Ok(InboundPayload::Json(value))
}

/// Serialize a callback-mutated route payload back into the raw body the
/// route handler receives. Only called when a callback actually replaced
/// the payload, so untouched bodies keep their original bytes.
fn encode_route_body(payload: &InboundPayload) -> Result<Bytes, BackendError> {
    match payload {
        InboundPayload::Json(value) => serde_json::to_vec(value)
            .map(Bytes::from)
            .map_err(|e| BackendError::internal(format!("re-encode route body: {e}"))),
        InboundPayload::Raw { bytes, .. } => Ok(bytes.clone()),
        InboundPayload::TritonBinary { head, inputs } => {
            // Routes never parse a binary tail; a callback that synthesizes
            // this variant gets the wire encoding (head, then the tail in
            // map order).
            let mut body = serde_json::to_vec(head)
                .map_err(|e| BackendError::internal(format!("re-encode route body: {e}")))?;
            for value in inputs.values() {
                body.extend_from_slice(value);
            }
            Ok(Bytes::from(body))
        }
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
            BackendError::bad_request("Triton Binary request head must contain an inputs array")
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
            return Err(BackendError::bad_request(format!(
                "invalid binary_data_size: {size}"
            )));
        }
        let Some(name) = input.name.filter(|name| !name.is_empty()) else {
            return Err(BackendError::bad_request(
                "input with binary_data_size must declare a name",
            ));
        };
        if !seen.insert(name.clone()) {
            return Err(BackendError::bad_request(format!(
                "duplicate binary input name {name:?}"
            )));
        }
        total = total
            .checked_add(size as usize)
            .ok_or_else(|| BackendError::bad_request("binary_data_size sum overflow"))?;
        sizes.push((name, size as usize));
    }

    if total != tail.len() {
        return Err(BackendError::bad_request(format!(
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

/// Run one model-controlled stream output through the shared per-chunk
/// callback tail (`after_predict` → encode → `after_encode_response`).
async fn process_stream_output<B: Backend>(
    state: &Arc<RuntimeState<B>>,
    output: B::Output,
    ctx: &mut RequestContext,
) -> Result<ChunkOutcome, BackendError> {
    let backend = state.backend.read().await;
    let pipeline = Pipeline::new(&*backend, state.callbacks.as_slice(), &state.metrics);
    pipeline.process_chunk(output, ctx).await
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
            data: response.content,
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
            error_origin: None,
        })),
    }
}

/// Callback-accumulated ctx headers merged under the error's own headers
/// (Python `_merge_err_headers` parity: ctx headers ride the error frame;
/// the error's headers win on conflict).
fn merged_error_headers(error: &BackendError, ctx_headers: &BTreeMap<String, String>) -> Headers {
    let mut merged = Headers::new();
    for (name, value) in ctx_headers {
        if error.headers().get(name).is_none() {
            merged.insert(name.clone(), value.clone());
        }
    }
    for (name, value) in error.headers().iter() {
        merged.insert(name.to_string(), value.to_string());
    }
    merged
}

/// Structured error frame matching the Python worker contract: the HTTP status
/// travels in `Status.message` (the core parses it as a model-level error) and
/// the JSON body carries `{"error": {type, message, code, param}}`.
fn error_frame(uid: String, error: &BackendError, headers: Headers) -> pb::Response {
    let status_code = error.status_code().unwrap_or(500);
    let body = serde_json::json!({
        "error": {
            "type": error.error_type(),
            "message": error.detail(),
            "code": error.code(),
            "param": error.param(),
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
            headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            status_code: i32::from(status_code),
            media_type: "application/json".to_string(),
            error_origin: Some(error.error_origin().to_string()),
        })),
    }
}

pub(crate) fn error_response(uid: String, error: &BackendError) -> pb::Response {
    error_frame(uid, error, error.headers().clone())
}

/// Error frame carrying the callback-accumulated ctx headers alongside the
/// error's own (Python parity for unary, route, and batch-item failures).
pub(crate) fn error_response_with_ctx(
    uid: String,
    error: &BackendError,
    ctx: &RequestContext,
) -> pb::Response {
    error_frame(
        uid,
        error,
        merged_error_headers(error, &ctx.response_headers),
    )
}

fn batch_item_ok(uid: String, response: worker_sdk::wire::WorkerResponse) -> pb::BatchItemResponse {
    pb::BatchItemResponse {
        uid,
        data: response.content,
        status: Some(pb::Status {
            code: "Ok".to_string(),
            message: String::new(),
        }),
        // Python leaves the normal status unset (proto3 zero) unless a model
        // explicitly chooses a non-200 response; preserve that wire shape.
        status_code: if response.status_code == 200 {
            0
        } else {
            i32::from(response.status_code)
        },
        media_type: response.media_type.unwrap_or_default(),
        headers: response
            .headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        error_origin: None,
    }
}

fn batch_item_error(
    uid: String,
    error: &BackendError,
    ctx_headers: Option<&BTreeMap<String, String>>,
) -> pb::BatchItemResponse {
    let status_code = error.status_code().unwrap_or(500);
    let body = serde_json::json!({
        "error": {
            "type": error.error_type(),
            "message": error.detail(),
            "code": error.code(),
            "param": error.param(),
        }
    });
    let headers = match ctx_headers {
        Some(ctx_headers) => merged_error_headers(error, ctx_headers),
        None => error.headers().clone(),
    };
    pb::BatchItemResponse {
        uid,
        data: Bytes::from(serde_json::to_vec(&body).unwrap_or_default()),
        status: Some(pb::Status {
            code: "Error".to_string(),
            message: status_code.to_string(),
        }),
        status_code: i32::from(status_code),
        media_type: "application/json".to_string(),
        headers: headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        error_origin: Some(error.error_origin().to_string()),
    }
}

/// Start frame for a streaming route: the first chunk's metadata with the
/// callback-accumulated ctx headers merged underneath (Python
/// `_send_route_stream` parity — explicit response headers win).
fn route_start_frame(
    stream_id: &str,
    response: &worker_sdk::wire::WorkerResponse,
    ctx: &RequestContext,
) -> pb::Response {
    let mut headers: HashMap<String, String> = ctx
        .response_headers
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    for (name, value) in response.headers.iter() {
        headers.insert(name.to_string(), value.to_string());
    }
    pb::Response {
        uid: format!("stream-start-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
                status_code: i32::from(response.status_code),
                media_type: response.media_type.clone().unwrap_or_default(),
                headers,
            })),
        })),
    }
}

fn default_route_start_frame(stream_id: &str, ctx: &RequestContext) -> pb::Response {
    pb::Response {
        uid: format!("stream-start-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
                status_code: 200,
                media_type: "text/event-stream".to_string(),
                headers: ctx
                    .response_headers
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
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
    stream_chunk_frame_with_final(stream_id, response, false)
}

/// The predict-fallback's single chunk: Python sets `is_final` on the one
/// chunk a non-streaming model produces (`_make_stream_chunk(...,
/// is_final=True)`).
fn stream_final_chunk_frame(
    stream_id: &str,
    response: worker_sdk::wire::WorkerResponse,
) -> pb::Response {
    stream_chunk_frame_with_final(stream_id, response, true)
}

fn stream_chunk_frame_with_final(
    stream_id: &str,
    response: worker_sdk::wire::WorkerResponse,
    is_final: bool,
) -> pb::Response {
    pb::Response {
        uid: format!("stream-chunk-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Chunk(
                pb::StreamChunkResponse {
                    data: response.content,
                    is_final,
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
            "type": error.error_type(),
            "message": error.detail(),
            "code": error.code(),
            "param": error.param(),
        }
    });
    pb::Response {
        uid: format!("stream-error-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id,
            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                message: serde_json::to_string(&body)
                    .unwrap_or_else(|_| error.detail().to_string()),
            })),
        })),
    }
}

/// Mid-stream deadline cut frame (Python parity): the streaming consumers
/// report a spent deadline as error type `deadline_exceeded` with a null
/// code — a different shape from the unary pre-dispatch 504 frame.
fn stream_deadline_error_frame(stream_id: &str) -> pb::Response {
    let body = serde_json::json!({
        "error": {
            "type": "deadline_exceeded",
            "message": "deadline exceeded",
            "code": serde_json::Value::Null,
            "param": serde_json::Value::Null,
        }
    });
    pb::Response {
        uid: format!("stream-error-{stream_id}"),
        metrics: None,
        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
            stream_id: stream_id.to_string(),
            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                message: serde_json::to_string(&body)
                    .unwrap_or_else(|_| "deadline exceeded".to_string()),
            })),
        })),
    }
}

fn pb_metrics(metrics: &MetricsHandle) -> Option<pb::Metrics> {
    let snapshot = metrics.snapshot();
    if snapshot.is_empty() {
        return None;
    }
    Some(snapshot_metrics(snapshot))
}

/// Done-frame metrics for a stream: the drained snapshot plus the
/// per-stream emitted-chunk count (Python `collect_metrics(tokens_generated=...)`
/// parity — the count is a per-stream parameter, never accumulated into the
/// shared handle, so concurrent streams cannot misattribute). Tokens a model
/// reported explicitly through `report_tokens` ride on top of the count.
fn pb_stream_metrics(metrics: &MetricsHandle, tokens_generated: u64) -> Option<pb::Metrics> {
    let snapshot = metrics.snapshot();
    if snapshot.is_empty() && tokens_generated == 0 {
        return None;
    }
    let mut metrics = snapshot_metrics(snapshot);
    metrics.tokens_generated = metrics
        .tokens_generated
        .saturating_add(tokens_generated.min(i32::MAX as u64) as i32);
    Some(metrics)
}

fn snapshot_metrics(snapshot: worker_sdk::metrics::MetricsSnapshot) -> pb::Metrics {
    let values = |entries: Vec<(u32, f64)>| -> Vec<pb::MetricValue> {
        entries
            .into_iter()
            .map(|(id, value)| pb::MetricValue {
                id: id as i32,
                value: value as f32,
            })
            .collect()
    };
    pb::Metrics {
        gauges: values(snapshot.gauges),
        counters: values(snapshot.counters),
        histograms: values(snapshot.histograms),
        tokens_generated: snapshot.tokens_generated.min(i32::MAX as u64) as i32,
        input_tokens: snapshot
            .input_tokens
            .map(|tokens| tokens.min(i32::MAX as u64) as i32),
        output_tokens: snapshot
            .output_tokens
            .map(|tokens| tokens.min(i32::MAX as u64) as i32),
        kv_cache_utilization: snapshot.kv_cache_utilization,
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
    }
}

/// Decode one frame. Exposed for the socket loop.
pub(crate) fn decode_frame(bytes: &[u8]) -> Result<pb::Request, BackendError> {
    pb::Request::decode(bytes)
        .map_err(|e| BackendError::bad_request(format!("protobuf parse: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use worker_backend::StageOutcome;

    include!("cb_loop_tests.rs");
    include!("meta_tests.rs");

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
        assert!(error.detail().contains("does not match"), "{error}");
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
        assert!(error.detail().contains("invalid JSON"), "{error}");
    }

    #[test]
    fn error_frame_matches_python_shape() {
        let response = error_response(
            "u".to_string(),
            &BackendError::model_error(422, "nope").with_code("too_long"),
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

    #[test]
    fn error_frames_emit_the_optional_param() {
        let error = BackendError::bad_request("bad shape").with_param("inputs[0].shape");

        let response = error_response("u".to_string(), &error);
        let Some(pb::response::Payload::Single(single)) = response.payload else {
            panic!("expected single");
        };
        let body: serde_json::Value = serde_json::from_slice(&single.data).unwrap();
        assert_eq!(body["error"]["param"], "inputs[0].shape");

        let item = batch_item_error("i".to_string(), &error, None);
        let body: serde_json::Value = serde_json::from_slice(&item.data).unwrap();
        assert_eq!(body["error"]["param"], "inputs[0].shape");

        let response = stream_error_response("s".to_string(), &error);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected stream");
        };
        let Some(pb::stream_response::Payload::Error(stream_error)) = stream.payload else {
            panic!("expected stream error");
        };
        let body: serde_json::Value = serde_json::from_str(&stream_error.message).unwrap();
        assert_eq!(body["error"]["param"], "inputs[0].shape");

        // Without a param the field stays null on every shape.
        let response = error_response("u".to_string(), &BackendError::internal("boom"));
        let Some(pb::response::Payload::Single(single)) = response.payload else {
            panic!("expected single");
        };
        let body: serde_json::Value = serde_json::from_slice(&single.data).unwrap();
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[test]
    fn snapshot_metrics_preserves_optional_token_and_kv_presence() {
        let snapshot = worker_sdk::metrics::MetricsSnapshot {
            input_tokens: Some(12),
            output_tokens: Some(34),
            kv_cache_utilization: Some(0.75),
            ..worker_sdk::metrics::MetricsSnapshot::default()
        };
        let metrics = snapshot_metrics(snapshot);
        assert_eq!(metrics.input_tokens, Some(12));
        assert_eq!(metrics.output_tokens, Some(34));
        assert_eq!(metrics.kv_cache_utilization, Some(0.75));

        // Absent stays absent — the core must not see fabricated zeros.
        let bare = snapshot_metrics(worker_sdk::metrics::MetricsSnapshot::default());
        assert_eq!(bare.input_tokens, None);
        assert_eq!(bare.output_tokens, None);
        assert_eq!(bare.kv_cache_utilization, None);
    }

    #[test]
    fn snapshot_metrics_saturates_token_counts_to_i32() {
        let snapshot = worker_sdk::metrics::MetricsSnapshot {
            input_tokens: Some(u64::MAX),
            output_tokens: Some(u64::MAX),
            ..worker_sdk::metrics::MetricsSnapshot::default()
        };
        let metrics = snapshot_metrics(snapshot);
        assert_eq!(metrics.input_tokens, Some(i32::MAX));
        assert_eq!(metrics.output_tokens, Some(i32::MAX));
    }
}
