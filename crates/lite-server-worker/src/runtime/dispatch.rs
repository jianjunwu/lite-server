//! Worker-protocol frame dispatch.
//!
//! Converts protobuf frames into SDK values, runs the pipeline, and encodes the
//! reply. The wire-shape decisions (JSON vs raw vs Triton-binary request,
//! structured error body, metrics projection) live here so the backend never
//! sees protobuf types.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use prost::Message;

use crate::backend::Backend;
use crate::callback::Callback;
use crate::context::{Cancellation, ChangeContext, ChangeOutcome, RequestContext, TeardownContext};
use crate::error::BackendError;
use crate::metrics::{AcceleratorReading, MetricsHandle};
use crate::pb::liteserver as pb;
use crate::wire::{Headers, InboundPayload, InboundRequest, Method, RequestMeta};

use super::pipeline::Pipeline;
use super::Outbound;

/// Runtime state shared by every in-flight request.
pub(crate) struct RuntimeState<B: Backend> {
    /// Request paths take a read guard; lifecycle edges (`on_file_changed`,
    /// continuous batching) take a write guard.
    pub(crate) backend: Arc<tokio::sync::RwLock<B>>,
    pub(crate) callbacks: Arc<Vec<Arc<dyn Callback<B>>>>,
    pub(crate) metrics: MetricsHandle,
    pub(crate) config: crate::context::WorkerConfig,
    /// Cancellation handle per open stream; a cancel/close frame flips it and
    /// the consume loop stops emitting.
    pub(crate) streams: Mutex<HashMap<String, Cancellation>>,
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
    pub(crate) async fn handle(&self, outbound: &Outbound, request: pb::Request) -> Outcome {
        let uid = request.uid.clone();
        let request_meta = request.meta;
        match request.payload {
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
            Some(pb::request::Payload::Stream(stream)) => {
                self.handle_stream(stream, outbound).await
            }
            Some(pb::request::Payload::RouteCall(route)) => {
                self.handle_route(uid, request_meta.as_ref(), route, outbound)
                    .await
            }
            Some(pb::request::Payload::CbAdd(_)) | Some(pb::request::Payload::CbRemove(_)) => {
                Outcome::Reply(error_response(
                    uid,
                    &BackendError::unsupported("continuous batching"),
                ))
            }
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
                crate::wire::WorkerResponse::json(&serde_json::json!({})).unwrap_or_else(|_| {
                    crate::wire::WorkerResponse::new(Bytes::from_static(b"{}"), 200)
                }),
                None,
            );
        }

        let payload = match inbound_payload(single.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => return error_response(uid, &error),
        };
        let request = InboundRequest { payload, meta };

        let mut ctx = RequestContext::new(ctx_meta);
        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        match pipeline.run_unary(request, &mut ctx).await {
            Ok(response) => ok_response(uid, response, pb_metrics(&self.metrics)),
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
        let mut item_results: Vec<Option<Result<crate::wire::WorkerResponse, BackendError>>> =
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
                    ctxs.push(RequestContext::new(meta));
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
        let request = crate::routes::RouteRequest {
            method: meta.method,
            path: meta.route.clone(),
            path_params: meta.path_params.clone(),
            query: meta.query.clone(),
            headers: meta.headers.clone(),
            body: route.data,
            meta: meta.clone(),
        };
        let ctx = crate::routes::RouteContext {
            meta: meta.clone(),
            path_params: request.path_params.clone(),
            query: request.query.clone(),
            headers: request.headers.clone(),
            server: crate::routes::ServerProxy::new(
                self.config.server_http_base.clone().unwrap_or_default(),
            )
            .for_model(self.config.model.clone(), self.config.version.clone()),
            metrics: self.metrics.clone(),
            cancellation: Cancellation::default(),
        };

        let backend = self.backend.read().await;
        match backend.handle_route(request, &ctx).await {
            Ok(crate::routes::RouteResponse::Unary(response)) => {
                Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
            }
            Ok(crate::routes::RouteResponse::Stream(mut stream)) => {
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

    async fn handle_stream(&self, stream: pb::StreamRequest, outbound: &Outbound) -> Outcome {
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
                // Uni-directional streams: the client closed its side; stop
                // emitting. Bidi sessions use the same table in W13.
                self.cancel_stream(&stream_id);
                Outcome::Consumed
            }
            Some(pb::stream_request::Action::Chunk(_)) => Outcome::Reply(stream_error_response(
                stream_id,
                &BackendError::unsupported("bidi stream"),
            )),
            None => Outcome::Reply(stream_error_response(
                stream_id,
                &BackendError::invalid_request("empty stream frame"),
            )),
        }
    }

    fn cancel_stream(&self, stream_id: &str) {
        if let Some(cancellation) = self
            .streams
            .lock()
            .expect("stream table poisoned")
            .remove(stream_id)
        {
            cancellation.cancel();
        }
    }

    async fn open_stream(&self, stream_id: String, open: pb::StreamOpen, outbound: &Outbound) {
        let meta = request_meta(&self.config, open.meta.as_ref());
        let payload = match inbound_payload(open.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => {
                outbound.send(stream_error_response(stream_id, &error).encode_to_vec());
                return;
            }
        };
        let request = InboundRequest { payload, meta };

        let cancellation = Cancellation::default();
        self.streams
            .lock()
            .expect("stream table poisoned")
            .insert(stream_id.clone(), cancellation.clone());

        let mut ctx = RequestContext::new(request.meta.clone());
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
        self.streams
            .lock()
            .expect("stream table poisoned")
            .remove(&stream_id);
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
        let handled = match backend.on_file_changed(&paths, &ctx).await {
            Ok(ChangeOutcome::Reloaded) => true,
            Ok(ChangeOutcome::RestartRequired) | Err(_) => false,
        };
        let body = serde_json::json!({ "handled": handled });
        let response = crate::wire::WorkerResponse::json(&body)
            .unwrap_or_else(|_| crate::wire::WorkerResponse::new(Bytes::new(), 200));
        ok_response(uid, response, None)
    }
}

/// Run the lifecycle teardown sequence while the builder still owns `B`.
pub(crate) async fn teardown<B: Backend>(
    backend: &mut B,
    callbacks: &[Arc<dyn Callback<B>>],
    config: &crate::context::WorkerConfig,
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

// ===== Request decoding =====

fn request_meta(
    config: &crate::context::WorkerConfig,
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

// ===== Response encoding =====

fn ok_response(
    uid: String,
    response: crate::wire::WorkerResponse,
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

fn batch_item_ok(uid: String, response: crate::wire::WorkerResponse) -> pb::BatchItemResponse {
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

fn route_start_frame(stream_id: &str, response: &crate::wire::WorkerResponse) -> pb::Response {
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

fn stream_chunk_frame(stream_id: &str, response: crate::wire::WorkerResponse) -> pb::Response {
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
