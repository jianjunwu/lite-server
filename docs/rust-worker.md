# Rust Worker Backends

[中文版](zh/rust-worker.md)

lite-server runs one process per model version. The process speaks the same
protobuf/ZMQ wire as the Python worker, so the core does not care which
language implements inference. A Rust backend implements the `Backend` trait
and is launched by the runtime.

## Create a project

```bash
lite-server init --template rust my_project
cd my_project
make build
lite-server serve --config server.yaml
```

`make build` compiles the worker and copies the binary into
`model_repo/<model>/1/bin/`. `backend_executable` must stay inside the version
directory: the core rejects absolute paths and `..` segments so a stale model
config cannot execute an arbitrary path.

The generated version config:

```yaml
backend: rust
backend_manifest: worker.toml
backend_executable: bin/my_model
accelerator: cpu
devices: 1
workers_per_device: 1
max_batch_size: 1
batch_timeout: 0.0
stream: false
```

`backend_manifest` names a metadata file inside the version directory
(typically `worker.toml`); `backend_executable` is the binary the supervisor
spawns and respawns.

## The Backend trait

`Backend` is the request pipeline. Every method is async and returns
`BackendError`:

```rust
use lite_server_worker::{
    Backend, BackendError, CapabilitySet, InboundPayload, InboundRequest,
    ProtocolCapabilities, RequestContext, WorkerResponse,
};

impl Backend for MyModel {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = ();
    type BatchedOutput = ();

    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        protocols: ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map_err(|e| BackendError::invalid_request(e.to_string())),
            InboundPayload::TritonBinary { head, .. } => Ok(head),
        }
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        Ok(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output)
            .map_err(|e| BackendError::internal(e.to_string()))
    }
}
```

The trait also has defaulted methods for batch (`batch`/`predict_batch`/
`unbatch`), streaming (`stream`), decoupled streaming
(`predict_decoupled`), bidi (`bidi`), continuous batching
(`prefill`/`step`/`has_finished`/`encode_sequence`), custom routes
(`routes`/`handle_route`), callbacks, metrics, and lifecycle
(`setup`/`teardown`/`on_file_changed`).
A defaulted method returns `BackendError::unsupported` until you implement it.

A backend that implements only unary still serves batch and streaming
requests: the runtime falls back to per-item `predict` for batch and to
predict-once (one final chunk) for streaming, mirroring the Python worker.
Only those two flags are advertised on the backend's behalf; every other
capability must be declared and implemented.

### Capabilities

`CAPABILITIES` is the single source the core validates at load time and
advertises on `/v2` and `/v1/models`. Declare only what the backend serves:
a request for an unadvertised capability is rejected explicitly (501/400)
instead of failing as a runtime 500.

`ProtocolCapabilities` declares which client protocols the backend accepts;
`CapabilitySet::none()` keeps every other flag off. Start narrow and add flags
as the methods are implemented.

## Batching

A backend that declares `batch: true` runs the native chain: the runtime
decodes every item, calls `batch(inputs)` once, `predict_batch` on the
stacked value, and `unbatch` to split the result back into one output per
input (the runtime rejects a wrong-length `unbatch` with a batch-level
error, Python's arity check parity). The `BatchOps` trait mirrors the Python
`LitAPI` defaults so `batch`/`unbatch` stay one-liners:

- `Vec<T>`: ordered passthrough — Python's non-tensor list fallback
  (`batch` returns the list, `unbatch` is `list(output)`).
- `ndarray::ArrayD<T>` (opt-in `ndarray` Cargo feature): stacks and splits
  along the leading axis — `numpy.stack(inputs)` / `list(output)`.

```toml
[dependencies]
lite-server-worker = { version = "0.9", features = ["ndarray"] }
```

```rust
use lite_server_worker::{Backend, BackendError, BatchOps, BatchContext};

// Vec: Python's default list fallback.
async fn batch(
    &self,
    inputs: Vec<Self::Input>,
    _ctx: &BatchContext<'_>,
) -> Result<Self::BatchedInput, BackendError> {
    Vec::stack(inputs)
}

async fn unbatch(
    &self,
    output: Self::BatchedOutput,
    _ctx: &BatchContext<'_>,
) -> Result<Vec<Self::Output>, BackendError> {
    output.unbatch()
}
```

With the `ndarray` feature, the batch body instead becomes (`BatchedInput`
and `BatchedOutput` are `ArrayD<T>`; use the facade's `ndarray` re-export to
pin the version):

```rust
async fn batch(
    &self,
    inputs: Vec<Self::Input>,
    _ctx: &BatchContext<'_>,
) -> Result<Self::BatchedInput, BackendError> {
    lite_server_worker::ndarray::ArrayD::stack(inputs)
}
```

Stack/split failures (mismatched shapes, an empty item list, unbatching a
0-d array) return a structured `BackendError` — never a panic — with the
same batch-level 500 mapping Python's `numpy.stack` `ValueError` gets.
`predict_batch` itself stays model-specific: run the model on the stacked
value and return the stacked output.

A backend that does *not* declare `batch` keeps the existing fallback: batch
requests are served by per-item `predict` calls, and declaring only unary
changes nothing. The helpers only remove boilerplate from backends that do
declare `BATCH`; they never upgrade a unary-only backend to a stacked
predict.

## Continuous batching

A backend that declares `continuous_batching: true` implements
`prefill`/`step`/`has_finished`/`encode_sequence`. The step loop hands
`step` one `ActiveSequence` per in-flight sequence:

```rust
async fn step(
    &mut self,
    active: &mut [ActiveSequence<Self::Input>],
) -> Result<Vec<Bytes>, BackendError> {
    // One token per sequence, in order.
    Ok(active.iter().map(|seq| next_token(seq)).collect())
}
```

Each `ActiveSequence` is the counterpart of Python's `CBSequence` and
carries everything the step loop knows about *that* sequence:

- `id: SequenceId` and `input` (the decoded request, kept by the runtime),
- `ctx: RequestContext` — the sequence's own request context,
- `meta()` / `state()` — convenience accessors for `ctx.meta` and
  `ctx.state` (Python `CBSequence.meta` / `CBSequence.state`). The state
  bag is shared with the context `prefill`/`has_finished`/`encode_sequence`
  receive, so state written during `prefill` or `step` is visible at encode
  time,
- `generated: Vec<Bytes>` — the tokens produced so far (Python
  `CBSequence.output`). The runtime moves the history into the active view
  for each step and back out afterwards, so reading it costs no copy.

`step` takes no batch-level context — Python validates that `step` declares
no `ctx` parameter for the same reason: a batch-wide context would silently
attribute one sequence's metadata and state to every sequence in the batch.
Read per-sequence data from the sequence itself.

`has_finished(seq, token, generated, ctx)` runs per sequence after its
token is appended, and `encode_sequence(tokens, ctx)` receives the whole
generated list once the sequence completes (the counterpart of Python's
`encode_response` on the accumulated output).

## Model config

The runtime reads the version's `config.yaml` (the `--config` path the core
passes) once before setup and exposes the parsed mapping as
`ctx.config.settings`, a read-only `ModelConfig` view over the whole document
— the counterpart of Python's `self.config`. Custom keys are preserved
verbatim, so a model can tune behavior without code changes:

```yaml
# model_repo/my_model/1/config.yaml
backend: rust
backend_manifest: worker.toml
backend_executable: bin/my_model

# Custom parameters
custom:
  threshold: 7
  enabled: true
  tags: [alpha, beta]
```

```rust
async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
    let custom = ctx.config.settings.get("custom").cloned().unwrap_or_default();
    self.threshold = custom["threshold"].as_i64().unwrap_or(0);
    self.enabled = custom["enabled"].as_bool().unwrap_or(false);
    Ok(())
}
```

The view also exposes `as_value()` for the whole document and `get`/`len`/
`is_empty` for top-level keys; `config_path` stays available on
`WorkerConfig`. Launching without `--config` yields an empty mapping. Unlike
Python's missing-file fallback to `{}`, a named but missing file fails the
launch: the core always passes a config path for Rust backends, so silently
serving empty settings would hide a broken launch. Invalid YAML and
non-mapping documents fail through the same structured error handshake and
nonzero exit, with the path included in the message.

## Response helpers and raw tensors

`encode_response` (and custom route handlers) return a `WorkerResponse`, so
status, media type, and headers are under model control. The shortcut
constructors mirror Python's response classes
([model-authoring.md](model-authoring.md)):

```rust
use lite_server_worker::{encode_tensor, WorkerResponse};

// Python: PlainTextResponse("hello") / HTMLResponse("<h1>hi</h1>")
let text = WorkerResponse::text("hello"); // 200, text/plain
let html = WorkerResponse::html("<h1>hi</h1>"); // 200, text/html

// Python: RedirectResponse("/login") — 302 + location header + empty body;
// with_status overrides the status (301/307/308).
let redirect = WorkerResponse::redirect("/login").with_status(307);

// Python: encode_tensor(arr) — raw bytes + dtype/shape headers.
let tensor = encode_tensor(bytes, "<f4", &[2, 3])?;
```

`encode_tensor` sends raw (contiguous) tensor bytes as
`application/octet-stream` with `x-tensor-dtype` (a numpy dtype string such
as `"<f4"`) and `x-tensor-shape` (comma-separated dims) headers, matching
Python's `encode_tensor` byte for byte. The SDK never inspects the bytes and
stays free of array dependencies. An empty shape is rejected — the header
cannot express 0-d, so reshape to `[1]` first. This is the unary binary
passthrough convention, not a KServe `TensorOutput` envelope; KServe-native
backends keep using the `kserve` module helpers.

A non-JSON media type on any unary response switches the core to binary
passthrough: the body is forwarded verbatim (no JSON parse/re-encode), and
`status_code` plus custom headers reach the client on both HTTP and gRPC.

## JSON Schema validation

The built-in `JsonSchemaValidator` callback mirrors Python's
`lite_server.callbacks.JsonSchemaValidator`. It is opt-in through the
facade's `json-schema` Cargo feature (the default build pulls no
`jsonschema` dependency):

```toml
[dependencies]
lite-server-worker = { version = "0.9", features = ["json-schema"] }
```

```rust
use std::sync::Arc;

let input_schema = serde_json::json!({
    "type": "object",
    "required": ["prompt"],
    "properties": {"prompt": {"type": "string", "minLength": 1}},
});
let output_schema = serde_json::json!({
    "type": "object",
    "required": ["text"],
});
let validator =
    lite_server_worker::JsonSchemaValidator::new(Some(&input_schema), Some(&output_schema))?;
WorkerBuilder::new(backend).callbacks(vec![Arc::new(validator)]);
```

Both schemas describe the wire payload. The input schema validates the
parsed request body in `before_decode_request` (a Triton binary request
validates its JSON head), so an invalid request is rejected with a
structured 400 (`invalid_request_error`) before `decode_request` runs; the
output schema validates the encoded unary/batch/route response. On failure
`param` is the JSON Pointer to the failing location prefixed `body/` (for
example `body/items/1`), and `message` is the validator error text.

Semantics match the Python callback:

- Schemas compile once in `new`; a malformed schema (or an unknown
  `$schema`) fails construction, so a broken validator can never ship
  silently. The draft is detected from `$schema` and defaults to Draft 7.
  An empty-object schema means "no validation", like Python's truthiness
  check.
- Streaming chunks (stream/bidi/decoupled/continuous batching) are partial
  JSON and are never validated — the callback reads `ctx.mode`, the same
  dispatch marker Python exposes.
- A non-JSON passthrough body (text or raw bytes) is skipped by an
  object/array output schema; a string-typed schema validates a UTF-8 text
  body as a string.

Unlike Python, there is no `callbacks:` class-path loading from
`config.yaml`: registration is static and compile-time. A model that wants
config-driven schemas can read them from its own files at startup and pass
the parsed values to `JsonSchemaValidator::new`.

## Typed OpenAI: ChatBackend

Models that serve OpenAI chat can implement `ChatBackend` instead of hand-
building wire dictionaries:

```rust
use lite_server_worker::{ChatBackend, ChatRequest, ChatResponse, OpenAiFuture};

impl ChatBackend for MyModel {
    fn chat(
        &self,
        request: ChatRequest,
        _ctx: Option<&RequestContext>,
    ) -> OpenAiFuture<'_, ChatResponse> {
        Box::pin(async move {
            // request.messages / request.model are typed; return typed values.
            Ok(ChatResponse::default())
        })
    }
}
```

`ChatBackend` declares its own `capabilities()` (`stream`, `tools`,
`structured_outputs`, `logprobs`, ...). The runtime merges that declaration
into the handshake, so an adapter that does not parse tools cannot advertise
them. Register it with `WorkerBuilder::new(backend).openai(Arc::new(adapter))`.

`ChatRequest` types the validated top-level fields: `max_tokens` is the
canonical token limit (`max_completion_tokens` is accepted as a wire alias
but never duplicated), and `stop` is typed as one sequence or a list.
Everything else arrives in `extra` untouched.

The Python equivalent is `lite_server.ChatAPI`; the parity matrix is in
[worker-parity.md](worker-parity.md).

## Request context and helpers

`RequestContext` carries what Python's `ctx` does: `mode` names the dispatch
scenario (`Unary`/`Batch`/`Stream`/`Bidi`/`Decoupled`/`ContinuousBatching`/
`Route`, Python `ctx.mode`), `is_cancelled()` and
`deadline_remaining_ms()` for cooperative cancellation between chunks,
`elapsed_ms()` for request age, and `state`, a typed per-request store
shared by clones (`RequestState`). Callbacks accumulate response headers on
`ctx.response_headers`.

`stage` tags the pipeline stage currently driving the request
(`PipelineStage::DecodeRequest`/`Predict`/`BatchPredict`/`EncodeResponse`,
set before the stage runs — Python `ctx.stage`), so `on_error`/`map_error`
can see which stage raised; it stays `None` on custom routes.
`stream_stats` is the uni-stream chunk/byte totals (`StreamStats`,
Python `ctx.stream_stats`): the runtime installs it when a model-streamed
run starts consuming and every `on_stream_close` path reads it. Only
emitted chunks count — an early frame or a `map_error` replacement ships
outside the stats — and non-uni-stream shapes leave it `None`.

`ctx.metrics` is a `MetricsHandle`: register custom metrics with
`register`/`report`, count generated tokens with `report_tokens`, and record
per-device accelerator readings with `report_accelerator` (one latest
reading per device, drained into the response metrics).

Custom route handlers receive a `ServerProxy` for loopback calls into the
core, including `scrape_metrics()` and `query_metric()` for reading the
server's own Prometheus samples. The `kserve` module provides tensor
helpers (`parse_inputs`/`TensorView` for requests, `TensorOutput`/
`build_response` for replies) so KServe-native backends do not hand-decode
binary tensor data.

## Runtime guarantees

- Stream cancellation and deadlines are enforced between chunks on every
  streaming adapter; `StreamCancel.grace_ms` lets eligible streams finish
  within the same grace window as Python.
- Outbound backpressure is bounded but never silently discards a terminal
  stream frame.
- Data callbacks run for every stream chunk, and custom routes run through
  the same callback and error pipeline as inference, including callback
  response headers on errors.
- During setup, stdout is redirected to stderr so native inference libraries
  cannot corrupt the ready handshake; a setup failure is reported as a
  structured handshake error.
- A parent-death watchpoint exits the worker when the core process
  disappears, covering SIGKILL and forced termination. Unix captures the
  parent pid before setup and polls for reparenting; Windows opens a parent
  process handle and waits for the kernel to signal its exit.

## Deliberate differences from the Python worker

Rust backends are compiled and registered at startup: there is no dynamic
loading of Python callbacks or route handlers, no `model.py` compatibility,
and no adapter for arbitrary Python objects. The analyzer, artifact,
benchmark, and web tooling stay Python-side and are not worker capabilities.

## Errors

Return `BackendError`; the runtime maps it to the protobuf response status. Use
the constructors (`invalid_request`, `not_found`, `unavailable`, `internal`,
`unsupported`, `model_error`) rather than free-form messages so the core can
map the kind to HTTP/gRPC. Structured fields survive the trip:
`with_code`/`with_param`/`with_headers` attach the OpenAI-style error code,
parameter, and response headers, and `Callback::map_error` can replace the
error response entirely (Python parity: an `on_error` hook returning a
`Response`). Panics are contained at the request boundary and
surface as an internal error, but they are not a control-flow mechanism.

## See also

- [Model Authoring](model-authoring.md) — the Python `LitAPI` counterpart.
- [Worker Parity Matrix](worker-parity.md) — every capability and its test tier.
- [Protocol](protocol.md) — the KServe/Triton wire surface.
