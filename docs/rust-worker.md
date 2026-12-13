# Rust Worker Backends

[中文版](zh/rust-worker.md)

lite-server runs one process per model version. The process speaks the same
protobuf/ZMQ wire as the Python worker, so the core does not care which
language implements inference. A Rust backend implements the `Backend` trait
and is launched by the runtime — a Rust worker replaces `model.py`, not the
server: the Rust core still owns HTTP/gRPC, the model registry, the inference
queue, metrics, and worker supervision.

## When to choose a Rust backend

Both authoring surfaces implement the same worker protocol and are compared
feature-by-feature in [worker-parity.md](worker-parity.md) — every capability
has a Python hook and a Rust method with the same wire semantics.

Choose Rust when:

- **The dependency graph matters.** A Rust worker is a self-contained
  executable — one binary per worker, no interpreter, no
  `requirements.txt`, no per-worker Python environment. Deployment is "copy
  one executable into the version directory".
- **Cold start and per-request overhead matter.** Python's hot path is
  optimized (a PyO3 native extension does zero-copy protobuf reads), but a
  Rust backend avoids the interpreter entirely — GIL-free concurrency, no
  sync/async adaptation layer, and no pickle/serialization glue.
- **The model is already Rust** — e.g. ONNX Runtime, Candle, `llama.cpp`
  bindings, or an in-house engine with a Rust API.

Choose Python (`LitAPI`, see [model-authoring.md](model-authoring.md)) when:

- The model lives in PyTorch/TensorFlow/JAX and you want the ecosystem
  (tokenizers, transforms, CUDA integrations) without FFI.
- You need the Python-only tooling: the analyzer, the `.lma` artifact packer,
  the benchmark harness, and the WebUI stay Python-side regardless.
- You want config-declared callbacks (`callbacks:` class paths in
  `config.yaml`) — Rust callbacks are registered statically in code.

Constraints that apply to both: workers are supervised subprocesses. A crash
marks the slot dead and routes around it without an automatic respawn;
`health_check_kill_threshold > 0` enables kill-and-respawn self-healing, and
`max_requests` provides rolling recycling. Inference stays in the worker —
neither backend may add an inference HTTP layer of its own.

## Architecture and process model

```
HTTP / gRPC clients
        │
        ▼
lite-server core (Rust)                worker process (your binary)
┌──────────────────────────┐           ┌──────────────────────────┐
│ registry + inference queue│── spawn ─►│ parse --endpoint ... argv │
│ ZMQ PAIR socket (binds)   │           │ ZMQ PAIR socket (connects)│
└──────────────────────────┘           │ setup() → v2 handshake    │
        ▲                              │ receive loop: protobuf    │
        └── protobuf responses ────────│ decode → predict → encode │
                                       └──────────────────────────┘
```

- The core binds a ZMQ `PAIR` endpoint (`ipc://` UDS on Unix, `tcp://` on
  Windows), spawns the worker binary, and waits for the handshake line on the
  worker's **stdout**. Unknown flags or a missing flag value fail the launch
  loudly (see [Launch arguments](#launch-arguments)).
- The handshake is a versioned JSON line (`WorkerHandshakeV2`,
  `protocol_version: 3` from this SDK; the v2 schema is reused): status,
  capabilities, model input/output metadata, custom-metric specs, and
  custom-route declarations. v3 additionally advertises the unary cancel
  control frame: the core sends it when a unary/batch waiter is gone, and a
  worker that implements it stops cooperatively at the next stage boundary.
  Such cancellation never interrupts a running synchronous call. A setup
  failure is reported the same way with `status: "error"` and an actionable
  message, so
  the core surfaces the cause instead of an opaque crash. During `setup()`
  the runtime redirects the worker's stdout to stderr so native-library init
  logs cannot corrupt that first line.
- After the handshake the data plane is protobuf over the same socket. The
  runtime dispatches requests concurrently on a multi-threaded tokio runtime;
  a dedicated thread owns the blocking libzmq socket, and a bounded outbound
  queue (capacity 1024) applies backpressure instead of dropping frames.
- A parent-death watchpoint exits the worker when the core disappears —
  Unix polls the parent pid at 1 Hz for reparenting, Windows waits on the
  parent process handle — covering SIGKILL and forced termination.
- On a `Stop` frame (model unload, rolling restart, graceful shutdown) the
  runtime finishes in-flight work briefly, runs `teardown()`, and exits; the
  core's kill timeout bounds the whole thing (see
  [Cancellation, deadlines, and shutdown](#cancellation-deadlines-and-shutdown)).

Because the wire is shared, the core-side feature set — batching queue,
adaptive batching, sequence affinity, priority hints, rate limiting, auth,
weighted routing, observability — works identically for Rust and Python
workers. Rust-specific limitations are listed in
[Deliberate differences](#deliberate-differences-from-the-python-worker).

## Create a project

```bash
lite-server init --template rust my_project
cd my_project
make build
lite-server serve --config server.yaml
```

For the current, unpublished 0.9 RC, first replace the generated version
requirement with the source-checkout `path` dependency described in
[Crates and features](#crates-and-features). Published releases can use the
generated manifest unchanged.

`make build` compiles the worker and copies the binary into
`model_repo/<model>/1/bin/`. The executable must stay inside the version
directory: the core rejects absolute paths and `..` segments so a stale model
config cannot execute an arbitrary path.

The minimal version config is a single line:

```yaml
backend: rust
```

`backend_executable` is optional: it defaults to `bin/<model_name>` with the
host executable suffix (`bin/my_model` on macOS/Linux, `bin/my_model.exe` on
Windows). Set it explicitly only when the binary lives elsewhere — for
example the content-addressed deploy flow below. `backend_manifest` is also
optional: when set, it names a metadata file inside the version directory
(typically `worker.toml`) that the core passes to the worker as `--manifest`;
when omitted no manifest argument is emitted.

The config generated by `lite-server init --template rust` writes
`backend_executable` explicitly because its `deploy.py` flow is
content-addressed — each build produces `bin/<name>-<hash12>` and rewrites
`backend_executable` to point at it, so the path never matches the
`bin/<model_name>` default:

```yaml
backend: rust
backend_executable: bin/my_model
accelerator: cpu
devices: 1
workers_per_device: 1
max_batch_size: 1
batch_timeout: 0.0
stream: false
hot_reload: true
hot_reload_patterns:
  - config.yaml
```

## Minimal project by hand

You do not need the template; a Rust worker is an ordinary binary crate. The
generated `Cargo.toml` (from
`python/lite_server/init/templates/rust/Cargo.toml.tmpl`) is:

```toml
[package]
name = "my_model"
version = "0.1.0"
edition = "2021"

[dependencies]
lite-server-worker = "<current release>"
serde_json = "1"
```

The template pins the exact lite-server release it was generated from
(Cargo is semver, so PEP 440 pre-release markers are normalized, e.g.
`0.9.0rc1` → `0.9.0-rc1`). A caret requirement like `"0.9"` works once the
matching release line is published to crates.io; during a release-candidate
period, use the `path` form from [Crates and features](#crates-and-features)
against a source checkout.

`src/main.rs` is a plain `Backend` implementation plus a `main` that runs it
(full source: `python/lite_server/init/templates/rust/main.rs.tmpl`):

```rust
use lite_server_worker::prelude::*;

#[derive(Default)]
struct Model;

impl Backend for Model {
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
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value.into()),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map(StageOutcome::Value)
                .map_err(|e| BackendError::bad_request(format!("payload must be JSON: {e}"))),
            InboundPayload::TritonBinary { head, .. } => Ok(head.into()),
        }
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(input.into())
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&serde_json::json!({ "output": output }))
            .map_err(|e| BackendError::internal(format!("serialize response: {e}")))
    }
}

fn main() -> Result<(), WorkerError> {
    WorkerBuilder::new(Model).run()
}
```

Build with `cargo build --release` and point `backend_executable` at the
binary inside `model_repo/<model>/<version>/bin/`.

## Crates and features

Worker authors depend on the public facade crate
`lite-server-worker`; it re-exports the internal workspace crates
(`worker-protocol`, `worker-sdk`, `worker-backend`, `worker-runtime`) under
stable `lite_server_worker::...` paths. The internal crates are
`publish = false` — do not depend on them directly. The facade version tracks
the server release and `Cargo.toml`/`pyproject.toml` stay in sync. The MSRV
is the workspace `rust-version`.

Published releases resolve from crates.io with a matching version:

```toml
[dependencies]
lite-server-worker = "0.9"
```

During a release-candidate period (like the current 0.9 RC) the facade is not
on crates.io; when building against a source checkout, depend on it by path
instead, as the in-repository example
[examples/29_rust_worker](../examples/29_rust_worker) does:

```toml
[dependencies]
# From a project directory at the repository root:
lite-server-worker = { path = "../facades/lite-server-worker" }
serde_json = "1"
```

Advanced signatures use types from companion crates; add direct dependencies
when you use them:

- `bytes::Bytes` and `futures::stream::BoxStream` appear in streaming and
  continuous-batching signatures (`bytes = "1"`, `futures = "0.3"`).
- `OpenAiCapabilities`, `WorkerMetadata`, and `TensorMetadata` come from the
  companion public `lite-server-worker-protocol` facade. Use the same release
  as `lite-server-worker`, or `../facades/lite-server-worker-protocol` for the
  source-checkout layout above.

Optional Cargo features (both off by default):

| Feature | What it pulls in |
|---|---|
| `ndarray` | `BatchOps` impls for `ndarray::ArrayD<T>` (Python `numpy.stack` / `list(output)` parity) plus an `ndarray` re-export to pin the version |
| `json-schema` | The built-in `JsonSchemaValidator` callback (Python `lite_server.callbacks.JsonSchemaValidator` parity); pulls the `jsonschema` crate |

```toml
[dependencies]
# For a published release, replace the path with `version = "0.9"`.
lite-server-worker = { path = "../facades/lite-server-worker", features = ["ndarray", "json-schema"] }
```

The crate is split into Python-shaped modules (`api`, `callbacks`, `context`,
`exceptions`, `response`, `route`, `server_proxy`, `chat`) plus Rust-only
modules (`backend`, `batch`, `pb`, `runtime`, `kserve`, `metrics`, `scrape`,
`sender`, `wire`). The common authoring names are also exported from the
crate root, and the `prelude` module carries them as one `use` line,
including `tracing`:

```rust
use lite_server_worker::prelude::*;
```

| Python import | Rust import |
|---|---|
| `from lite_server import LitAPI, BidiStreamHandler, ResponseSender` | `use lite_server_worker::api::{Backend, BidiStreamHandler, ResponseSender};` |
| `from lite_server import Callback` / `lite_server.callbacks` | `use lite_server_worker::callbacks::{Callback, CallbackFlow, StreamCloseReason};` |
| `from lite_server import RequestContext, CBSequence, Headers` | `use lite_server_worker::context::{RequestContext, CBSequence, Headers};` |
| `from lite_server.exceptions import BadRequestError` | `use lite_server_worker::exceptions::{BackendError, ErrorKind};` |
| `from lite_server.response import Response, encode_tensor` | `use lite_server_worker::response::{WorkerResponse, encode_tensor};` |
| `from lite_server.route import route, RouteRequest` | `use lite_server_worker::route::{RouteDef, RouteRequest};` |
| `from lite_server.server_proxy import ServerProxy` | `use lite_server_worker::server_proxy::ServerProxy;` |
| `from lite_server.chat import ChatAPI, ChatRequest` | `use lite_server_worker::chat::{ChatBackend, ChatRequest};` |
| `from lite_server import *` | `use lite_server_worker::prelude::*;` |

## The Backend trait

`Backend` is the request pipeline
(`crates/worker-backend/src/backend.rs`). The trait is generic (not
object-safe) over four associated types: `Input`/`Output` (the unary
pipeline value types) and `BatchedInput`/`BatchedOutput` (`()` when batching
is unsupported). `const CAPABILITIES: CapabilitySet` is the authoritative
capability declaration, validated against config at load and advertised in
the handshake; `fn metadata() -> WorkerMetadata` optionally declares
KServe-style input/output tensor metadata. `decode_request` and `predict`
return `Result<StageOutcome<_>, BackendError>` (a value or an early response);
`encode_response`, the batch methods, `predict_decoupled`, `prefill`, `step`,
`encode_sequence`, `handle_route`, `setup`, `teardown`, and `on_file_changed`
are `async fn` returning `Result<_, BackendError>`. `stream_predict` instead
returns a `BoxStream` of results, while `bidi_stream` synchronously returns a
handler. `metadata`, `routes`, and `has_finished` are synchronous.

The pipeline order for one unary request:

```
before_decode_request callbacks
  → decode_request(request: InboundRequest, ctx) -> Input
after_decode_request callbacks
  → predict(input: Input, ctx) -> Output
after_predict callbacks
  → encode_response(output: Output, ctx) -> WorkerResponse
after_encode_response callbacks
  (ctx.response_headers merge last; explicit response headers win)
```

### Early return

`decode_request` and `predict` return `StageOutcome<T>`: `Value(T)` continues
the pipeline; `Early(WorkerResponse)` ships that response immediately.
`StageOutcome` implements `From<T>`, so an ordinary stage returns
`Ok(value.into())`; `Ok(StageOutcome::Value(value))` is equivalent. An early
return is a success, not an error — it never fires `on_error`, and metrics
reported before it still reach the response.

What it skips depends on the stage, matching Python's `Response` returns and
`ctx.respond()`:

- From `decode_request`: the remaining decode hooks, `predict`,
  `encode_response`, and `after_encode_response`. `ctx.response_headers`
  still merge into the early response.
- From `predict`: `after_predict`, `encode_response`, and
  `after_encode_response`. ctx headers still merge.
- In a batch, an early `decode_request` short-circuits only that item; an
  early `predict` in the per-item fallback likewise produces that item's
  final response and skips postprocess. Batch items always ship their
  explicit response headers only — `ctx.response_headers` are not merged
  (Python `_handle_batch` parity).
- In a uni-stream, a decode-stage early ships one chunk and closes with
  `Done` reporting zero generated tokens; a decoupled open counts the
  response as its only chunk, matching the Python call sites.

A cache hit is the canonical case:

```rust
async fn decode_request(
    &self,
    request: InboundRequest,
    _ctx: &RequestContext,
) -> Result<StageOutcome<Self::Input>, BackendError> {
    let input = match request.payload {
        InboundPayload::Json(value) => value,
        InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
            .map_err(|e| BackendError::bad_request(format!("payload must be JSON: {e}")))?,
        InboundPayload::TritonBinary { head, .. } => head,
    };
    if let Some(cached) = self.cache.get(&input) {
        return Ok(StageOutcome::Early(cached));
    }
    Ok(input.into())
}
```

Stage-level early return has no separate capability flag; it is available to
every backend that serves the request.

The trait also has defaulted methods for batch (`batch`/`predict_batch`/
`unbatch`), streaming (`stream_predict`), decoupled streaming
(`predict_decoupled` with a `ResponseSender`), bidi (`bidi_stream` returning a
`BidiStreamHandler`), continuous batching
(`prefill`/`step`/`has_finished`/`encode_sequence`), custom routes
(`routes` returning `RouteDef`s, `handle_route`), and lifecycle
(`setup`/`teardown`/`on_file_changed`). The defaults differ by method:
most capability-gated execution methods return `BackendError::not_implemented`
until implemented; `has_finished` instead defaults to `true`. `setup` and
`teardown` default to a no-op `Ok(())`; `routes` defaults to an empty list;
and `on_file_changed` defaults to `ChangeOutcome::RestartRequired`.

A backend that implements only unary still serves batch and streaming
requests: the runtime falls back to per-item `predict` for batch and to
predict-once (one final chunk) for streaming, mirroring the Python worker.
Only those two flags are advertised on the backend's behalf; other `Backend`
capabilities must be declared and implemented. `ChatBackend` declares OpenAI
sub-capabilities separately (see [Typed OpenAI](#typed-openai-chatbackend)).

### Capabilities

`CAPABILITIES` is the single source the core validates at load time and
advertises on `/v2` and `/v1/models`. Declare only what the backend serves:
a request for an unadvertised capability is rejected explicitly (501/400)
instead of failing as a runtime 500.

```rust
const CAPABILITIES: CapabilitySet = CapabilitySet {
    unary: true,
    batch: true,
    stream: true,
    protocols: ProtocolCapabilities {
        native: true,
        kserve: true,
        openai: false,
    },
    ..CapabilitySet::none()
};
```

`ProtocolCapabilities` declares which client protocols the backend accepts;
`CapabilitySet::none()` keeps every other flag off (`batch`, `bidi`,
`decoupled`, `continuous_batching`, `custom_routes`, `callbacks`,
`custom_metrics`, `accelerator_metrics`, `file_changed`, `openai`). Start
narrow and add flags as the methods are implemented. The declaration must be
a `const`: an advertised-but-unimplemented capability is a defect the runtime
surfaces, never a fallback trigger.

## Request and response types

`decode_request` receives an `InboundRequest`
(`crates/worker-sdk/src/wire.rs`):

```rust
pub struct InboundRequest {
    pub payload: InboundPayload,
    pub meta: RequestMeta,
}

pub enum InboundPayload {
    Json(serde_json::Value),
    Raw { bytes: Bytes, content_type: Option<String> },
    TritonBinary { head: serde_json::Value, inputs: BTreeMap<String, Bytes> },
}
```

- `Json` — the parsed JSON body (the native `/v2` and OpenAI surfaces).
- `Raw` — verbatim bytes with the client's content type (non-JSON
  `application/octet-stream` and friends); decode dtypes/shapes from
  `meta.headers` the same way the Python guide shows.
- `TritonBinary` — the KServe V2 binary extension: a JSON head plus
  named raw tensor blocks; use the `kserve` module helpers instead of
  hand-decoding (see [Tensors and devices](#tensors-and-devices)).

`RequestMeta` carries `request_id`, `model`, `version`, `route`, `headers`
(an order- and duplicate-preserving `Headers` with `get`/`getlist`), `client_ip`,
`timestamp_ns`, `method`, `query`, `path_params`, `deadline_unix_ns`,
`sequence_id`, `sequence_start` / `sequence_end` (the Triton lifecycle
markers from the KServe unary `parameters` — `Option<bool>`, absent means
not-a-boundary; transitions keyed by `sequence_id` must be idempotent
because delivery can be retried and affinity is best effort), and
`operation` (typed OpenAI selector: `chat` / `completions` / `embeddings`).

The encoded side is `WorkerResponse`:

```rust
pub struct WorkerResponse {
    pub content: Bytes,
    pub status_code: u16,
    pub headers: Headers,
    pub media_type: Option<String>,
}
```

Shortcut constructors: `WorkerResponse::json(&value)` (200,
`application/json`), `text(...)` (`text/plain`), `html(...)` (`text/html`),
`redirect(url)` (302 + `location`), each combinable with
`.with_status(...)` / `.with_media_type(...)` / `.with_header(...)`. Any
non-JSON media type switches the core to binary passthrough: the body is
forwarded verbatim and the status code plus custom headers reach the client
on both HTTP and gRPC.

## Tensors and devices

There is no DLPack integration today. Tensor data crosses the worker wire
as opaque bytes; the SDK deliberately stays free of array dependencies and
never inspects payloads. Three conventions cover the tensor surface:

1. **Unary binary passthrough** with `encode_tensor`
   (`crates/worker-sdk/src/wire.rs`): raw contiguous bytes as
   `application/octet-stream` with `x-tensor-dtype` (a numpy dtype string
   such as `"<f4"`) and `x-tensor-shape` (comma-separated dims) headers —
   byte-for-byte Python `encode_tensor` parity. An empty shape is rejected
   (the header cannot express 0-d; reshape to `[1]` first).
2. **KServe V2 tensor envelopes** via the `kserve` module
   (`crates/worker-sdk/src/kserve/mod.rs`, Python `lite_server.kserve`
   parity):
   - Request side: `parse_inputs(&head, &inputs) ->
     Result<BTreeMap<String, TensorView>, BackendError>` turns a `TritonBinary`
     head + blocks into typed, zero-copy views —
     `Bytes`-backed raw blocks for fixed-width types, decoded `Bytes`
     elements for `BYTES`. `TensorView::elements::<T>()` yields a
     `TensorIter`; `bytes_elements()` handles `BYTES`. Malformed heads and
     blocks return structured 400s with code `invalid_triton_binary_head`,
     never a panic.
   - Response side: `TensorOutput::new(name, datatype, shape, data)` provides
     full control, while `typed(...)` / `fp16(...)` / `bf16(...)` / `bytes(...)`
     construct typed outputs. `build_response(&outputs, request_id)` assembles
     the `{id?, outputs: [...]}` envelope. `BF16` views expose raw `u16` bit
     patterns, while `TensorOutput::bf16` accepts `f32` values that the core
     narrows to BF16. `FP16` views widen to `f32`; `TensorOutput::fp16`
     likewise accepts `f32` values for narrowing.
   - `parse_payload(...)` is the single-entry dispatcher over
     `InboundPayload`.
3. **KServe model metadata** advertised in the handshake via
   `Backend::metadata()` (`WorkerMetadata` with `TensorMetadata` inputs and
   outputs), surfaced by the core's `/v2` model-metadata endpoints.

Devices: `setup` receives `ctx.device: &str` (for example `"cpu:0"`,
`"cuda:1"`) — an opaque label composed from `accelerator` / `devices` /
`workers_per_device` in the version config. The framework does not
auto-detect hardware; your `setup()` interprets the label and pins the
runtime to it. There is no device-pluggable memory API: tensors your model
produces in device memory must be copied to host bytes before
`encode_response`.

## Streaming

Asynchronous backend methods run on the multi-threaded tokio runtime; there
is no separate sync base type. Blocking work should run on
`tokio::task::spawn_blocking` (or be truly non-blocking) so one request never
stalls the socket loop.

Three stream shapes, each gated by its capability flag:

- **Model-streamed (uni-stream)** — implement
  `stream_predict(&self, input, ctx) -> BoxStream<'_, Result<Output, BackendError>>`.
  The runtime encodes each yielded output through `encode_response` and the
  data callbacks fire per chunk. Streaming is served when the backend
  advertises `stream: true` in `CAPABILITIES` (folded across the version's
  workers). Two sources advertise that flag: your own declaration, and the
  runtime's unary fallback — a backend declaring only `unary: true` still
  shows `stream` in the handshake, but those requests run the predict-once
  fallback (`predict` once, one final chunk), not `stream_predict`. To serve
  model-streamed output, declare `stream: true` and implement
  `stream_predict`. Setting `stream: true` in the version config
  additionally load-time-validates that the backend advertises it — a
  config/backend mismatch fails the load with a clear error. Cancellation is
  enforced between chunks; `ctx.is_cancelled()` / `ctx.deadline_remaining_ms()` let you stop
  cooperatively (a chunk that never yields cannot be interrupted).
- **Decoupled 1:N** — implement
  `predict_decoupled(&self, input, ctx, sender: ResponseSender<Output>)`. The
  method may return immediately; `sender.send(chunk).await` provides
  backpressure, `sender.close().await` ends the stream, `sender.error(err).await`
  fails it, and `sender.closed()` reports cancellation (client disconnect, idle
  reclaim, shutdown) so push loops can exit. `ResponseSender` is cloneable for
  background tasks. Note: Python's grace `closing` flag has no Rust
  counterpart yet — `closed()` only reports that `close()` was called or the
  stream was cancelled.
- **Bidi sessions** — implement
  `bidi_stream(&self, ctx) -> Result<Box<dyn BidiStreamHandler<Output>>, BackendError>`
  returning a handler with `on_open(BidiOpen, &BidiSender)` /
  `on_chunk(BidiChunk, &BidiSender)` / `on_close(&BidiSender)`.
  `BidiChunk.data` is the verbatim wire bytes; `BidiChunk.payload` is the
  structured view under the session's content type. One handler instance per
  connection.

The reference backend `crates/worker-runtime/src/bin/echo-worker.rs`
implements all three and doubles as the parity-suite fixture.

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

```rust
use lite_server_worker::{Backend, BackendError, BatchOps, BatchContext};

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

`BatchContext` exposes the per-item `requests: &[RequestContext]` in input
order — do not reorder inputs inside `batch`, or results are written back to
the wrong requests. An item that carries sequence identity or lifecycle
markers arrives with its own meta on its own `RequestContext`
(`sequence_id` / `sequence_start` / `sequence_end`, Python `_handle_batch`
parity), and the item `uid` is the per-item request id.

For `ArrayD`, mismatched shapes, an empty item list, and unbatching a 0-d
array return structured `BackendError`s — never a panic — with the same
batch-level 500 mapping Python's `numpy.stack` / `list(output)` failures get.
`Vec<T>` is an infallible passthrough, including an empty list.
`predict_batch` itself stays model-specific: run the model on the stacked
value and return the stacked output.

A backend that does *not* declare `batch` keeps the existing fallback: batch
requests are served by per-item `predict` calls, and declaring only unary
changes nothing. The helpers only remove boilerplate from backends that do
declare `BATCH`; they never upgrade a unary-only backend to a stacked
predict.

## Continuous batching

A backend that declares `continuous_batching: true` implements
`prefill`/`step`/`has_finished`/`encode_sequence`; enable it with
`continuous_batching: true` in the version config (as with Python) and the
core passes `--continuous-batching` at launch. The step loop drives your
backend with one `CBSequence` per in-flight sequence, matching Python's
`active_sequences`:

```rust
async fn step(
    &mut self,
    active_sequences: &mut [CBSequence<Self::Input>],
) -> Result<Vec<Bytes>, BackendError> {
    // One token per sequence, in order.
    Ok(active_sequences.iter().map(|seq| next_token(seq)).collect())
}
```

Each `CBSequence` carries everything the step loop knows about *that*
sequence:

- `uid: SequenceId` and `input` (the decoded request, kept by the runtime),
- `ctx: RequestContext` — the sequence's own request context,
- `meta()` / `state()` — accessors for `ctx.meta` and `ctx.state` (Python
  `CBSequence.meta` / `CBSequence.state`). The state bag is shared with the
  context `prefill`/`has_finished`/`encode_sequence` receive, so state
  written during `prefill` or `step` is visible at encode time,
- `output: Vec<Bytes>` — the generated token history produced so far
  (Python `CBSequence.output`). This is *not* `Backend::Output`: it holds the
  raw tokens for this sequence, not the backend's typed model output. The
  runtime moves the history into the active view for each step and back out
  afterwards, so reading it costs no copy.

`step` takes no batch-level context — Python validates that `step` declares
no `ctx` parameter for the same reason: a batch-wide context would silently
attribute one sequence's metadata and state to every sequence in the batch.
Read per-sequence data from the sequence itself.

`has_finished(seq, token, generated_sequence, ctx)` runs per sequence after
its token is appended, and `encode_sequence(tokens, ctx)` receives the whole
generated list once the sequence completes (the counterpart of Python's
`encode_response` on the accumulated output, a documented exception: Rust
needs the distinct method because its input is the token list and its context
is the completed sequence).

## Model config

The runtime reads the version's `config.yaml` (the `--config` path the core
passes) once before setup and exposes the parsed mapping as `ctx.config`, a
read-only `ModelConfig` view over the whole document — exactly Python's
`self.config`. Launch metadata (model name, version, config path, and the
legacy raw settings view) stays on `ctx.worker: &WorkerConfig`, and the setup
device is `ctx.device: &str`. Custom keys are preserved verbatim, so a model
can tune behavior without code changes:

```yaml
# model_repo/my_model/1/config.yaml
backend: rust

# Custom parameters
custom:
  threshold: 7
  enabled: true
  tags: [alpha, beta]
```

```rust
async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
    let custom = ctx.config.get("custom").cloned().unwrap_or_default();
    self.threshold = custom["threshold"].as_i64().unwrap_or(0);
    self.enabled = custom["enabled"].as_bool().unwrap_or(false);
    self.device = ctx.device.to_string();
    let model = &ctx.worker.model;
    Ok(())
}
```

The view also exposes `as_value()` for the whole document and `get`/`len`/
`is_empty` for top-level keys; `config_path` stays available on
`WorkerConfig`; `WorkerConfig::settings` still carries the same parsed view
as launch metadata. Launching without `--config` yields an empty mapping. Unlike
Python's missing-file fallback to `{}`, a named but missing file fails the
launch: the core always passes a config path for Rust backends, so silently
serving empty settings would hide a broken launch. Invalid YAML and
non-mapping documents fail through the same structured error handshake and
nonzero exit, with the path included in the message. Empty and `null`
documents normalize to an empty mapping, matching Python's
`yaml.safe_load(...) or {}`.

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

## Callbacks

Callbacks are `Callback<B>` implementations registered statically on the
builder — there is no `config.yaml` class-path loading for Rust
([JSON Schema validation](#json-schema-validation) is the built-in example).
They run in registration order around the pipeline stages:

```
before_setup / after_setup                          (lifecycle)
before_decode_request → decode_request → after_decode_request
  → after_predict → encode_response → after_encode_response
after_batch → predict_batch → after_unbatch         (declared batch)
on_error / on_stream_close                          (failure and stream end)
before_teardown / after_teardown                    (lifecycle)
```

- `before_decode_request`, `after_decode_request`, and `after_predict` receive
  `&mut` stage values plus `&mut RequestContext` and return
  `CallbackFlow::Continue` or `CallbackFlow::Respond(WorkerResponse)` for early
  exit (the terminal `after_encode_response` chain still runs, as in Python).
  `after_encode_response` instead receives `&mut WorkerResponse` plus
  `&mut RequestContext` and returns `Result<(), BackendError>`. It runs
  before `ctx.response_headers` are merged into the response (explicit
  response headers win), matching Python `Pipeline.finalize`.
- `after_batch` / `after_unbatch` see the whole batch
  (`&mut [RequestContext]` aligned positionally with the inputs).
- `on_stream_close(ctx, reason)` runs once per stream with
  `StreamCloseReason` (`Done`/`Cancel`/`Deadline`/`Idle`/`Error`/`WorkerEof`;
  `as_str()` projects to Python's `"done"`/`"cancel"`/`"error"`).
- Lifecycle hooks (`before_setup` / `after_setup` / `before_teardown` /
  `after_teardown`) return `()` and have no error channel; the runtime awaits
  them in registration order. The one failure the runtime logs instead of
  propagating is a `Backend::teardown` error (warn-level,
  `backend teardown failed`) — the shutdown continues either way.

`Callback::on_error(ctx, error) -> Result<Option<WorkerResponse>, BackendError>`
observes a failure and may replace the response: every registered hook sees
the original error, a `Some(WorkerResponse)` replaces unary, route, and
stream errors (last `Some` wins), batch responses observe but discard
replacements, and a returned `Err` is logged and never masks the original
error. This matches Python's `on_error(ctx, exc) -> Response | None`.

## JSON Schema validation

The built-in `JsonSchemaValidator` callback mirrors Python's
`lite_server.callbacks.JsonSchemaValidator`. It is opt-in through the
facade's `json-schema` Cargo feature (the default build pulls no
`jsonschema` dependency):

```toml
[dependencies]
# Same released-vs-path note as in [Crates and features](#crates-and-features).
lite-server-worker = { path = "../facades/lite-server-worker", features = ["json-schema"] }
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
use lite_server_worker::{
    ChatBackend, ChatChoice, ChatMessage, ChatRequest, ChatResponse, ChatUsage,
    OpenAiFuture, RequestContext,
};
use lite_server_worker_protocol::OpenAiCapabilities;

impl ChatBackend for MyModel {
    fn chat_capabilities(&self) -> OpenAiCapabilities {
        OpenAiCapabilities {
            chat: true,
            usage_reporting: true,
            ..OpenAiCapabilities::none()
        }
    }

    fn chat(
        &self,
        request: ChatRequest,
        _ctx: &RequestContext,
    ) -> OpenAiFuture<'_, ChatResponse> {
        Box::pin(async move {
            let message = ChatMessage {
                role: "assistant".to_string(),
                content: serde_json::json!("hello"),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                extra: Default::default(),
            };
            Ok(ChatResponse {
                id: "chatcmpl-1".to_string(),
                object: "chat.completion".to_string(),
                created: 0, // Use the current UNIX timestamp in a real adapter.
                model: request.model.unwrap_or_else(|| "my-model".to_string()),
                choices: vec![ChatChoice {
                    index: 0,
                    message,
                    finish_reason: Some("stop".to_string()),
                    logprobs: None,
                }],
                usage: Some(ChatUsage::new(0, 1)),
                extra: Default::default(),
            })
        })
    }
}
```

`ChatBackend` declares its own `chat_capabilities()` (`chat`, `completions`,
`embeddings`, `stream`, `tools`, `structured_outputs`, `logprobs`,
`usage_reporting`; `chat` implies `usage_reporting`). The runtime merges that
declaration into the handshake, so an adapter that does not parse tools
cannot advertise them. Register it with
`WorkerBuilder::new(backend).openai(Arc::new(adapter))`. The trait is
object-safe and has defaulted `chat_stream` / `completion` /
`completion_stream` / `embeddings` methods returning
`not_implemented` until implemented.

`ChatRequest` types the validated top-level fields: `max_tokens` is the
canonical token limit (`max_completion_tokens` is accepted as a wire alias
but never duplicated), and `stop` is typed as one sequence or a list.
Everything else arrives in `extra` untouched. The full reference adapter
(chat, streaming, tools, structured outputs, logprobs, completions,
embeddings) is `EchoOpenAi` in
`crates/worker-runtime/src/bin/echo-worker.rs`.

The Python equivalent is `lite_server.ChatAPI`; the parity matrix is in
[worker-parity.md](worker-parity.md).

## Request context and helpers

`RequestContext` carries what Python's `ctx` does: `mode` names the dispatch
scenario (`Unary`/`Batch`/`Stream`/`Bidi`/`Decoupled`/`ContinuousBatching`/
`Route`), and `mode.as_str()` returns the Python `ctx.mode` string
(`"unary"`/`"batch"`/`"stream"`/`"bidi"`/`"decoupled"`/`"cb"`, or `None` for
a custom route). `is_cancelled()` and `deadline_remaining_ms()` support
cooperative cancellation between chunks, `elapsed_ms()` reports request age,
and `state` is a typed per-request store shared by clones (`RequestState`).
Callbacks accumulate response headers on `ctx.response_headers`.
`StreamCloseReason` likewise exposes `as_str()` (`"done"`/`"cancel"`/
`"error"`) for the Python close-reason vocabulary while keeping the richer
Rust variants.

`stage` tags the pipeline stage currently driving the request
(`PipelineStage::DecodeRequest`/`Predict`/`BatchPredict`/`EncodeResponse`,
set before the stage runs — Python `ctx.stage`), so `on_error` can see which
stage raised; it stays `None` on custom routes.
`stream_stats` is the uni-stream chunk/byte totals (`StreamStats`,
Python `ctx.stream_stats`): the runtime installs it when a model-streamed
run starts consuming and every `on_stream_close` path reads it. Only
emitted chunks count — an early frame or an `on_error` replacement ships
outside the stats — and non-uni-stream shapes leave it `None`.

`ctx.metrics` is a `MetricsHandle`: register custom metrics with
`register_metric`, report values with `report_metric`, count generated
tokens with `report_tokens`, and record per-device accelerator readings with
`report_accelerator_metrics` (one latest reading per device, drained into
the response metrics).

## Custom routes and the ServerProxy

Declare extra HTTP endpoints with `routes() -> Vec<RouteDef>` (method + path)
and handle them in `handle_route(request: RouteRequest, ctx: &RouteContext)`.
Route tails live under `/v2/models/<model>/` and are dispatched to the
worker over the same channel as inference. `RouteRequest` carries
`path_params` (from `{name}` segments), `query`, `headers`, the raw `body`,
and `meta`; `RouteContext` adds `server: ServerProxy`, `metrics`,
`cancellation`, and the shared per-request `state`.

Return `RouteResponse::Unary(WorkerResponse)` or
`RouteResponse::Stream(BoxStream<Result<WorkerResponse, BackendError>>)` —
streamed route responses become chunked HTTP responses (SSE framing when the
media type is `text/event-stream`, verbatim bytes otherwise), mirroring
Python's `StreamingResponse`.

Limits to know:

- **Reserved tails** — `compare`, `versions`, `ready`, `health`, `reload`,
  `infer`, `events`, `stream` are system routes
  (`crates/engine/src/worker/protocol.rs`); a declared route whose first
  segment collides is skipped with a warning, exactly as with Python
  `@route`.
- **Self-inference is rejected** — `ctx.server.inference().infer(model,
  version, body)` calls another model through the core's public HTTP surface,
  but inferring the handler's own model+version is rejected with a 400 before
  the request is sent: a route handler occupies its worker, so self-inference
  would deadlock a single-worker version. Call the backend method directly
  for own-model logic.
- **The proxy needs `--server-http`.** When the core launches the worker it
  passes its loopback HTTP base; a worker started without it (or a manually
  built `ServerProxy::unavailable()`) fails every proxy operation fast with
  `unavailable` instead of dialing an empty base.

The grouped views match Python's `ctx.server`:

```rust
let loaded = ctx.server.registry().list_loaded().await?;   // Vec<ModelInfo>
let one = ctx.server.registry().get("embedder").await?;    // ModelInfo
let value = ctx.server
    .metrics()
    .query("liteserver_requests_total", &[("model", "echo")])
    .await?;                                               // Option<f64>
let samples = ctx.server.metrics().scrape().await?;        // typed samples
let reply = ctx.server
    .inference()
    .infer("embedder", Some("1"), payload_bytes.into())
    .await?;                                               // WorkerResponse
```

The loopback client is plain HTTP/1.1 over `tokio` + `hyper` — one fresh
connection per call. Registry/metrics views scrape live data (no caching);
`metrics().query` suits counters and gauges while histograms surface as
separate `<name>_bucket` / `_sum` / `_count` samples.

## Custom metrics

Custom metrics ride the response's piggyback channel into the core's
Prometheus output (`/metrics`), separated from built-ins by the `model`
label — the Rust surface is `MetricsHandle`
(`crates/worker-sdk/src/metrics.rs`), the same handle Python exposes as
`register_metric` / `report_metric`:

```rust
async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
    self.device = ctx.device.to_string();
    self.hits = Some(ctx.metrics.register_metric("my_hits", MetricKind::Counter));
    self.latency = Some(ctx.metrics.register_metric("my_latency_ms", MetricKind::Histogram));
    Ok(())
}

async fn predict(&self, input: Self::Input, ctx: &RequestContext) -> Result<StageOutcome<Self::Output>, BackendError> {
    let start = std::time::Instant::now();
    let output = self.run_model(input).await?;
    if let Some(id) = self.hits {
        ctx.metrics.report_metric(id, 1.0);
    }
    if let Some(id) = self.latency {
        ctx.metrics.report_metric(id, start.elapsed().as_secs_f64() * 1000.0);
    }
    ctx.metrics.report_accelerator_metrics(AcceleratorReading {
        device: self.device.clone(),
        accel: "cuda".to_string(),
        utilization_percent: Some(72.0),
        memory_used_bytes: Some(6.4e9),
        memory_total_bytes: Some(8.0e9),
        temperature_celsius: None,
    });
    Ok(output.into())
}
```

Kinds: `MetricKind::Counter` / `Gauge` / `Histogram`. Counters must not end
in `_total` (Prometheus appends it); `report_tokens(n)` feeds the shared
`tokens_generated` counter; `report_accelerator_metrics` keeps one latest
reading per `(device, accel)` pair, bounded at 64 pairs. Register in
`setup()` (specs ship in the handshake) and report by `MetricId` on the hot
path — every context (`setup`, request, batch, route, change, teardown)
carries a `metrics` handle.

## Logging and debugging

Log through `tracing` (re-exported from the prelude, so the crate does not
need its own subscriber):

```rust
tracing::info!(model = %ctx.worker.model, "loaded weights");
tracing::warn!(request_id = %ctx.meta.request_id, "slow request");
```

- The runtime installs a stderr `tracing_subscriber` whose lines carry the
  `[LEVEL]` prefix the core's worker-stderr forwarder classifies. The
  `--log-level` launch flag sets the base directive; `RUST_LOG` overrides it
  (the filter is `EnvFilter`, defaulting to `warn` plus the launch level).
- Keep stdout clean: the handshake line is the only thing the core reads
  from stdout, and the runtime redirects stdout to stderr for the duration of
  `setup()` so native-library init prints cannot corrupt it. The core
  classifies and forwards the worker's **stderr** (the `[LEVEL]` prefix) into
  its own log stream; after the guard drops, stray stdout writes are simply
  unread. Prefer `tracing` over `println!` for anything you want to see.
- Every response carries `x-request-id` (echoing the client's
  `x-client-request-id` or a fresh UUID); correlate worker logs with
  `ctx.meta.request_id`.
- For wire-level debugging, `WorkerBuilder::run_with_args(WorkerArgs)` lets
  an embedding test drive the runtime with explicit argv, and the
  `worker-runtime` contract tests show how to boot a worker against a
  scripted core socket (see [Testing](#testing-your-backend)).
- Rebuild discipline: a stale editable build of the *server* silently serves
  old Rust code after core changes — `uv sync` (or
  `uv run --with maturin maturin develop`) before testing; a stale
  `target/release` worker binary is avoided by the content-addressed
  `deploy.py` flow (see [Deployment](#deployment-versioning-and-performance)).

## Cancellation, deadlines, and shutdown

- **Cancellation** is a shared `Cancellation` token on the context:
  `is_cancelled()` polls, `cancelled()` awaits. The core flips it on client
  disconnect and shutdown; stream senders observe it and fail fast.
- **Unary/batch cancel frames** — a v3 `Request.cancel` flips the in-flight
  request's token. Unary and custom-route futures are dropped at their next
  await once cancelled, and a cancelled batch item answers
  504 / `cancelled` without failing its siblings; a cancel arriving during a
  batch predict cannot stop that single backend call, so the item answers
  once predict returns. Async backends must be cancel-safe at await points;
  synchronous blocking work inside a backend cannot be interrupted and runs
  to completion before the runtime observes the cancel.
- **Deadlines** arrive as the absolute `meta.deadline_unix_ns`; check
  `ctx.deadline_remaining_ms()` per chunk (negative once expired) and stop
  streaming cooperatively. Unary requests that overrun the budget fail with
  504 / `DEADLINE_EXCEEDED` — returning `BackendError::deadline_exceeded`
  yourself keeps the same status and wire shape.
- **Shutdown** — on a `Stop` frame the runtime drains the outbound queue,
  gives in-flight request tasks a brief grace window, aborts the
  continuous-batching step loop, runs `teardown()` (plus the
  `before_teardown`/`after_teardown` callbacks), and exits. Teardown must
  fit the core's `worker_kill_timeout` (default 10s) or the worker is
  SIGKILLed mid-teardown; the parent-death watchpoint covers the case where
  the core dies first. As in Python, `teardown()` does not run on a kill
  (crash/OOM, health-check SIGKILL) — never put must-not-lose persistence
  there.
- **Panics** are contained at the request boundary: the client receives an
  explicit internal error and the worker keeps serving. A process-level crash
  is not auto-respawned by the supervisor; recovery is opt-in through
  `health_check_kill_threshold > 0` or a rolling `max_requests` recycle.
  Panics are not a control-flow mechanism — return `BackendError` instead.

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

Smaller divergences, kept deliberately:

- No config-driven callback loading (`callbacks:` class paths are a
  Python-only config key); callback registration is code-side.
- No grace `closing` flag on `ResponseSender` (Python-only today);
  `closed()` covers calls to `close()` and cancellation.
- Model config load fails the launch on a missing/unreadable file instead of
  falling back to `{}`.
- `step` and `encode_sequence` are separate methods (Python reuses
  `encode_response`) because the continuous-batching input is the token list,
  not the typed `Output`.
- Python's `encode_response` may return a `Response` to bypass the terminal
  `after_encode_response` chain; Rust's `encode_response` returns
  `WorkerResponse`, so the terminal chain always runs. This keeps validation
  and audit hooks effective; it is the `early_return_encode_response` parity
  exception.

Everything else — capability semantics, error mapping, stream framing,
batching arity, metric naming — is parity-tested; see
[worker-parity.md](worker-parity.md).

## Errors

Return `BackendError`; the runtime maps it to the protobuf response status.
Use a typed constructor rather than a free-form message so the core can map
the kind to HTTP/gRPC. `ErrorKind` is `#[non_exhaustive]`; the constructors
are `bad_request`, `unauthorized`, `forbidden`, `not_found`, `internal`,
`server_error`, `unavailable`, `not_implemented(capability)`,
`deadline_exceeded`, `cancelled`, and `model_error(status, detail)`. The
status/wire-type table is shared with the Python worker and lives in
`tests/parity/error-mapping.json`:

| Constructor | Status | Wire `error_type` |
|---|---|---|
| `bad_request` | 400 | `invalid_request_error` |
| `unauthorized` | 401 | `authentication_error` |
| `forbidden` | 403 | `permission_denied_error` |
| `not_found` | 404 | `not_found_error` |
| `internal` | 500 | `server_error` (unexpected; detail sanitized) |
| `server_error` | 500 | `server_error` (author-declared; detail reaches the caller) |
| `unavailable` | 503 | `service_unavailable` |
| `not_implemented` | 501 | `not_implemented` |
| `deadline_exceeded` | 504 | `server_error` + code `deadline_exceeded` |
| `cancelled` | 504 | `server_error` + code `cancelled` |
| `model_error` | caller-supplied | `model_error` |

Read fields with `detail()` (the wire JSON key stays `"message"`),
`error_type()`, `kind()`, `status_code()`, `code()`, `param()`, and
`headers()`. Structured builders survive the trip: `with_code`/`with_param`/
`with_headers` attach the OpenAI-style error code, parameter, and response
headers, and `with_error_type` overrides the wire type — Python's
`HTTPException(error_type=...)` parity. `unavailable` is the retryable
class; a parseable `Retry-After` header upgrades it to
`RetryClass::RetryAfter(secs)`.

`error_origin()` reports where the failure originated, so the core's retry
and outlier-scoring policy matches the Python worker: `deadline_exceeded` (and
`cancelled`) is `"cancel"`, `internal` is `"internal"`, and every other
constructor is `"model"`. The runtime stamps it onto the error frame; an
author-declared 5xx is retried only for 429/502/503/504, and an internal
failure is neither retried nor scored.

## Launch arguments

When the core spawns a Rust worker it passes (`crates/engine/src/worker/launch.rs`):

```
--model-name NAME --version VERSION --config PATH [--manifest PATH]
--device DEVICE --worker-id N --endpoint ENDPOINT --log-level LEVEL
[--continuous-batching] [--server-http BASE]
```

The worker-side parser (`crates/worker-runtime/src/runtime/args.rs`) accepts
both `--flag value` and `--flag=value`; unknown flags, non-UTF-8 arguments,
and missing required flags (`--model-name`, `--worker-id`, `--endpoint`)
fail the launch with a usage message. `--endpoint` is the ZMQ PAIR endpoint
to connect to, `--server-http` is the loopback base the `ServerProxy` uses,
and `--manifest` lands in `WorkerConfig::manifest_path` for the worker's own
configuration loading.

## Testing your backend

Three layers, all present in this repository:

1. **Unit tests** — backend logic is plain Rust: build the typed
   pipeline stages directly and assert on `WorkerResponse`. The SDK's own
   tests (`crates/worker-sdk/src/context.rs`, `wire.rs`, `kserve/tests.rs`)
   show the pattern; `ModelConfig`, `RequestState`, and `Headers` are plain
   values needing no runtime.
2. **Contract tests** — `crates/worker-runtime/tests/` boots the real
   runtime against a scripted core (handshake capture, startup failures,
   wire-contract assertions). The dev-only `crates/testkit` crate supplies
   the harness: `ScriptedHandshake` builds v2 handshake JSON,
   `unary_json` / `unary_error` / `stream_start` / `stream_chunk` /
   `stream_done` / `stream_error` build the protobuf frames a worker would
   emit, `ScriptedOpenAiBackend` replays fixture-defined OpenAI responses,
   and `run_codec_contract` drives codec fixtures. These crates are
   `publish = false`; downstream authors typically depend only on the facade
   and copy the patterns.
3. **Parity tests** — the `echo-worker` binary
   (`crates/worker-runtime/src/bin/echo-worker.rs`) is the reference backend:
   every capability (unary, batch, stream, decoupled, bidi, continuous
   batching, routes, callbacks, metrics, OpenAI, error vocabulary) is driven
   by shared JSON fixtures under `tests/parity/` (`error-mapping.json`,
   `worker-parity.toml`, capability fixtures) so the Rust and Python workers
   are compared assertion-for-assertion. `docs/worker-parity.md` is generated
   from the same sources.

For an end-to-end smoke without writing tests, run the server against a
model repo pointing `backend_executable` at your binary and POST to
`/v2/models/<model>/infer` — the worker logs (stderr, `[LEVEL]` prefix) and
the core's structured error responses cover most wiring mistakes.

## Deployment, versioning, and performance

- **Deploy flow.** `make build` → `cargo build --release` → `deploy.py`
  copies the binary into `bin/<name>-<hash12>` (content-addressed, never
  overwrites) and atomically rewrites the single `backend_executable:` line
  in `config.yaml`. The file watcher (with
  `hot_reload_patterns: [config.yaml]`) turns that edit into a rolling
  reload. `deploy.py` never overwrites or deletes an existing binary, so
  rebuilds are safe on every platform — no ETXTBSY on Unix, no file-lock on
  Windows; the old executable stays untouched for any worker still running
  it. Clean up stale `bin/` files manually once the model has reloaded (keep
  the one `backend_executable` currently names). For production rollouts
  prefer a new version directory plus the Admin API or `control_mode: auto`.
- **Version compatibility.** Workers speak worker-protocol **v2** (the
  versioned `WorkerHandshakeV2` line); the core accepts v1–v2. The handshake
  schema is closed (`deny_unknown_fields`), so protocol drift is a version
  bump, not silent breakage. The `Backend` trait is additive-only: new
  methods ship with defaults or behind capability flags, so a backend
  compiled against an older SDK keeps compiling; the facade crate owns the
  semver contract while internal crates stay unpublished.
- **Performance notes.**
  - Build with `--release` for any measurement; a debug worker dominates
    timings.
  - Keep `decode_request` / `encode_response` cheap; they run per request (or
    per chunk).
  - Prefer `Bytes`-shaped payloads and zero-copy views (`TensorView`,
    `encode_tensor`) over `Vec<u8>` round trips.
  - Batching wins come from `predict_batch` on a stacked value — declaring
    `batch: true` with a per-item loop inside adds nothing over the
    fallback.
  - Register metrics once in `setup` so their specs are present in the
    handshake, then report by `MetricId` on the hot path; registering later
    does not update the handshake.
  - Never benchmark through `uv run` (it swaps the release wheel for an
    editable debug build) — use `.venv/bin/python`, per the project README.

## Common failures

| Symptom | Likely cause |
|---|---|
| Version stuck `loading`, worker exits nonzero | Launch argv contract violation (unknown flag, missing `--endpoint`), unreadable/unmappable `config.yaml`, or `setup()` returned an error — the core reports the structured handshake message; run the binary manually with the same argv to reproduce. |
| `backend executable ... outside the version directory` | `backend_executable` is absolute or contains `..` — it must stay inside the version directory. |
| Worker "ready" never arrives; setup logs invisible | Something wrote to stdout during startup. The runtime redirects stdout during `setup()`, but a binary that takes over file descriptor 1 itself (daemonizing, closing fds) breaks the handshake — keep the process attached to its stdout. |
| Custom route 404s | The tail collides with a reserved leaf (`infer`, `stream`, `ready`, ...), or the capability flag `custom_routes` is not declared — unadvertised capabilities are rejected at the door. |
| `server_proxy.infer: a route handler must not infer its own model version` | Self-inference deadlock guard; call the backend method directly. |
| `server_proxy.* requires the core's loopback address` | The worker was launched without `--server-http` (outside the core's launcher) — proxy operations are unavailable. |
| Streaming works for one chunk then 504s | The generator yields slower than the chunk-idle timeout (`server.decoupled_idle_timeout_secs`, default 300s) or the client deadline — check `ctx.deadline_remaining_ms()` per chunk. |
| Batch responses fail as one 500 | `unbatch` returned a different length than the batch, or `BatchOps::stack` hit a shape mismatch — the error is batch-level by design. |
| Edits to the binary/config not picked up | The release build is stale (`cargo build --release` again) or `hot_reload_patterns` does not match `config.yaml`; editing source alone never changes the deployed executable — rebuild and redeploy the binary (`make build` in the generated project) so `backend_executable` points at the new file. |
| Old behavior after a server upgrade | Stale editable `.so`/`target` artifacts — `uv sync` / `maturin develop` and rebuild the worker. |

## Complete example

A complete, buildable echo-style backend with custom config, a metric, a
custom route, and batch support — distilled from the generated template and
the reference `echo-worker` (`crates/worker-runtime/src/bin/echo-worker.rs`):

`Cargo.toml` — the example is written for a source checkout (the current 0.9
RC is not on crates.io), with the project created as `adder/` at the
repository root so the relative `path` resolves; once a matching release is
published, `lite-server-worker = { version = "0.9", features = [...] }`
replaces the path dependency:

```toml
# Standalone workspace, mirroring examples/29_rust_worker: the project is not
# a member of the lite-server workspace.
[workspace]

[package]
name = "adder"
version = "0.1.0"
edition = "2021"

[dependencies]
lite-server-worker = { path = "../facades/lite-server-worker" }
serde_json = "1"
```

`src/main.rs`:

```rust
use lite_server_worker::prelude::*;
use lite_server_worker::Method;

#[derive(Default)]
struct Adder {
    offset: i64,
    requests: Option<MetricId>,
}

impl Backend for Adder {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = Vec<serde_json::Value>;
    type BatchedOutput = Vec<serde_json::Value>;

    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        custom_routes: true,
        custom_metrics: true,
        protocols: ProtocolCapabilities {
            native: true,
            kserve: false,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
        self.offset = ctx.config.get("offset").and_then(|v| v.as_i64()).unwrap_or(0);
        self.requests = Some(ctx.metrics.register_metric("adder_requests", MetricKind::Counter));
        tracing::info!(offset = self.offset, device = %ctx.device, "adder ready");
        Ok(())
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value.into()),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map(StageOutcome::Value)
                .map_err(|e| BackendError::bad_request(format!("payload must be JSON: {e}"))),
            InboundPayload::TritonBinary { head, .. } => Ok(head.into()),
        }
    }

    async fn predict(&self, input: Self::Input, ctx: &RequestContext) -> Result<StageOutcome<Self::Output>, BackendError> {
        if let Some(id) = self.requests {
            ctx.metrics.report_metric(id, 1.0);
        }
        let value = input["value"].as_i64().unwrap_or(0);
        Ok(StageOutcome::Value(serde_json::json!({ "result": value + self.offset })))
    }

    async fn encode_response(&self, output: Self::Output, _ctx: &RequestContext) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|e| BackendError::internal(e.to_string()))
    }

    async fn batch(&self, inputs: Vec<Self::Input>, _ctx: &BatchContext<'_>) -> Result<Self::BatchedInput, BackendError> {
        Vec::stack(inputs)
    }

    async fn predict_batch(&self, input: Self::BatchedInput, ctx: &BatchContext<'_>) -> Result<Self::BatchedOutput, BackendError> {
        let mut outputs = Vec::with_capacity(input.len());
        for (index, item) in input.into_iter().enumerate() {
            let item_ctx = ctx.requests.get(index).or_else(|| ctx.requests.first())
                .ok_or_else(|| BackendError::internal("batch context is empty"))?;
            // A declared predict_batch cannot express an early response; fail
            // loudly instead of silently dropping it.
            match self.predict(item, item_ctx).await? {
                StageOutcome::Value(output) => outputs.push(output),
                StageOutcome::Early(_) => {
                    return Err(BackendError::internal("early return is not supported by predict_batch"));
                }
            }
        }
        Ok(outputs)
    }

    async fn unbatch(&self, output: Self::BatchedOutput, _ctx: &BatchContext<'_>) -> Result<Vec<Self::Output>, BackendError> {
        output.unbatch()
    }

    fn routes(&self) -> Vec<RouteDef> {
        vec![RouteDef { method: Method::Get, path: "/adder/info" }]
    }

    async fn handle_route(&self, request: RouteRequest, _ctx: &RouteContext) -> Result<RouteResponse, BackendError> {
        match (request.method, request.path.as_str()) {
            (Method::Get, "/adder/info") => {
                let body = serde_json::json!({ "offset": self.offset });
                let response = WorkerResponse::json(&body).map_err(|e| BackendError::internal(e.to_string()))?;
                Ok(RouteResponse::Unary(response))
            }
            _ => Err(BackendError::not_found(format!("no such route: {}", request.path))),
        }
    }
}

fn main() -> Result<(), WorkerError> {
    WorkerBuilder::new(Adder::default()).run()
}
```

`model_repo/adder/1/config.yaml`:

```yaml
backend: rust
backend_executable: bin/adder
max_batch_size: 4
batch_timeout: 0.01
offset: 100
```

`server.yaml` (same minimal shape as
[examples/29_rust_worker/server.yaml](../examples/29_rust_worker/server.yaml)):

```yaml
server:
  http_port: 8000

model_repository:
  path: ./model_repo

orchestration:
  control_mode: explicit
  load_models:
    - adder
```

Build and serve (from the `adder/` project directory, with the lite-server
CLI available):

```bash
cargo build --release
mkdir -p model_repo/adder/1/bin
cp target/release/adder model_repo/adder/1/bin/
lite-server serve --config server.yaml
# {"result": 121}
curl -s -X POST http://localhost:8000/v2/models/adder/infer \
  -H 'Content-Type: application/json' -d '{"value": 21}'
# {"offset": 100}
curl -s http://localhost:8000/v2/models/adder/adder/info
```

## See also

- [Model Authoring](model-authoring.md) — the Python `LitAPI` counterpart.
- [Worker Parity Matrix](worker-parity.md) — every capability and its test tier.
- [Protocol](protocol.md) — the KServe/Triton wire surface.
- [Configuration](configuration.md) — `backend:` / `backend_executable` /
  `backend_manifest` and the full version config reference.
