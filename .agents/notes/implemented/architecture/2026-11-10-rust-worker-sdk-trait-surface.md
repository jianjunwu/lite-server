# Agent Note: Rust worker SDK trait surface

Status: implemented

## Problem

The 0.9.0 decision requires the Rust worker to match the Python worker's method
and functionality surface, but the [worker backend
contract](2026-11-10-pluggable-worker-backend-contract.md) only names the
surface. Without a concrete SDK definition, W7 and W13-W19 will implement
incompatible shapes, the parity suite cannot be written, and the capability
declaration can drift from what the backend actually does.

Python's surface is dynamic: methods are optional (`hasattr` / override checks),
inputs and outputs are `Any`, callbacks are arbitrary objects, routes are
decorated functions, and streaming is a generator. Rust needs compile-time
types, explicit associated types, object-safe dynamic edges for callbacks and
sessions, and a single capability declaration. The hard parts are:

- a trait that is ergonomic for a core model but still exposes batching,
  streaming, bidi, decoupled, continuous batching, routes, callbacks, metrics,
  and reload;
- a typed input/output contract that does not collapse into `serde_json::Value`
  for every model;
- object-safe callbacks and bidi sessions without making the hot `predict` path
  dynamically dispatched;
- a capability declaration that cannot silently lie.

## Decision

### Crate placement

- `lite-server-worker-protocol` owns the wire types, the serializable
  `CapabilitySet`, version constants, and handshake DTOs.
- `lite-server-worker` owns the runtime and SDK: `Backend`, contexts, senders,
  errors, callbacks, routes, metrics, and `WorkerBuilder`.
- `testkit` owns the scripted backend, fake core, fixtures, and
  parity harness used by the [worker parity contract
  suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md).
- The core imports/re-exports `CapabilitySet` from the worker-protocol crate as
  its domain projection. There is one capability schema, not a worker copy and a
  core copy.

### Design rules

1. One `Backend` trait with default methods. The runtime is generic over
   `B: Backend`, so the hot path is monomorphized; the trait is not object-safe
   and does not need to be.
2. Four associated types: `Input`, `Output`, `BatchedInput`, `BatchedOutput`.
   A backend that does not support batching sets the batched types to `()`.
3. `const CAPABILITIES: CapabilitySet` is authoritative. The runtime validates
   it against config and advertises it in the handshake. Contract tests prove it
   matches behavior; Rust cannot reflect over method implementations, so the
   const plus the suite is the guard.
4. Native async for `Backend` methods: `impl Future<Output = ...> + Send`
   return types with `async fn` implementations (spike-verified on the pinned
   toolchain). `Callback<B>` and `BidiSession<O>` use `#[async_trait]` because
   they are heterogeneous, dynamically dispatched chains/sessions.
5. Contexts are typed, borrowed values. No task-local or ambient request state;
   no transport types (`axum`, `tonic`) in the SDK. Mutation happens only
   through explicit `&mut` callback contexts or senders.
6. Regular streaming and route streams return a `BoxStream`; decoupled and bidi
   use senders because the model controls the stream lifetime. The runtime
   applies `encode_response` to every yielded `Output`.
7. `WorkerBuilder<B>` is the composition root for the worker process: it owns
   the backend, the callback chain, the config, and the handshake.

### Backend trait

```rust
pub trait Backend: Send + Sync + 'static {
    type Input: Send + 'static;
    type Output: Send + 'static;
    type BatchedInput: Send + 'static;  // () when batching is unsupported
    type BatchedOutput: Send + 'static; // () when batching is unsupported

    const CAPABILITIES: CapabilitySet;

    // Lifecycle
    async fn setup(&mut self, ctx: &mut SetupContext) -> Result<(), BackendError> { Ok(()) }
    async fn teardown(&mut self, ctx: &mut TeardownContext) -> Result<(), BackendError> { Ok(()) }

    // Core pipeline
    async fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError>;
    async fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError>;
    async fn encode_response(
        &self,
        output: Self::Output,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError>;

    // Batching
    async fn batch(
        &self,
        inputs: Vec<Self::Input>,
        ctx: &BatchContext,
    ) -> Result<Self::BatchedInput, BackendError> { Err(BackendError::unsupported("batch")) }
    async fn predict_batch(
        &self,
        input: Self::BatchedInput,
        ctx: &BatchContext,
    ) -> Result<Self::BatchedOutput, BackendError> { Err(BackendError::unsupported("predict_batch")) }
    async fn unbatch(
        &self,
        output: Self::BatchedOutput,
        ctx: &BatchContext,
    ) -> Result<Vec<Self::Output>, BackendError> { Err(BackendError::unsupported("unbatch")) }

    // Regular streaming (chunks are encoded through encode_response)
    fn stream<'a>(
        &'a self,
        input: Self::Input,
        ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        Box::pin(stream::once(async { Err(BackendError::unsupported("stream")) }))
    }

    // Decoupled 1:N streaming (model keeps the sender)
    async fn predict_decoupled(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
        sender: DecoupledSender<Self::Output>,
    ) -> Result<(), BackendError> { Err(BackendError::unsupported("predict_decoupled")) }

    // Bidi streaming (one session per connection)
    fn bidi(
        &self,
        ctx: &RequestContext,
    ) -> Result<Box<dyn BidiSession<Self::Output>>, BackendError> {
        Err(BackendError::unsupported("bidi"))
    }

    // Continuous batching
    async fn prefill(
        &mut self,
        seq: SequenceId,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<(), BackendError> { Err(BackendError::unsupported("prefill")) }
    async fn step(
        &mut self,
        active: &mut [ActiveSequence<Self::Input>],
        ctx: &RequestContext,
    ) -> Result<Vec<Self::Output>, BackendError> { Err(BackendError::unsupported("step")) }
    fn has_finished(
        &self,
        seq: &SequenceId,
        token: Option<&Bytes>,
        generated: &[Bytes],
        ctx: &RequestContext,
    ) -> bool { true }

    // Custom routes
    fn routes(&self) -> Vec<RouteSpec> { Vec::new() }
    async fn handle_route(
        &self,
        request: RouteRequest,
        ctx: &RouteContext,
    ) -> Result<RouteResponse, BackendError> { Err(BackendError::unsupported("route")) }

    // Hot reload
    async fn on_file_changed(
        &mut self,
        changed: &[PathBuf],
        ctx: &ChangeContext,
    ) -> Result<ChangeOutcome, BackendError> {
        Ok(ChangeOutcome::RestartRequired)
    }
}
```

**Update (0.9.0):** the decisions below stand, but the authoring surface was
renamed to the Python identifiers by the [worker authoring name
parity](2026-12-07-worker-authoring-name-parity.md)
change. The snippets in this note record the 0.9 spelling; read them with
these substitutions: `Backend::stream` → `stream_predict`; `Backend::bidi` →
`bidi_stream`; `BidiSession` → `BidiStreamHandler`; `DecoupledSender` →
`ResponseSender` (now with `closed()`); `ActiveSequence` → `CBSequence` with
`uid`/`output`; `RouteSpec` → `RouteDef`; `on_file_changed(changed)` →
`(changed_files)`; `Callback::on_error` now takes `(ctx, error)` and returns
`Result<Option<WorkerResponse>, BackendError>` (`map_error` is gone);
`MetricsHandle::register`/`report`/`report_accelerator` →
`register_metric`/`report_metric`/`report_accelerator_metrics`; the flat
`ServerProxy` methods → `registry()`/`metrics()`/`inference()` views;
`ctx.config` is the parsed YAML with launch metadata on `ctx.worker` and
`ctx.device` on the setup context. See [migration
M25](../../../../docs/migration.md).

`BatchedInput`/`BatchedOutput` are `()` when the capability is off. A
vocabulary type may be used instead (for example
`type Input = Batch<Text>`), but the trait does not impose a wrapper.

### Contexts and data types

| Type | Contents |
|---|---|
| `WorkerConfig` | model name/version, device, config path, continuous-batching flag, server HTTP base, log level |
| `SetupContext` | `&WorkerConfig`, device, `&MetricsHandle`, logger, cancellation token |
| `RequestContext` | `RequestMeta`, deadline, cancellation token, `&MetricsHandle`, `ServerProxy`, logger, route/path/query/headers |
| `BatchContext` | per-item `RequestContext`s, `&MetricsHandle` |
| `RouteContext` | `RequestMeta`, path params, query, headers, `ServerProxy`, metrics, logger |
| `ChangeContext` | changed paths, `&MetricsHandle`, logger |
| `TeardownContext` | `&WorkerConfig`, metrics, logger |

```rust
pub enum InboundPayload {
    Json(serde_json::Value),
    Raw { bytes: Bytes, content_type: String },
    TritonBinary { head: serde_json::Value, inputs: BTreeMap<String, Bytes> },
}

pub struct InboundRequest {
    pub payload: InboundPayload,
    pub meta: RequestMeta,
}

pub struct WorkerResponse {
    pub data: Bytes,
    pub status_code: u16,
    pub headers: Headers,
    pub media_type: Option<String>,
}

pub struct BackendError {
    pub status_code: Option<u16>,
    pub code: &'static str,
    pub message: String,
    pub headers: Headers,
    pub retryable: bool,
}
```

`BackendError` constructors: `invalid_request`, `not_found`, `unavailable`,
`internal`, `unsupported`, `model_error(status, code, message, headers)`.
`unsupported` maps to `501` (gRPC `UNIMPLEMENTED`) at the protocol edge.
`RequestMeta` is the worker-protocol projection (request id, model, version,
headers, deadline, sequence id, traceparent, priority). `Headers` is an
SDK-owned ordered string map and `Method` is an SDK enum; the worker SDK does
not depend on `http` or `axum`.

### Callbacks

Callbacks are not methods on `LitAPI`; they are a chain in the builder. They
are typed over `B` so data hooks can mutate `B::Input`/`B::Output` without
`Any` downcasts.

```rust
#[async_trait]
pub trait Callback<B: Backend>: Send + Sync {
    async fn before_decode_request(
        &self, request: &mut InboundRequest, ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> { Ok(CallbackFlow::Continue) }
    async fn after_decode_request(
        &self, input: &mut B::Input, ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> { Ok(CallbackFlow::Continue) }
    async fn after_predict(
        &self, output: &mut B::Output, ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> { Ok(CallbackFlow::Continue) }
    async fn after_encode_response(
        &self, response: &mut WorkerResponse, ctx: &RequestContext,
    ) -> Result<(), BackendError> { Ok(()) }
    async fn after_batch(
        &self, ctxs: &mut [RequestContext], batched: &mut B::BatchedInput,
    ) -> Result<(), BackendError> { Ok(()) }
    async fn after_unbatch(
        &self, ctxs: &mut [RequestContext], outputs: &mut [B::Output],
    ) -> Result<(), BackendError> { Ok(()) }
    async fn on_error(&self, ctx: &RequestContext, error: &BackendError) {}
    async fn on_stream_close(&self, ctx: &RequestContext, reason: StreamCloseReason) {}
    async fn before_setup(&self, config: &WorkerConfig, device: &str) {}
    async fn after_setup(&self, backend: &B, ctx: &SetupContext) {}
    async fn before_teardown(&self, backend: &B) {}
    async fn after_teardown(&self, backend: &B) {}
}

pub enum CallbackFlow { Continue, Respond(WorkerResponse) }
```

Semantics:

- Data hooks run in registration order. `Respond` short-circuits and returns
  the response; `Err` rejects the request with the given `BackendError`.
- `after_batch`/`after_unbatch` receive the per-item contexts in original order.
- `on_error` and lifecycle hooks are exception-isolated: failures are logged and
  never mask the original error or stop setup/teardown.
- `on_stream_close` receives the terminal reason (`done`, `cancel`, `deadline`,
  `idle`, `error`, `worker_eof`) and is not called for a stream that never
  opened.

### Routes

```rust
pub struct RouteSpec { pub method: Method, pub path: &'static str }
pub struct RouteRequest {
    pub method: Method,
    pub path: String,
    pub path_params: BTreeMap<String, String>,
    pub query: BTreeMap<String, String>,
    pub headers: Headers,
    pub body: Bytes,
    pub meta: RequestMeta,
}
pub enum RouteResponse {
    Unary(WorkerResponse),
    Stream(BoxStream<'static, Result<WorkerResponse, BackendError>>),
}
```

`Backend::routes()` is called after setup and sent in the handshake.
`handle_route` receives `RouteContext`, which exposes `ServerProxy`:

```rust
impl ServerProxy {
    async fn infer(&self, model: &str, version: Option<&str>, body: Bytes) -> Result<WorkerResponse, BackendError>;
    async fn list_models(&self) -> Result<Vec<ModelInfo>, BackendError>;
    async fn get_model(&self, model: &str) -> Result<ModelInfo, BackendError>;
}
```

`ServerProxy` is a loopback HTTP client over the core's `--server-http` base;
it never imports core types. Streaming routes return an owned `BoxStream` of
already-encoded `WorkerResponse`s; the runtime adds `StreamStart`, chunks,
errors, and the terminal frame.

### Metrics

`MetricsHandle` is available in setup, request, batch, route, change, and
teardown contexts:

```rust
impl MetricsHandle {
    fn register(&self, name: &str, kind: MetricKind) -> MetricId;
    fn report(&self, id: MetricId, value: f64);
    fn flush(&self);
    fn report_tokens(&self, count: u64);
    fn report_accelerator(&self, reading: AcceleratorReading);
}
```

Metric specs registered during `setup` are sent in the handshake and become the
worker's declared custom metrics. The handle is cloneable and Send/Sync; the
runtime owns the flush/piggyback channel. There is no global metric registry in
the SDK.

### Senders and streams

```rust
pub struct DecoupledSender<O> { /* ... */ }
impl<O> DecoupledSender<O> {
    async fn send(&self, output: O) -> Result<(), BackendError>;
    async fn close(&self) -> Result<(), BackendError>;
    fn cancel(&self);
    fn is_cancelled(&self) -> bool;
}

#[async_trait]
pub trait BidiSession<O: Send + 'static>: Send {
    async fn on_open(&mut self, initial: BidiOpen, out: &BidiSender<O>) -> Result<(), BackendError> { Ok(()) }
    async fn on_chunk(&mut self, chunk: BidiChunk, out: &BidiSender<O>) -> Result<(), BackendError>;
    async fn on_close(&mut self, out: &BidiSender<O>) -> Result<(), BackendError> { Ok(()) }
}

impl<O> BidiSender<O> {
    async fn send(&self, output: O) -> Result<(), BackendError>;
    async fn close(&self) -> Result<(), BackendError>;
    async fn error(&self, error: BackendError) -> Result<(), BackendError>;
}
```

The runtime applies `encode_response` to every sent `Output` and writes the
corresponding worker-protocol frame. Backpressure is the sender's `send().await`;
a cancelled stream makes `send` fail with a cancelled error. Regular streaming
returns `BoxStream` and uses the same encoding path.

### WorkerBuilder and capability validation

```rust
WorkerBuilder::new(MyBackend::default())
    .callbacks(vec![Arc::new(AuditCallback), Arc::new(ValidationCallback)])
    .run()?;
```

The builder:

1. calls `setup`, collecting metric specs;
2. reads `B::CAPABILITIES` and `B::routes()`;
3. validates capabilities against config (for example, `continuous_batching`
   requires the continuous-batching flag; custom routes require the routes
   flag);
4. emits the v2 handshake with capabilities, metadata, metric specs, and routes;
5. starts the ZMQ receive loop and dispatches frames;
6. on unload/respawn, calls `teardown` and exits cleanly.

A capability advertised without implementation is a contract-test failure. A
capability required by config but not advertised fails the load with an
actionable error, never a request-time surprise.

### Python method mapping

| Python surface | Rust surface | Capability |
|---|---|---|
| `setup(device)` | `Backend::setup` | — |
| `decode_request` | `Backend::decode_request` | `UNARY` |
| `predict` | `Backend::predict` | `UNARY` |
| `encode_response` | `Backend::encode_response` | `UNARY` / streaming |
| `batch` / `unbatch` | `Backend::batch` / `unbatch` | `BATCH` |
| batched `predict` | `Backend::predict_batch` | `BATCH` |
| `stream_predict` | `Backend::stream_predict` | `STREAM` |
| `bidi_stream` + handler | `Backend::bidi_stream` + `BidiStreamHandler` | `BIDI` |
| `predict_decoupled` + sender | `Backend::predict_decoupled` + `ResponseSender` | `DECOUPLED` |
| `prefill` / `step` / `has_finished` | same names | `CONTINUOUS_BATCHING` |
| `@route` handler | `Backend::routes` + `handle_route` | `CUSTOM_ROUTES` |
| data callbacks | `Callback<B>` chain | `CALLBACKS` |
| lifecycle callbacks | `Callback<B>` lifecycle methods | `CALLBACKS` |
| `on_error` / `on_stream_close` | `Callback<B>` methods | `CALLBACKS` |
| `register_metric` / `report_metric` / `flush_metrics` | `MetricsHandle::register_metric` / `report_metric` | `CUSTOM_METRICS` |
| `report_accelerator_metrics` | `MetricsHandle::report_accelerator_metrics` | `ACCELERATOR_METRICS` |
| `ctx.server` | `ServerProxy::{registry, metrics, inference}` | `CUSTOM_ROUTES` / route context |
| `Response` / `HTTPException` | `WorkerResponse` / `BackendError` | — |
| async methods | native async | — |
| `on_file_changed` | `Backend::on_file_changed` | `FILE_CHANGED` |
| `logger` | `tracing` logger in context | — |

`analyze`/AST tooling is not a worker method. Loading arbitrary Python callback
or route code at runtime is not supported; Rust callbacks/routes are compiled
and registered at startup. Same-`model.py` compatibility is not a goal.

### Spike findings (2026-11-10)

A standalone spike implemented this surface with an echo
backend, object-safety probes, and the `unary_json` fixture at C1/C2. It
resolved the async spelling and exposed four follow-ups:

- `Backend` must be `Send + Sync + 'static`; `Send` alone cannot move a shared
  `Arc<B>` into a spawned request task. The trait definition above reflects
  this.
- `impl Future + Send` with `async fn` implementations compiles on the pinned
  toolchain and keeps the hot path unboxed; `#[async_trait]` is only needed at
  the dynamic edges.
- `CAPABILITIES` being a const means scripted capability variants are types
  (marker types in the testkit), not instance flags.
- `stream` borrowing `&self` conflicts with `&mut self` continuous batching;
  W13/W14 must choose between a `'static` stream, interior mutability, or
  declaring `STREAM` and `CONTINUOUS_BATCHING` mutually exclusive.

## Alternatives considered

**One trait per capability with a runtime capability registry.** Rejected:
Rust has no reflection over implemented traits, so the runtime would need a
manual bundle/registration layer; the resulting boilerplate and type erasure are
worse than one trait with default methods. The capability const plus contract
suite is the explicit guard.

**A single `serde_json::Value` input/output trait.** Rejected: it loses the
model's types, pushes parsing errors to runtime, and makes `predict` signatures
opaque. The associated-type surface keeps compile-time safety while
`InboundPayload` covers the wire boundary.

**A `Batch<T>` wrapper with only `Input`/`Output`.** Rejected: it hides the
single/batched distinction inside a user type and makes the pipeline harder to
read. Explicit `BatchedInput`/`BatchedOutput` map one-to-one to Python's
`batch`/`unbatch` and allow `()` when unused.

**`async_trait` for every method, including `predict`/`encode_response`.**
Rejected for the hot path: one boxed future per call is avoidable. W7 uses
native async/`impl Future + Send` for `Backend`, and `#[async_trait]` only for
heterogeneous dynamic edges (`Callback`, `BidiSession`).

**`Arc<dyn Backend>` / object-safe backend.** Rejected: associated types make an
object-safe `Backend` awkward, and the runtime is generic anyway. Object safety
is required only for callbacks and bidi sessions.

**`Any` + downcast contexts (Python-style).** Rejected: it defers type errors to
runtime and undermines the point of a typed SDK. Typed `Callback<B>` gives the
same mutation ability without downcasts.

**A separate Rust API that does not mirror Python.** Rejected by the 0.9.0
parity decision; the mapping table is the contract.

**A procedural macro that infers capabilities from implemented methods.**
Rejected: Rust cannot reliably detect which provided methods were overridden;
the macro would be brittle and the capability truth would still need tests.

## Verification

- `Backend` compiles on the pinned toolchain with default methods and an
  `echo` backend implementing the core pipeline.
- The W7 spike compiles the full surface, proves the dynamic
  edges object-safe, and passes `unary_json` at C1/C2; its findings are folded
  into this note.
- Every Python method/feature in the mapping table has a Rust method or context
  equivalent; no row is left as "TBD".
- A backend can set batched types to `()` and still compile; an unsupported
  capability returns a typed `BackendError::unsupported`, mapped to `501`.
- `CAPABILITIES` is validated against config and sent in the handshake; a
  mismatch fails load with an actionable error.
- `Callback<B>` and `BidiSession<O>` are object-safe; `Backend` remains generic
  and monomorphized.
- `WorkerBuilder` is the only composition root for callbacks, config,
  capabilities, and the handshake.
- The SDK exposes no `axum`/`tonic`/ZMQ/core-registry types.
- The [worker parity contract suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md)
  consumes this surface and covers every capability.
- Documentation includes a reference backend, a reference callback, a reference
  route, and the mapping table.

## Consequences

- **Trait size and ergonomics.** A full-surface trait is large. Mitigation:
  grouped default methods, a reference backend, and examples; split a group into
  a capability trait only if the default-method ergonomics prove untenable.
- **Associated-type boilerplate.** Unused batching types still need `()`.
  Mitigation: document the minimum implementation and provide a template.
- **Send/async spelling (resolved by the spike).** `impl Future + Send` return
  types with `async fn` implementations compile and spawn; `Backend` also needs
  `Sync`. The remaining risk is an implementor writing a non-`Send` async body,
  which the compiler rejects against the signature.
- **Capability const drift.** A backend can advertise a capability it does not
  implement. Mitigation: contract tests call every advertised capability and
  every `unsupported` path; W20 is the release gate.
- **Callback semantics drift.** Registration order, early return, error
  isolation, and streaming-close behavior are easy to get subtly wrong.
  Mitigation: one chain implementation in the runtime and parity fixtures.
- **Senders and backpressure.** Decoupled/bidi senders must respect
  cancellation, idle timeout, and backpressure. Mitigation: the runtime owns the
  bounded channel; `send().await` blocks, `cancel()` fails pending sends.
- **Streaming borrows vs continuous batching.** `stream` borrows `&self` for
  the stream's lifetime, so `&mut self` `prefill`/`step` cannot run
  concurrently. Mitigation: choose a `'static` stream, interior mutability, or
  mutually exclusive capabilities before W13/W14.
- **Type-erasure between Python and Rust.** Python's `Any` and Rust's
  associated types can produce different observable behavior (dict vs struct,
  None vs Option). Mitigation: fixtures assert wire output, not internal types.
- **API churn before 0.9.0.** The SDK is new and may change while W13-W19 land.
  Mitigation: freeze the trait surface before the parity slices; additive
  methods only after W20 starts.
