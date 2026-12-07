# Agent Note: Rust/Python worker authoring name and error parity

Status: implemented

## Problem

Rust and Python workers implement the same inference contract, but their
authoring surfaces name the same concepts differently, import them from
different shapes, and disagree at the wire on errors. The current state is not
cosmetic:

- A Rust `BackendError::not_found` reaches the client as status 404 with
  `error_type = "invalid_request_error"`, while Python's `NotFoundError` emits
  `not_found_error`. On a streaming path the core maps the type to gRPC and
  returns `INVALID_ARGUMENT` instead of `NOT_FOUND`.
- `BackendError::unavailable` emits `server_error`, so a stream classifies as
  gRPC `INTERNAL` instead of `UNAVAILABLE`.
- `BackendError::unsupported` emits `not_implemented_error`, which is not in the
  core's type table and therefore also falls through to `INTERNAL`; Python's
  equivalent path emits `not_implemented` and maps to `FAILED_PRECONDITION`.
- Python exposes 401 and 403 exception classes; Rust has no counterpart.
- The Rust authoring surface has grown names that differ from the Python
  contract for the same capability: `stream` vs `stream_predict`, `bidi` vs
  `bidi_stream`, `DecoupledSender` vs `ResponseSender`, `BidiSession` vs
  `BidiStreamHandler`, `ActiveSequence` vs `CBSequence`, and metric methods that
  drop the `_metric` suffix.

The import and module shape has drifted too, which is the part that decides
whether one developer can carry a single mental model between the two surfaces:

- Python authors import from the top level (`from lite_server import LitAPI,
  Callback, RequestContext, CBSequence`) and from Python-named modules
  (`lite_server.api`, `lite_server.callbacks`, `lite_server.context`,
  `lite_server.exceptions`, `lite_server.response`, `lite_server.route`,
  `lite_server.server_proxy`, `lite_server.chat`).
- The Rust facade exposes `context`, `chat`, `kserve`, `metrics`, `routes`,
  `scrape`, `sender`, `wire`, `error`, and `backend`. A Python developer looking
  for `api`, `callbacks`, `exceptions`, `response`, `route`, or `server_proxy`
  finds none of them; `routes` and `callback` use the opposite pluralization.
- Python's exception classes are not exported from `lite_server` at all. They
  only leak through `lite_server.api`, which is not where a model author would
  look; `lite_server.exceptions` is the documented module. `ResponseSender` is
  likewise not in `lite_server.__all__`.
- The Rust module `routes.rs` contains both route declarations and the
  loopback `ServerProxy`, while Python keeps `route.py` and `server_proxy.py`
  separate. There is no Rust `api` module, while Python's `api.py` is the home
  of `LitAPI`, `BidiStreamHandler`, and `ResponseSender`.
- Python `ctx.mode` is a string (`"unary"`, `"stream"`, `"bidi"`,
  `"decoupled"`, `"batch"`, `"cb"`, and `None` for routes). Rust
  `RequestMode` has no string projection, so a Rust callback cannot compare
  against the same vocabulary.
- Python `Headers` exposes `getlist`; Rust exposes `get_all` and `iter`.
- Python route declarations are `RouteDef`; Rust calls the same concept
  `RouteSpec`.
- Python `self.config` is the parsed model YAML; Rust nests it at
  `ctx.config.settings`. Python `before_setup(config, device)` receives the YAML
  mapping and the device; Rust passes the launch `WorkerConfig` and puts the
  device inside it.
- Python authors log through `self.logger`; Rust authors need a separate
  `tracing` dependency because the facade does not re-export the one the runtime
  already installs.

The [worker parity contract suite](../testing/2026-11-10-worker-parity-contract-suite.md)
records name mappings in `worker-parity.toml`, but it does not enforce that the
mappings stay faithful, and it has no error-class table. The Rust worker SDK
trait surface note
([trait surface](2026-11-10-rust-worker-sdk-trait-surface.md))
documents several of the current divergences as intentional; those decisions
predate the wire-level error findings above.

PyTorch/libtorch show the shape of a durable answer. Operator names, parameter
order, defaults, and method-vs-free-function form are generated from one schema
(`native_functions.yaml` via `torchgen`), so the C++ and Python APIs cannot name
the same op differently. Exceptions are handled by a second, explicit mechanism:
`torch/csrc/Exceptions.h` maps C++ classes onto Python classes (`c10::Error` →
`RuntimeError`, `c10::IndexError` → `IndexError`, `PyTorchError` → its
`python_type()`), so the semantic class is preserved while the surface name
follows the host language. The C++ entry point `<torch/torch.h>` aggregates the
authoring surface the way Python's top-level package does.

lite-server has a different boundary: the two workers are separate processes and
the only shared vocabulary is the protobuf error frame. There is no in-process
translation layer. That makes the wire error table itself the shared schema; it
must be identical on both sides and checked in one place.

## Outcome

Shipped in 0.9.0: the shared error table (`tests/parity/error-mapping.json`,
validated by the parity gate, a Rust unit test, a Python test, and the C4
`error_matrix` fixture); the Python-name renames (`stream_predict`,
`bidi_stream`/`BidiStreamHandler`, `ResponseSender`, `CBSequence` with
`uid`/`output`, `RouteDef`, `WorkerResponse.content`, `Headers::getlist`,
`*_metric`/`*_metric(s)`, `chat_capabilities`); the unified `on_error`
override (map_error deleted); the `ctx.config` / `ctx.worker` / `ctx.device`
split; the Python-shaped facade modules and curated `prelude`; the grouped
`ServerProxy`; the corrected 404/503/501 wire error types with
`detail()`/`with_error_type()`; and the Python top-level exception and
`ResponseSender` exports. The change is folded into 0.9.0 (still -rc0) because
the Rust authoring surface has no adoption yet, so no deprecation window is
provided. Migration entry M25 records the old → new mapping.

## Decision

### Naming authority

Python is the canonical name source for every concept the two workers share:

- Python is the documented authoring contract
  ([model authoring](../../../../docs/model-authoring.md)) and the older,
  more widely used surface.
- The wire `error_type` strings already match Python's exception table and the
  core's `ErrorMapping`, so aligning Rust to Python does not move the wire
  contract's origin.
- Rust may keep a different name only where the host language cannot express
  the Python shape; every such case is recorded as a parity exception in
  `worker-parity.toml`, the same way libtorch records language-specific
  exception classes rather than forcing C++ names into Python.

Three rules follow:

1. A shared concept uses the Python identifier in Rust: method names, type
   names, field names, parameter names, and module names.
2. A wire field or `error_type` string is never renamed to fit a Rust idiom;
   Rust adapts its constructors and accessors to the table.
3. The public facade has one documented import path per concept. Python itself
   exposes both a top-level name and a module member (`lite_server.LitAPI` and
   `lite_server.api.LitAPI`), so the Rust facade may do the same; the module
   layout underneath the facade is free to differ.

### Authoring surface renames

| Concept | Python (canonical) | Rust today | Rust after |
|---|---|---|---|
| Unary pipeline | `decode_request` / `predict` / `encode_response` | same | same |
| Batching | `batch` / `predict` / `unbatch` | `batch` / `predict_batch` / `unbatch` | same (documented exception) |
| Regular stream | `stream_predict` | `Backend::stream` | `Backend::stream_predict` |
| Bidi factory | `bidi_stream` → `BidiStreamHandler` | `Backend::bidi` → `BidiSession` | `Backend::bidi_stream` → `BidiStreamHandler` |
| Decoupled | `predict_decoupled` + `ResponseSender` | same + `DecoupledSender` | same + `ResponseSender` |
| Continuous batching | `prefill` / `step` / `has_finished` | same | same |
| CB encode | `encode_response(output)` | `encode_sequence(tokens, ctx)` | same (documented exception) |
| CB sequence type | `CBSequence` | `ActiveSequence` | `CBSequence` |
| CB sequence id | `uid` | `id: SequenceId` | `uid: SequenceId` |
| CB generated tokens | `output` | `generated: Vec<Bytes>` | `output: Vec<Bytes>` |
| Error override hook | `on_error(ctx, exc) -> Response \| None` | `on_error()` + `map_error()` | `on_error(ctx, error) -> Option<WorkerResponse>` |
| Custom metrics | `register_metric` / `report_metric` / `report_accelerator_metrics` | `register` / `report` / `report_accelerator` | same names as Python |
| Response body | `Response.content` | `WorkerResponse.data` | `WorkerResponse.content` |
| File-change argument | `changed_files` | `changed` | `changed_files` |
| Bidi open argument | `initial_data` | `initial` | `initial_data` |
| Bidi sender argument | (handler returns output) | `out` | `sender` |
| CB step argument | `active_sequences` | `active` | `active_sequences` |
| CB finish argument | `generated_sequence` | `generated` | `generated_sequence` |
| Route declaration | `RouteDef` | `RouteSpec` | `RouteDef` (field shape still differs) |
| OpenAI capability declaration | `CHAT_CAPABILITIES` | `ChatBackend::capabilities()` | `ChatBackend::chat_capabilities()` |
| Mode vocabulary | `ctx.mode` strings | `RequestMode` enum only | enum + `as_str() -> Option<&'static str>` |
| Header list lookup | `Headers.getlist()` | `Headers::get_all()` | `Headers::getlist()` |

`Backend::stream_predict` keeps the generator/pull shape of Python's
`stream_predict`; `Backend::bidi_stream` keeps Python's factory shape and
returns the renamed handler. The decoupled sender remains a Rust-side push
handle because Python's decoupled path also writes through `ResponseSender`;
the bidi handler's return-a-chunk shape is a structural difference recorded
below.

`RequestMode::as_str()` returns exactly the Python strings for the five
pipeline modes and `None` for `Route`, because Python leaves `ctx.mode` unset on
`@route` contexts. `StreamCloseReason::as_str()` maps `Done` to `"done"`,
`Cancel` to `"cancel"`, and `Error`/`Deadline`/`Idle`/`WorkerEof` to `"error"`:
Python collapses the server-side reasons into its three-element vocabulary. The
richer Rust enum is kept because Rust callbacks can act on it; the string
mapping is the parity surface.

### Module and import parity

The Python authoring layout is the module map. The Rust facade mirrors it, and
the internal crates keep their own module names because they are
`publish = false`:

| Python import | Rust import after this change |
|---|---|
| `from lite_server import LitAPI, BidiStreamHandler, ResponseSender` | `use lite_server_worker::api::{Backend, BidiStreamHandler, ResponseSender};` |
| `from lite_server import Callback` / `lite_server.callbacks` | `use lite_server_worker::callbacks::{Callback, CallbackFlow, StreamCloseReason};` |
| `from lite_server import RequestContext, CBSequence, Headers` | `use lite_server_worker::context::{RequestContext, CBSequence, Headers};` |
| `from lite_server.exceptions import BadRequestError` | `use lite_server_worker::exceptions::BackendError;` |
| `from lite_server.response import Response, encode_tensor` | `use lite_server_worker::response::{WorkerResponse, encode_tensor};` |
| `from lite_server.route import route, RouteRequest` | `use lite_server_worker::route::{RouteDef, RouteRequest};` |
| `from lite_server.server_proxy import ServerProxy` | `use lite_server_worker::server_proxy::ServerProxy;` |
| `from lite_server.chat import ChatAPI, ChatRequest` | `use lite_server_worker::chat::{ChatBackend, ChatRequest};` |
| `from lite_server import *` | `use lite_server_worker::prelude::*;` |

Concretely:

- Add facade modules `api`, `callbacks`, `exceptions`, `response`, `route`, and
  `server_proxy`. They re-export the types that already live in
  `worker-backend` and `worker-sdk`; they do not duplicate implementations.
- Rename the internal `routes` module to `route` and split the loopback proxy
  into a `server_proxy` module, matching the Python file boundary.
- Rename the internal `callback` module to `callbacks`.
- Keep `context` and `chat` as they are; add `Headers` and `RequestMeta`
  re-exports to `context`, where Python defines them.
- Keep `error` as the internal module name, but expose it publicly only as
  `exceptions`. `error` is the Rust-idiomatic name for a `Result` error type;
  `exceptions` is the Python-shaped facade path. This mirrors libtorch's split
  between C++ `c10::Error` and Python `RuntimeError`: the translation is
  documented, not forced into one spelling.
- Keep `metrics`, `sender`, `wire`, `scrape`, and `batch` as documented
  Rust-only extensions. They have no Python module counterpart; folding them
  into a Python-shaped module would misdescribe them.
- Add a `prelude` module whose authoring set mirrors Python's top-level
  `__all__` for worker authors. This is the `<torch/torch.h>` equivalent: one
  import brings in the base trait, contexts, senders, errors, metrics, chat
  types, routes, and `WorkerBuilder`.
- Add the missing Python top-level exports: `ResponseSender` and the exception
  classes (`HTTPException`, `BadRequestError`, `UnauthorizedError`,
  `ForbiddenError`, `NotFoundError`, `InternalServerError`,
  `ServiceUnavailableError`). The documented model-authoring examples can then
  use `from lite_server import BadRequestError` instead of reaching into
  `lite_server.api`.

The Python package name stays `lite_server`; the Rust crate name stays
`lite-server-worker`. That difference is language packaging, not an authoring
concept.

### One import line

Python and Rust cannot share import syntax: `from lite_server import ...` is a
Python statement, and Rust's `use` has no "import specific names from a
package into this namespace" equivalent. The part that can be shared is the
*shape* of the import:

- every authoring name is available from the crate/package root;
- one curated prelude imports the common authoring set;
- the Python top level and the Rust prelude expose the same concepts under the
  same names.

The documented minimal worker should therefore be:

```rust
use lite_server_worker::prelude::*;

fn main() -> Result<(), WorkerError> {
    WorkerBuilder::new(MyModel::default()).run()
}
```

instead of the current long list:

```rust
use lite_server_worker::{
    Backend, BackendError, CapabilitySet, InboundPayload, InboundRequest,
    ProtocolCapabilities, RequestContext, SetupContext, WorkerBuilder,
    WorkerResponse,
};
```

`prelude` is the Rust ecosystem convention for exactly this situation
(`diesel::prelude::*`, `bevy::prelude::*`, `tch::nn::*`); `<torch/torch.h>` is
the C++ precedent already cited. The prelude is curated, not a root glob: it
contains the authoring types (`Backend`, `BatchOps`, `Callback`,
`CallbackFlow`, `ChatBackend` and the request/response types, `CBSequence`,
`ResponseSender`, `BidiStreamHandler`, contexts, `BackendError`, metrics, route
and server-proxy types, `WorkerResponse`/`encode_tensor`, capability types,
`WorkerBuilder`, `WorkerError`) and nothing else. A model that wants a tight
namespace keeps the explicit form; both compile against the same root exports.

The root remains the canonical place to import from; the prelude is a
convenience that mirrors `from lite_server import ...`. A Cargo dependency
alias can make the crate path literally `lite_server`
(`lite_server = { package = "lite-server-worker" }`), but it is not the
documented default: this repository already has a root crate named
`lite_server` (the core), and hiding the facade's real package name makes
Cargo errors and rustdoc harder to follow.

The Python side gets the same treatment from the other direction: the top level
is the one import root, and `lite_server.api` / `lite_server.exceptions` remain
available for callers that prefer module-qualified names. Python's
`from lite_server import *` is not the recommended style; the equivalent
guidance for Rust is "use the prelude for the common set, explicit imports when
you want precision".

### Server proxy shape

Python's route-handler proxy is grouped by concern:
`ctx.server.registry.list_loaded()`, `ctx.server.registry.get(name)`,
`ctx.server.metrics.query(name, **labels)`, and
`ctx.server.inference.infer(...)`. Rust currently exposes a flat set
(`list_models`, `get_model`, `query_metric`, `infer`, `scrape_metrics`).

Proposal: mirror the grouping and the leaf names.

```rust
impl ServerProxy {
    pub fn registry(&self) -> RegistryProxy<'_>;
    pub fn metrics(&self) -> MetricsProxy<'_>;
    pub fn inference(&self) -> InferenceProxy<'_>;
}

impl RegistryProxy<'_> {
    pub fn list_loaded(&self) -> Result<Vec<ModelInfo>, BackendError>;
    pub fn get(&self, name: &str) -> Result<ModelInfo, BackendError>;
}

impl MetricsProxy<'_> {
    pub fn query(&self, name: &str, labels: &[(&str, &str)])
        -> Result<Option<f64>, BackendError>;
    pub fn scrape(&self) -> Result<Vec<MetricSample>, BackendError>; // Rust-only helper
}

impl InferenceProxy<'_> {
    pub async fn infer(&self, model: &str, version: Option<&str>, body: Bytes)
        -> Result<WorkerResponse, BackendError>;
}
```

`ServerProxy::base`, `for_model`, and `is_available` stay. `scrape` is the
existing `scrape_metrics` under the metrics view; Python has no direct
equivalent but the name follows the concern, not a Python method. The flat
shortcuts are deleted rather than aliased so there is one vocabulary.

### Context and helper names

| Concept | Python | Rust today | Rust after |
|---|---|---|---|
| CB sequence accessors | attributes `meta` / `state` | `meta()` / `state()` | same (borrowing forces methods) |
| Sender state | `closed`, `closing`, `cancel()` | `is_cancelled()`, `cancel()` | `closed()`, `is_cancelled()`, `cancel()`; `closing` deferred |
| Stream close reason | `"done"` / `"error"` / `"cancel"` | enum with six variants | enum + `as_str()` returning the Python string |
| Error text | `detail` | `message()` | `detail()` |
| Error type | `error_type` | `kind()` / `wire_type()` | `error_type()` (string) plus `kind()` (typed) |
| Status | `status_code` | `status_code()` | same |
| Response helpers | `PlainTextResponse` etc. | `WorkerResponse::text/html/redirect` | same names (documented type exception) |
| Model config | `self.config` | `ctx.config.settings` | `ctx.config: &ModelConfig` (plus `ctx.worker` for launch metadata) |
| Setup device | `setup(device)` / `before_setup(config, device)` | inside `WorkerConfig` | `ctx.device`, `before_setup(config, device)` |
| Change hook argument | `changed_files` | `changed` | `changed_files` |

`SetupContext` today carries `config: &WorkerConfig`, and the parsed YAML is
`config.settings`. That makes the Rust name `config` mean the launch
configuration while Python's `config` means the model YAML. The proposal splits
the two: `ctx.config: &ModelConfig` is the YAML (exactly Python's
`self.config`), `ctx.worker: &WorkerConfig` is the launch metadata, and
`ctx.device: &str` is the setup device. `Callback::before_setup` takes
`config: &ModelConfig, device: &str`, matching Python's callback signature. The
runtime keeps the launch fields available for advanced backends, but the
authoring name `config` means the same thing in both languages.

### Error vocabulary: one shared table

Create `tests/parity/error-mapping.json` as the single source. It is read by a
Rust unit test and a Python test, and validated by the parity gate. It is the
lite-server analogue of libtorch's generated operator table plus its explicit
exception mapping: small enough not to need code generation, but closed and
machine-checked.

```json
{
  "version": 1,
  "errors": [
    {
      "id": "bad_request",
      "python_class": "BadRequestError",
      "rust_constructor": "bad_request",
      "status": 400,
      "error_type": "invalid_request_error",
      "code": null
    }
  ]
}
```

The required entries:

| id | Python class | Rust constructor | Status | Wire `type` | gRPC stream code |
|---|---|---|---|---|---|
| `bad_request` | `BadRequestError` | `bad_request` | 400 | `invalid_request_error` | `InvalidArgument` |
| `unauthorized` | `UnauthorizedError` | `unauthorized` | 401 | `authentication_error` | `Unauthenticated` |
| `forbidden` | `ForbiddenError` | `forbidden` | 403 | `permission_denied_error` | `PermissionDenied` |
| `not_found` | `NotFoundError` | `not_found` | 404 | `not_found_error` | `NotFound` |
| `internal` | `InternalServerError` | `internal` | 500 | `server_error` | `Internal` |
| `unavailable` | `ServiceUnavailableError` | `unavailable` | 503 | `service_unavailable` | `Unavailable` |
| `not_implemented` | — (stream/engine vocabulary) | `not_implemented` | 501 | `not_implemented` | `FailedPrecondition` |
| `deadline_exceeded` | — (`HTTPException` with `error_type`) | `deadline_exceeded` | 504 | `server_error` + code `deadline_exceeded` | `Internal` unless overridden |
| `model_error` | `HTTPException` | `model_error` | caller-supplied | `model_error` | status-derived on unary; `InvalidArgument` at 400 |

Rust changes behind the table:

- Rename `ErrorKind::InvalidRequest` → `BadRequest`, `Unsupported` →
  `NotImplemented`; add `Unauthorized`, `Forbidden`, `DeadlineExceeded`.
- Rename constructors `invalid_request` → `bad_request`, `unsupported` →
  `not_implemented`; add `unauthorized`, `forbidden`.
- Rename `ErrorKind::wire_type()` → `ErrorKind::error_type()` and
  `BackendError::kind()` stays as the typed accessor; `BackendError::error_type()`
  returns the string (or the author override).
- Fix `error_type()` for `NotFound`, `Unavailable`, and `NotImplemented`.
- Rename the text accessor `message()` → `detail()`; the wire JSON key remains
  `"message"`.
- Reshape `model_error(status_code, detail)` plus the existing
  `with_code`/`with_param`/`with_headers` builders to match Python's
  `HTTPException(status_code, detail, error_type="model_error", ...)`.
- Add `with_error_type(...)` matching Python's `error_type` override; the
  closed table covers built-in constructors, not author-supplied overrides.
- `deadline_exceeded` deliberately keeps wire type `server_error` with code
  `deadline_exceeded` for pre-dispatch 504s, because that is what the Python
  worker emits (`dispatch.py`). Mid-stream deadline cuts use the runtime's
  dedicated `deadline_exceeded` frame in both workers. The table records this
  distinction so it is not "fixed" by accident.

The Rust default methods move from `BackendError::unsupported("stream")` to
`BackendError::not_implemented("stream")`; the message text is unchanged.

### Gate and test changes

- `tools/check_worker_parity.py` validates `error-mapping.json`: a closed
  required-id set, known fields, unique ids, and that both `python_class` and
  `rust_constructor` values are non-empty (except the documented `—` rows). It
  extends the generated `docs/worker-parity.md` with the error table.
- A Rust unit test in `crates/worker-sdk/src/error.rs` parses the JSON with
  `include_str!` + `serde_json` and asserts each constructor's status, kind,
  `error_type()`, and code.
- `python/tests/test_worker_errors.py` loads the same JSON and asserts each
  `lite_server.exceptions` class's `status_code`, `error_type`, and code
  defaults. The test fails when a class or constructor is missing from the
  table.
- The C4 parity fixture set gains an `error_matrix` case (driven by an `error`
  selector in the existing reference models) so each class is compared over the
  real wire, not only at the unit level. The existing `error_status` fixture
  stays as the 400 example.
- A small import-parity test asserts the facade modules exist and re-export the
  documented names (`lite_server_worker::{api, callbacks, context, exceptions,
  response, route, server_proxy, chat, prelude}`), and a Python test asserts the
  top-level package exports every authoring class in `__all__`.

### Parameter-name alignment

Parameter names carry no ABI in Rust, so these are zero-cost renames:
`active_sequences`, `generated_sequence`, `initial_data`, `changed_files`,
`sender`, and `uid` where Python uses `uid`. `predict` keeps `input` rather
than Python's placeholder `x`: the Python name carries no semantics, and
`input` is the decoder's output everywhere else in the Rust API.

`prefill` keeps its third `ctx` parameter (Python can declare `ctx` as an
optional third parameter) and `has_finished` keeps its `ctx` parameter for the
same reason.

### Documented structural exceptions

These stay different and are recorded in `worker-parity.toml`:

- **Base abstraction name**: Python `LitAPI`; Rust `Backend`. `LitAPI` is not
  UpperCamelCase in Rust (`clippy::upper_case_acronyms`), and the idiomatic
  spelling `LitApi` is already a different identifier. Rust trait aliases
  cannot back `impl` blocks, so an alias cannot make both spellings
  implementable. `Backend` is the established term in the runtime and
  architecture docs; the mapping is documented instead. This is the ONNX
  Runtime/Triton façade pattern, where the Python-facing session/model class
  is not renamed to match the native object model.
- **Error type name**: Python's classes are exceptions raised by model code;
  Rust returns `BackendError` values. `BackendError` stays, like libtorch's
  `c10::Error`, Arrow's `Status`, Polars' `PolarsError`, and gRPC's
  `grpc::Status` stay on the native side of their mappings.
- **OpenAI surface**: Python has three mixins (`ChatAPI`, `CompletionAPI`,
  `EmbeddingAPI`); Rust has one `ChatBackend` trait with per-operation methods.
  The operation names align; the type split is structural. PyO3 does not map
  Rust traits to Python mixins, so one trait with defaults is the Rust analogue.
- **Batched predict**: Python overloads `predict`; Rust splits it into
  `predict` and `predict_batch`.
- **CB encode**: Python reuses `encode_response`; Rust needs a distinct
  `encode_sequence` because its input is the token list and its context is the
  encoded sequence.
- **Request state**: Python `ctx.state` is a string-keyed dict; Rust
  `RequestState` is a type-keyed bag with monomorphic insert/get.
- **Route declaration**: Python uses the `@route` decorator on methods; Rust
  declares `RouteDef`s and handles them through `handle_route`. `RouteDef`
  carries one method in Rust and a list in Python.
- **Bidi output**: Python handlers return a chunk; Rust handlers push through a
  `BidiSender`.
- **Response type**: `WorkerResponse` stays. Python's `Response` is an HTTP
  response with cookies/background tasks; the Rust type is a worker wire
  envelope. Renaming it would collide with `http::Response` in consumers. This
  mirrors Triton's `pb_utils.InferenceResponse` versus the native
  response-factory objects.
- **Typed pipeline**: Python hooks read and write `ctx.request/input/output/
  response`; Rust passes typed values as method arguments and callback
  `&mut` parameters.
- **Logging**: Python has `self.logger`; Rust authors use `tracing`. The facade
  re-exports `tracing` so the dependency is not duplicated, but the call shape
  differs (`self.logger.info(...)` vs `tracing::info!(...)`).
- **Metrics flush**: Python `flush_metrics()`; Rust drains metrics at the end of
  a request/stream automatically, so there is no per-call flush.
- **Capability declaration**: Python infers capabilities from overridden
  methods plus `CHAT_CAPABILITIES`; Rust declares `const CAPABILITIES` and
  `chat_capabilities()`. The names of the flags match; the declaration
  mechanism differs.

`RequestMeta` is a Rust superset today (`model`, `version`, `path_params`,
`operation`). Whether Python should expose the same fields from the wire is a
separate additive change; this proposal does not force it.

### Cross-language precedents

The precedents split into two groups, and lite-server falls into the second.

**Same names where one API is a direct mirror.** PyTorch's C++ and Python
surfaces share `Tensor`, `nn::Module`, `optim::SGD`, and method names such as
`size`/`to`/`backward`; the Rust binding `tch-rs` mirrors the same names again.
Arrow keeps `Table`/`Array` across C++ and Pyarrow, and Polars keeps
`DataFrame` across Rust and Python. These projects are literal bindings or
mirror ports of one object model.

**Different names at the language façade.** ONNX Runtime exposes
`InferenceSession` in Python, `Ort::Session` in the public C++ wrapper,
`OrtSession` in C, and `CreateSession`/`ReleaseSession` as functions ([language
bindings](https://deepwiki.com/microsoft/onnxruntime/5-language-bindings)).
NVIDIA Triton's Python backend requires a class named `TritonPythonModel` with
`initialize`/`execute`/`finalize` ([Python backend
docs](https://docs.nvidia.com/deeplearning/triton-inference-server/archives/triton-inference-server-2660/user-guide/docs/python_backend/README.html)),
while the native backend implements the `TRITONBACKEND_*` C API with opaque
`TRITONBACKEND_Backend`, `TRITONBACKEND_Model`, and response-factory objects
([backend docs](https://docs.nvidia.com/deeplearning/triton-inference-server/archives/triton_inference_server_220/user-guide/docs/backend.html)).
The host-language name is the authoring name; the shared contract is the C ABI
or protobuf, not a forced identifier. lite-server is this shape: two processes
over a protobuf wire, each with its own runtime.

**Error containers differ; the mapping is centralized.** PyTorch maps
`c10::Error` → Python `RuntimeError` and `c10::IndexError` → `IndexError` in
`torch/csrc/Exceptions.h` ([source](https://android.xilinx.googlesource.com/platform/external/pytorch/+/8e732514cd595512ab65cc29218ac13c4794d8cd/torch/csrc/Exceptions.h)).
Apache Arrow maps `arrow::Status` to a Python exception hierarchy
(`ArrowInvalid`, `ArrowTypeError`, `ArrowNotImplementedError`, ...) in
`pyarrow/error.pxi` ([source](https://apache.googlesource.com/arrow/+/73d379f4631cd3013371f60876a52615171e6c3b/python/pyarrow/error.pxi)),
and maps Python exceptions back to status codes. Polars maps its Rust
`PolarsError` enum to Python `PolarsError` subclasses through `PyPolarsErr` /
`From<PyPolarsErr> for PyErr` ([error
handling](https://deepwiki.com/pola-rs/polars/9.3-error-handling),
[Python exceptions](https://docs.pola.rs/api/python/stable/reference/exceptions.html)).
TensorFlow keeps `Status`/`error::Code` on the C++ side and `tf.errors.*` on
the Python side ([status header](https://github.com/tensorflow/tensorflow/blob/master/tensorflow/c/tf_status.h),
[Python errors](https://www.tensorflow.org/api_docs/python/tf/errors)). gRPC
returns `grpc::Status` in C++ and raises `grpc.RpcError` in Python ([error
guide](https://grpc.io/docs/guides/error/)). ONNX Runtime returns
`OrtStatus*`/`Ort::Exception` in C/C++ and raises
`RuntimeError`/`InvalidArgument` in Python. None of these tries to give the
C++/Rust error type the Python exception's name; all of them have one explicit
translation table. lite-server's shared `error-mapping.json` is the equivalent
of that table, made stricter because the worker wire is the only shared layer.

**Response envelopes differ when the ownership model differs.** Triton's Python
backend returns `pb_utils.InferenceResponse`/`InferenceRequest` objects; the
native backend builds response objects through the `TRITONBACKEND_*` C API
([Python
backend](https://docs.nvidia.com/deeplearning/triton-inference-server/archives/triton-inference-server-2540/user-guide/docs/python_backend/README.html)).
ONNX Runtime returns tensors/`Ort::Value`; Python returns arrays/lists. A
worker wire envelope and an HTTP response are likewise different types with
different lifetime and serialization rules.

**One trait versus Python mixins.** PyO3 does not map Rust traits onto Python
mixins; mixins are runtime composition through multiple inheritance, while Rust
uses trait default methods and supertraits (arbitrary mixin ordering is not
expressible; overlapping impls are rejected) ([PyO3 class
guide](https://pyo3.rs/main/class/protocols), [mixin
discussion](https://stackoverflow.com/questions/62579837)). Triton's Python
model gets optional lifecycle hooks on one class, while the native API has one
function table. A single `ChatBackend` with default methods and capability bits
is the Rust analogue of Python's `ChatAPI` / `CompletionAPI` / `EmbeddingAPI`
mixins; the operation names remain the same.

The conclusion is that this proposal should copy what these projects actually
standardize — identical names for shared data and operations, one explicit
error mapping, and documented façade-level differences — rather than forcing
`Backend` to be spelled `LitAPI`, `BackendError` to be spelled `HTTPException`,
or `WorkerResponse` to be spelled `Response`. Forcing those names would make
the Rust API less idiomatic without buying a shared wire contract; the shared
contract is already the error table and the operation names.

## Alternatives considered

**Keep the Rust names and document the mapping only.** Rejected: this is the
status quo that produced the divergence. The parity matrix already documented
`stream`/`bidi`, and it did not prevent the error taxonomy from drifting. Names
and module paths are the authoring UX; documenting a second vocabulary
preserves the cost.

**Make Rust canonical.** Rejected: Python is the documented contract and has
the established user base. The wire error strings already follow Python and the
core, so Rust-canonical would break the contract in two places at once.

**Aliases and deprecation instead of breaking renames.** Rejected: 0.9.0 has
negligible adoption, and two names for one concept recreates the drift the
proposal exists to remove. The repository already treats 0.9 as a deliberately
breaking release; one migration entry is cheaper than a permanent compatibility
surface.

**Rename `Backend` to `LitAPI`.** Rejected: the exact Python spelling violates
Rust naming conventions; the idiomatic `LitApi` is a different identifier, and a
trait alias cannot support `impl`. `Backend` is the established runtime term.
This is the exception the naming authority allows for host-language shape.

**Generate the whole Rust trait or names from a shared schema (torchgen
style).** Rejected as disproportionate: trait methods and types are structural,
not data. Only the closed error table is data; a JSON table plus two tests
gives the same "cannot drift" property at a fraction of the machinery.

**Give Rust the Python exception class names (`HTTPException`,
`BadRequestError`, ...).** Rejected: Rust returns `Result` values instead of
raising, and every precedent keeps a native error container — PyTorch
`c10::Error`, Arrow `Status`, Polars `PolarsError`, TensorFlow `Status`,
gRPC `grpc::Status`, ONNX Runtime `Ort::Exception` — while mapping it to
Python's exception hierarchy. The shared table is the contract, not the class
spelling.

**Rename `WorkerResponse` to `Response`.** Rejected: it is a wire envelope, not
an HTTP response, and the name would collide with the HTTP response type most
consumers already import. The field rename `data` → `content` captures the
Python parity that matters.

**Collapse `StreamCloseReason` to the three Python strings.** Rejected: Rust
callbacks can act on deadline, idle, and worker-EOF reasons; throwing that away
for a string enum loses information. `as_str()` provides the shared vocabulary
without deleting the typed one.

**Keep the flat `ServerProxy` and add Python-named aliases.** Rejected: it
would leave two ways to call the same operation. Grouping the proxy by concern
matches Python's shape and makes the leaf names unambiguous.

**Add Python-shaped module aliases without moving the internal modules.**
Rejected for the facade: the facade is already a `publish = false`-backed
surface, so it can present one documented layout (`route`, `callbacks`,
`server_proxy`) while the internal crates keep their own names. Adding aliases
next to the old public modules would leave two public spellings of the same
import.

**Rename the crate to `lite_server` or require a Cargo alias.** Rejected: this
repository already has a root crate named `lite_server` (the core), so the name
would collide in the workspace and hide the facade's real package identity in
Cargo errors and rustdoc. The prelude plus root exports give the one-line
authoring experience without renaming the package.

## Verification

- `tests/parity/error-mapping.json` exists, is validated by
  `tools/check_worker_parity.py`, and is the only error-class table in the
  repository.
- Rust unit tests and Python tests load the same JSON; adding a class or
  constructor without a table entry fails one of them.
- Every Rust error constructor's status, `error_type`, and code match the table;
  a 404/503/501 from a Rust worker produces the same wire type and gRPC code
  family as the Python worker.
- The C4 `error_matrix` fixture passes for both workers.
- The public Rust surface uses `stream_predict`, `bidi_stream`,
  `ResponseSender`, `BidiStreamHandler`, `CBSequence` (with `uid` and `output`),
  `RouteDef`, `register_metric` / `report_metric` /
  `report_accelerator_metrics`, `ServerProxy::{registry, metrics, inference}`
  with the Python leaf names, `Callback::on_error -> Option<WorkerResponse>`,
  and `ctx.config` as the parsed YAML with `ctx.device` and `ctx.worker`.
- The Rust facade exposes the Python-named modules `api`, `callbacks`,
  `context`, `exceptions`, `response`, `route`, `server_proxy`, and `chat`, plus
  `prelude`; the import-parity test passes.
- The minimal worker example and the `lite-server init --template rust`
  scaffold import the authoring surface with `use lite_server_worker::prelude::*;`
  and no longer list every type by hand.
- The Python top level exports `ResponseSender` and every exception class used
  by model authors.
- `docs/rust-worker.md`, the generated `docs/worker-parity.md`, the zh mirrors,
  examples, and the in-tree benchmark worker use the new names and import
  paths.
- `docs/migration.md` carries one entry with the old → new table, the module
  moves, the `ctx.config` split, and the corrected error-type behavior.
- The existing implemented notes that name the old identifiers
  ([trait surface](2026-11-10-rust-worker-sdk-trait-surface.md),
  [CB sequence context](../feature/2026-12-05-rust-worker-cb-sequence-context.md),
  [parity suite](../testing/2026-11-10-worker-parity-contract-suite.md))
  are updated in the same change.
- `cargo fmt --all -- --check`, clippy, the worker crate tests, pytest for the
  worker/parity tests, and the agent-note, architecture, file-size, and
  comment-language gates pass.

## Consequences

The authoring surface now reads as one vocabulary across both workers: a model
author can carry method, type, field, and module names between Python and Rust
without a translation table. The cost is a breaking Rust recompile (one
migration entry, M25) and a corrected wire error vocabulary for Rust 404/503/501
responses. The shared JSON table is now the single error source, so adding a
class or constructor without updating it fails the gate and both language
tests. The remaining structural exceptions (base trait `Backend`, error
container `BackendError`, `WorkerResponse`, split `predict_batch`, distinct
`encode_sequence`) are recorded in `worker-parity.toml` rather than forced into
a Python spelling. Specific risks and mitigations follow.

## Risks

**This is a breaking Rust authoring API change.** The Rust authoring surface
has no adoption yet and 0.9.0 is still -rc0, so the change is folded into the
0.9.0 line as a breaking release with one migration entry (M25); no
deprecation window is provided.

**Correcting wire `error_type` values changes observable behavior.** A Rust
worker's 404/503/501 responses stop pretending to be `invalid_request_error` /
`server_error` / `not_implemented_error`. That is the fix, but clients that
matched the wrong string need the migration note. No protobuf field changes;
the wire schema is untouched.

**The unified `on_error` signature breaks every callback implementor.** The
change is mechanical (delete `map_error`, return `Option<WorkerResponse>` from
`on_error`), and the runtime's "last `Some` wins, failures logged" rule is
unchanged.

**`CBSequence.output` can be confused with `Backend::Output`.** The former is
the sequence's generated token history; the latter is the typed model output.
The field docs and the CB documentation must state the distinction, and the
runtime's move-in/move-out of the token vector must keep its no-copy behavior.

**`ResponseSender::closed()` needs a real flag.** `is_cancelled()` alone cannot
tell a model that it already called `close()`. The sender gains a shared
`closed` flag set by `close()` and by cancellation; tests must cover both.
Python's `closing` (grace-cancel grace window) has no Rust model-side signal
today; this proposal records that as a deferred gap rather than pretending the
name is enough.

**`ServerProxy` grouping adds wrapper types.** The views borrow the proxy and
add a small amount of code; the benefit is one shape and Python-identical leaf
names. The alternative (flat aliases) was rejected above.

**Splitting `ctx.config` changes the setup and callback signatures.** Every
backend that reads `ctx.config.settings` or `ctx.config.device` must move to
`ctx.config` / `ctx.device` / `ctx.worker`. This is a compile-time break with a
clear migration, but it touches the example and benchmark workers too.

**Module moves are easy to half-finish.** `route` and `server_proxy` split a
file that currently shares types (`RouteRequest`, `RouteContext`, `ServerProxy`,
`ModelInfo`); the facade re-exports must stay complete or an author import
fails. The import-parity test is the guard.

**The deadline special case is easy to get wrong.** `deadline_exceeded` keeps
`server_error` for pre-dispatch unary 504 parity but uses `deadline_exceeded`
mid-stream. Tests must pin both shapes so a future cleanup does not unify them
in the wrong direction.

**The error table must not become a second source of truth.** The JSON is the
table; the Rust enum and Python classes implement it, and both tests read it.
If an implementation adds a constructor without updating the JSON, the gate and
the tests fail. If a future language gains a new host-specific error class, it
must be added to the table with an explicit `—` in the column that does not
have a native class, as `not_implemented` and `deadline_exceeded` already do.

**A prelude glob can shadow names.** The prelude is curated, but a backend that
also imports `http::Response`, `tonic::Status`, or its own `Request` type can
still hit an ambiguity. The mitigation is the standard Rust one: the prelude is
optional, and a model that needs a tight namespace uses the explicit
`lite_server_worker::{...}` form. The prelude deliberately does not re-export a
generic `Response` (the type is `WorkerResponse`) or a generic `Error` (the
type is `BackendError`), which removes the most likely collisions.
