# Agent Note: Pluggable worker backend contract

Status: implemented

## Problem

0.9.0 adds a Rust worker backend alongside the Python worker, but the core has
no backend contract: it assumes a Python subprocess and infers capabilities
from model code.

- `src/worker/process.rs` `new_worker_command()` hard-codes the interpreter,
  `PYTHONPATH`, and the `lite_server.worker.inference` argv; respawn repeats the
  same assumptions.
- `src/worker/protocol.rs` `WorkerStartup` carries only `status`, `worker_id`,
  `metric_specs`, and `custom_routes`. There is no protocol version, backend
  identity, or capability declaration.
- `src/worker/lifecycle.rs` and `src/server/scanner.rs` require `model.py`;
  `src/registry/types.rs` `ModelType` has only `LitAPI` and `Ensemble`.
- `src/transport/mod.rs` defines `WorkerTransport`, but no production caller
  uses it; `InferenceQueue` and every stream path hold `Arc<WorkerZmqClient>`
  directly.
- `src/error.rs` exposes `AppError::Python`, and the worker handshake is a bare
  stdout JSON line.

Adding a Rust worker by duplicating these paths would create two lifecycles
that drift, and client-protocol codecs would have to guess what a backend
supports. The cost is not the second runtime; it is the missing contract
between the core, the worker runtime, and the client-protocol layer (see
[protocol codec IR](2026-11-10-protocol-adapter-ir.md)).

## Decision

### Scope

0.9.0 introduces a backend-runtime axis with two implementations: Python
(current) and Rust (new). An external HTTP/gRPC backend is explicitly deferred;
the transport seam below is reserved for it.

The Rust backend must reach method and functionality parity with the Python
backend in 0.9.0: the same model-facing methods, callbacks, routing, streaming,
batching, metrics, and lifecycle behavior. The one documented exception is
`on_file_changed` source hot reload: Rust has no safe in-process code reload, so
source changes restart the worker; weight/config hot-swap remains supported.
Python model-code or ecosystem compatibility is not a goal.

The Rust worker speaks the existing `liteserver` protobuf over the existing ZMQ
PAIR endpoint. `InferenceQueue` continues to hold `Arc<WorkerZmqClient>`. A
trait-object migration is not part of 0.9.0: it would put the queue, retry,
outlier, and streaming paths at risk for no user-visible gain. `WorkerTransport`
is the seam for the external-backend phase.

### Vocabulary and discovery

- Add an orthogonal `BackendKind { Python, Rust, External }` to the model
  version record. Keep `ModelType { Model, Ensemble }`; an ensemble is a routing
  construct, not a runtime, and mixing the two dimensions into one enum
  multiplies variants.
- Add `backend` to the per-model config (default `python`). `backend: rust`
  names a manifest plus an executable; the loader no longer requires `model.py`
  when the backend is Rust.
- Add `WorkerLaunchSpec { program, args, env, cwd, startup_timeout }`, built by
  a backend-specific factory. The Python factory reproduces today's command
  byte-for-byte.

### Handshake v2

Replace the bare ready line with a versioned handshake, still emitted on stdout
before the worker enters its receive loop:

```
protocol_version: u32
backend_kind: "python" | "rust"
capabilities: { ... }
metadata: { inputs, outputs, ... }
metric_specs: [...]
custom_routes: [...]
```

`capabilities` is a closed, versioned struct: `unary`, `batch`, `stream`,
`bidi`, `decoupled`, `continuous_batching`, `custom_routes`, `protocols`
(native/KServe/OpenAI), `openai` sub-capabilities, and input/output metadata.
It is the serialized form of the single `CapabilitySet` defined by the
[layered context note](2026-11-10-layered-request-context-and-seams.md); the
handshake, protocol registry, and `/v1/models` projection reuse that type
rather than defining parallel schemas.

The core supports a range of worker protocol versions and fails the load with
an actionable error on mismatch; it never sends an unsupported frame. 0.9.0
accepts a v1 handshake (no version/capabilities) as a one-release compatibility
window: it infers a conservative Python capability set, logs a deprecation
warning naming the worker, and proceeds. 0.10.0 requires v2. This keeps
pinned/custom workers loadable during the upgrade without weakening the v2
contract for new implementations.

The Rust worker advertises the full capability set in 0.9.0, matching the Python
worker: unary, batch, stream, bidi, decoupled, continuous batching, custom
routes, data/lifecycle callbacks, custom and accelerator metrics, and
`ChatBackend` for OpenAI. Capability flags remain in the handshake for forward
compatibility and for explicitly non-applicable behavior (`on_file_changed`
source reload), not as a scope cut. A capability a backend does not advertise
is still rejected explicitly at load or request time (`501`/`400`).

Every Python worker method/feature has a Rust implementation and a contract
test. The capability matrix in the SDK docs is the release gate; a method that
exists in Python but is absent or untested in Rust blocks 0.9.0.

### Method parity matrix

Rust uses idiomatic trait signatures; parity is semantic, not source
compatible. Every row is a 0.9.0 release requirement unless marked otherwise.

| Python worker surface | Rust SDK | 0.9.0 |
|---|---|---|
| `setup` / `teardown` | `Backend` trait | required |
| `decode_request` / `predict` / `encode_response` | `Backend` trait | required |
| `batch` / `unbatch` | `Backend` trait | required |
| `stream_predict` | `Stream` trait | required |
| `bidi_stream` + `on_open`/`on_chunk`/`on_close` | `Bidi` trait | required |
| `predict_decoupled` + sender `send`/`close`/`cancel` | async sender | required |
| `prefill` / `step` / `has_finished` | `ContinuousBatching` trait | required |
| Data callbacks (`before/after_decode`, `after_predict`, `after_encode`, `after_batch`, `after_unbatch`) | callback chain | required |
| Lifecycle callbacks (`before/after_setup`, `before/after_teardown`) | lifecycle hooks | required |
| `on_error` / `on_stream_close` | callback chain | required |
| `@route` + `ctx.server` | route registry + loopback HTTP client | required |
| `Response` / `HTTPException` / status/header/media type | `WorkerResponse` / typed error | required |
| `register_metric` / `report_metric` / `flush_metrics` | metrics trait | required |
| `report_accelerator_metrics` | metrics trait | required |
| async methods | native async | required |
| custom params / `ctx.meta` / `logger` | typed context + `tracing` | required |
| `on_file_changed` | hook | weight/config hot-swap; **source change restarts** |
| `analyze` / AST tooling | separate tool | not a worker method |
| Arbitrary runtime Python callback/route code | compile-time registry | not supported |
| Same `model.py` / Python ecosystem | Rust-native/ONNX/Candle/FFI | not a goal |

### Capability gating and advertisement

- Load-time validation rejects known-unsupported backend × protocol × stream
  combinations instead of discovering them on the first request.
- Request-time gating returns a protocol-appropriate error (`501`/`400`; gRPC
  `UNIMPLEMENTED`/`INVALID_ARGUMENT`).
- The handshake metadata feeds `/v2` extension advertisement, model metadata
  (`inputs`/`outputs`), and `/v1/models`, so clients can discover capabilities.
- The capability set is the single source of truth; no code path infers support
  from a method's presence or a config flag independently.

### SDK and reference backend

- A Cargo workspace separates `lite-server-worker-protocol` (generated wire
  types, version constants, capability types) and `lite-server-worker` (runtime
  + SDK). The existing `lite-server` crate remains the core and is treated as a
  public semver API: 0.9.0 adds these crates without moving existing public
  types, and `lite_server::...` re-exports keep source compatibility. A
  rename/move requires a deprecation cycle; the full hexagon crate split is
  deferred (see the [layered context
  note](2026-11-10-layered-request-context-and-seams.md)).
- The SDK exposes the full `Backend` trait surface: `setup`, `decode`, `predict`,
  `encode`, `batch`/`unbatch`, `stream`, bidi (`on_open`/`on_chunk`/`on_close`),
  a decoupled sender, continuous batching (`prefill`/`step`/`has_finished`),
  data/lifecycle callbacks, custom route handlers, custom/accelerator metrics,
  `on_file_changed` (weight/config hot-swap; source reload restarts),
  `teardown`, plus `Capabilities` and a `ChatBackend` for the OpenAI surface in
  [OpenAI first-class](../feature/2026-11-10-openai-first-class.md). The concrete
  signatures, associated types, contexts, senders, and callback chain are
  defined in [Rust worker SDK trait
  surface](2026-11-10-rust-worker-sdk-trait-surface.md).
- The release gate is the [worker parity contract
  suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md): a
  machine-checked capability matrix plus C0-C4 contract levels, not a manual
  checklist.
- Lifecycle parity is a contract, not a Python detail: setup/teardown, warmup,
  health, metrics, respawn, max-requests recycle, lifecycle hooks, and failure
  isolation behave the same for both runtimes. A Rust panic is contained at the
  request boundary and reported as a backend error; the supervisor still owns
  crash/respawn.
- Hot reload for Rust: `on_file_changed` supports weight/config hot-swap without
  a restart; source-code changes restart the worker. Python's in-process source
  reload is not emulated with unsafe dynamic loading. This is the single
  documented parity exception.
- Reference backend: `echo` for the contract kit, plus one optional real CPU
  workload (ONNX Runtime behind a feature) to prove the runtime is not a toy.
  `lite-server init --template rust` scaffolds a user backend.
- Packaging: the Python wheel does not ship user binaries. Rust users build with
  cargo; CI builds the example worker and runs an e2e test. This is documented
  in the Rust backend authoring guide.

### Errors and compatibility

- Replace `AppError::Python` with a backend-neutral `BackendError`; the wire
  error shape does not change. `BackendError` maps into the existing
  `CanonicalError` edge. 0.9.0 freezes the current HTTP/gRPC status/code
  mapping; the error-table consolidation in the layered-context track is
  internal and behavior-preserving.
- Python behavior is byte-identical in 0.9.0. The handshake gains fields, but
  the Python worker emits them; existing model code and tests are unchanged.

PR-level execution and dependency order: [0.9.0 work
breakdown](../process/2026-11-10-0-9-0-work-breakdown.md).

## Alternatives considered

**Backend as a `dlopen` shared library (Triton's model).** Rejected: a C ABI
with refcounted request/response objects, symbol versioning, and backend-owned
threads is disproportionate for a process-oriented server, and unsafe to
emulate in Rust. The subprocess + protobuf contract keeps crash isolation and
cross-language safety.

**Refactor `InferenceQueue` to `Arc<dyn WorkerTransport>` in 0.9.0.** Rejected
for this release: it touches the queue, retry, outlier, and streaming paths
simultaneously. The Rust worker can speak the existing wire now; the trait
migration belongs with the external backend, which actually needs a different
transport.

**Extend `ModelType` with `Rust`/`External` variants.** Rejected: `ModelType`
describes model shape (`Model` vs `Ensemble`), while the backend describes the
runtime. Orthogonal fields avoid a combinatorial enum and keep ensemble
handling unchanged.

**Subset-first Rust v1 (unary/batch/stream only).** Rejected by the 0.9.0 scope
decision: the Rust backend must match the Python backend's method and
functionality surface in this release. The only exception is `on_file_changed`
source hot reload. A subset would leave a permanent capability gap and postpone
the parity work rather than reduce it.

**Full parity in 0.10.** Rejected by the 0.9.0 scope decision; the release now
accepts the larger schedule and test-matrix cost. The PR-level plan is the
[0.9.0 work breakdown](../process/2026-11-10-0-9-0-work-breakdown.md) (W13-W21).

**A new worker protocol (JSON, gRPC, or a new proto package).** Rejected: the
existing protobuf already carries the data path, and version skew is better
solved by a version handshake than by a second schema. A second schema would
also need its own generated code and conformance tests.

**No capability manifest; attempt the request and fail.** Rejected: failures
become runtime 500s, clients cannot discover support, and the protocol layer
cannot validate combinations at load time.

## Verification

- The Python worker path is unchanged for model authors: existing Rust and
  Python tests pass, model code and config need no edits, and the bundled Python
  worker emits the v2 handshake.
- The Rust `echo` backend boots under `backend: rust` and passes the parity
  contract suite: unary, batch, stream, bidi, decoupled, continuous batching,
  custom routes, data/lifecycle callbacks, custom/accelerator metrics, and
  OpenAI `ChatBackend`, over the same ZMQ endpoint.
- Every method/feature in the Python worker parity matrix has a Rust trait
  method and a contract test. The only documented exception is
  `on_file_changed` source hot reload: source changes restart the worker while
  weight/config hot-swap remains supported.
- A protocol or feature the backend did not advertise returns an explicit
  `501`/`400` (gRPC mapping included), never a hang or an opaque 500.
- An unsupported worker protocol version (outside the accepted range) fails the
  load with an actionable message and leaves no partial registration. In 0.9.0
  the accepted range includes the legacy v1 handshake, which loads with a
  deprecation warning and a conservative capability set; 0.10.0 requires v2.
- The existing `lite-server` public crate API remains source-compatible; the new
  worker crates are additive and re-export the stable surface.
- OpenAI `ChatBackend` is part of the Rust 0.9.0 parity surface; a request
  against an unadvertised capability is rejected by the capability gate, never a
  runtime error.
- The capability manifest is visible through model metadata and `/v2`
  advertisement, and matches what the backend actually accepts. The parity
  matrix and its single `on_file_changed` exception are checked into docs and
  CI.
- `lite-server init --template rust` produces a backend that builds and runs in
  CI.
- Python and Rust runtimes pass the same full contract kit, not just a subset.
- Documentation covers backend authoring, packaging, and the restart-only
  source-hot-reload limitation.

## Consequences

- **Scope and schedule.** Full method/functionality parity inside 0.9.0 is a
  material scope increase. Mitigation: the [work
  breakdown](../process/2026-11-10-0-9-0-work-breakdown.md) puts bidi,
  decoupled, continuous batching, routes, callbacks, metrics, and ChatBackend
  in W13-W21; the parity matrix is the release gate, and the release cut may
  move a capability only with an explicit scope decision.
- **Parity drift.** Two runtimes can diverge in lifecycle semantics and method
  behavior. Mitigation: one schema source, one capability matrix, shared full
  contract kit, and e2e tests for both.
- **Rust API ergonomics.** Mirroring Python methods with Rust types is more
  verbose (traits, result types, explicit contexts). Mitigation: idiomatic
  traits plus a reference backend and generated conformance examples; do not
  force Python-shaped signatures.
- **Dynamic-code boundary.** Rust callbacks/routes are compiled and registered
  at startup; arbitrary Python callback/route code cannot be loaded at runtime.
  Mitigation: document the compile-time registry and keep the callback/route
  semantics equivalent for Rust implementations.
- **Capability-matrix complexity.** A closed capability struct plus load-time
  validation keeps it testable; open-ended strings or per-method inference do
  not.
- **Packaging friction.** Rust users need a cargo toolchain; the wheel cannot
  ship their binary. This is an explicit audience cost, documented up front.
- **Hot-reload expectations.** Users may expect source hot reload for Rust. The
  0.9.0 decision accepts restart-only for source changes; weight/config hot-swap
  is supported through `on_file_changed`. A build-and-restart helper is a later
  convenience, not a 0.9.0 promise. A no-restart source-reload requirement would
  require a WASM/dylib plugin layer and reopen the backend architecture.
- **Performance positioning.** A Rust worker does not make GPU-bound inference
  faster. The value is CPU/control-plane workloads, reduced Python overhead, and
  a language-neutral extension point; benchmarks must state the workload.
- **Protocol-version range creep.** Maintaining a compatibility window adds
  branches. The v1 window is explicitly one release (0.9.0); 0.10.0 requires v2
  and removes the branch.
- **Public Rust API drift.** The crate is published and treated as a semver
  surface. Mitigation: add crates instead of moving types, keep
  `lite_server::...` re-exports, and deprecate before removal. The full hexagon
  split is deferred to a deprecation-bearing release.

## Implementation notes

- **The rejected `Arc<dyn WorkerTransport>` migration landed anyway, in
  0.9.0.** The alternative above deferred the queue refactor to the external
  backend slice; in the event the queue was routed through
  `Arc<dyn WorkerTransport>` during 0.9.0 (2623d28) once the H14 queue
  decomposition had isolated the dispatch paths the rejection worried about.
- **`AppError::Python` was renamed to `AppError::Backend`** (341782f), not to
  a separate `BackendError` type; `BackendError` names the worker-sdk error
  struct. The wire error shape is unchanged.
- **ONNX and external backends remain post-0.9**, as scoped; the contract and
  the `WorkerTransport` seam they need are in place.
