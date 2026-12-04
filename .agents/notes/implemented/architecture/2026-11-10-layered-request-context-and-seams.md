# Agent Note: Layered request context and explicit extension seams

Status: implemented

## Problem

0.9.0 adds two extension axes — worker backends and client protocols — on top of
a codebase whose core request path has no enforced layer boundaries. The new
axes will multiply combinations faster than the current structure can absorb.

Concrete evidence (0.8.13-rc1):

- `src/worker/mod.rs` `WorkerManager` is a 26-field aggregate spread across
  `worker/mod.rs`, `lifecycle.rs`, `process.rs`, `health.rs`, and `routing.rs`.
  It mixes process supervision, worker selection, health/outlier state, hooks,
  metrics, config write tracking, ensemble plan caching, and stream capacity.
- `src/inference_queue.rs` mixes six concerns: priority queueing, batch
  formation, dispatch/retry, outlier state, health checking/recycling, and
  stream admission. `src/http/handlers/stream.rs` is roughly 5.5k lines and
  mixes client framing, deadlines, ensemble execution, callbacks, metrics, and
  auth/rate-limit re-checks.
- `src/request_context.rs` T1 `RequestContext` mixes transport identity,
  authentication (`principal`), tracing (`trace_cx`), and semantic protocol
  (`api_protocol`). T2 model/version resolution exists only as function
  arguments; there is no resolved-request type. At least seven sites build
  `pb::RequestMeta` independently, re-deriving headers, trace injection,
  timestamps, sequence ids, client IP, and request id.
- `src/http/state.rs` `AppState` has 15 public fields and is referenced from
  handlers, gRPC, and ensemble code (117 `State<Arc<AppState>>` uses across 12
  handler files). `src/ensemble/*` imports `crate::http::state::AppState`, so
  domain/application logic depends on the HTTP composition type.
- Layering inversions already exist: `client-protocol -> transport`,
  `worker -> http`, `ensemble -> http + worker`, and `registry -> server`.
  `http`, `server`, and `grpc` each assemble overlapping state.
- Error mapping is duplicated across four tables (`http_status`,
  `error_type`, gRPC status, gRPC code) for 24 `AppError` variants; worker
  status is stringly (`"Ok"`, `"Error"`, `"Streaming"`, `"FinishStreaming"`).
- Configuration precedence is re-applied at five call sites, `ModelTunables`
  has three hand-maintained parallel maps (`apply_to`, `merge_from`,
  `overridden_paths`), and unknown fields are silently accepted in server and
  model YAML.
- The intended seams are dead or incomplete: `src/transport/mod.rs`
  `WorkerTransport` has no implementation and is not dyn-compatible;
  `protocol::mount()` is a no-op; `worker/protocol.rs` retains unused JSON
  message structs.

The cost is not one large file. It is that every new protocol or backend must
enter through the same God objects, and there is no mechanical rule preventing
transport concerns from leaking into domain code. The backend contract
([worker backend contract](2026-11-10-pluggable-worker-backend-contract.md)) and
the client-protocol codec registry ([protocol codec
IR](2026-11-10-protocol-adapter-ir.md)) define the two new axes; this note
defines the structure they plug into.

## Decision

### Goal and non-goals

Target: a hexagonal core with explicit inbound/outbound ports, a typed and
immutable layered request context, and a single composition root. The 0.9.0
slice lands the inside boundaries and the first adapters; the physical crate
split follows once the interfaces stop moving. 0.9.0 adds only the two worker
crates required by the backend contract (`lite-server-worker-protocol` and
`lite-server-worker`); the core crate stays `lite-server` and its public API
remains source-compatible.

Non-goals: a DI container, a trait for every component, compile-time typestate
for request lifecycles, runtime plugin ABIs, a fake clock everywhere, a rewrite
of the test suite, or micro-crates per file.

### Vocabulary

- **transport** — HTTP, gRPC, WebSocket, HTTP/2, ZMQ.
- **client protocol** — native, KServe/Triton, OpenAI; inbound codecs.
- **worker protocol** — the `liteserver` protobuf plus handshake between core
  and worker.
- **backend runtime** — Python, Rust, external.

These terms are used consistently across the four proposals. The worker wire
crate is `lite-server-worker-protocol` (not `lite-server-protocol`), and the
client-side crate is `client-protocol`.

### Dependency rule

Inside the hexagon:

```
  transport adapters (http / grpc)
              │
              ▼
  client-protocol codecs (native / KServe / OpenAI)
              │
              ▼
  application use cases  ───────►  outbound ports
              │                          ▲
              ▼                          │
             domain                      │
                         worker runtime / transport / repo / metrics
```

- **domain** — value objects, model/version identity, capabilities, queue and
  routing policies, ensemble plan model, domain errors. No `axum`, `tonic`,
  `zmq`, or transport-shaped JSON.
- **application** — use cases (`infer`, `stream`, `model_lifecycle`, `admin`),
  orchestration (auth/rate-limit/deadline/retry ordering), the boundary IR
  (`InferEnvelope`/`InferOutput`), and the port traits. No
  `axum`/`tonic`/`zmq` types. Async belongs here; domain logic stays synchronous
  and testable.
- **ports** — narrow traits consumed by application code and implemented by
  adapters. A port is defined next to its consumer, not next to its adapter.
- **client-protocol codecs** — pure inbound adapters (`native`, `KServe`,
  `OpenAI`) that translate wire data into the IR. They have no `axum`/`tonic`
  dependency and return neutral `ProtocolResponse`/`ProtocolFrame` values.
- **transport adapters** — HTTP and gRPC. They parse the wire, build `T1`, call
  the codec, and render the codec's neutral output to axum/tonic responses.
- **outbound adapters** — worker runtime, worker transport, repository,
  metrics, telemetry. They implement ports and never depend on HTTP/gRPC.
- **app** — the composition root. It constructs concrete adapters, owns the
  codec registry, wires the ports, starts transports, and owns the process
  lifecycle. Nothing depends on `app`.

The existing T1/T2 split in `src/request_context.rs` is the seed of this model;
the proposal extends it rather than introducing a parallel context system.

### Layered context

Use typed, immutable contexts. Each field has one owner; each layer is built
once and never written back.

| Layer | Type | Owner | Contents |
|---|---|---|---|
| L0 | `AppDeps` / `App` | composition root | config, registry, queue, worker supervisor, telemetry, admission. Dependency handles, not request data. |
| L1 | `ConnectionContext` | transport adapter | transport kind, peer address, TLS principal, connection id. |
| L2 | `RequestContext` (T1) | transport middleware | `RequestId`, client IP, principal, `TraceContext`, admission class, received-at. Immutable; no semantic protocol. |
| L3 | `ResolvedRequest` (T2) | request resolver | protocol id, `ModelId`, `VersionId`, route, resolved model config, capabilities, policy decision, hints, `InferEnvelope` from `application::ir`. Built once after codec decode plus auth/rate-limit/model resolution. |
| L4 | `ExecutionContext` (T3) | queue/stream dispatcher | deadline, cancellation token, queue handle, worker id, attempt, stream id. Per attempt/stream; the cancellation token is the only shared mutable handle. |
| L5 | `ResponseContext` (T4) | response encoder | status, media type, headers, usage, finish reason. |

Rules:

- Layers are values, not service locators. `AppDeps` is constructor-injected
  into use cases; it is never handed to domain code as a bag of services.
- Codec decode happens before T2 resolution: the body carries the model for
  OpenAI, so the resolver combines the decoded envelope, the path, and policy
  into T2. T2 is never patched after construction.
- The IR, the `ProtocolCodec` trait, the registry, and `CanonicalError` live
  in the leaf `client-protocol` crate; application code and the codec crates
  depend downward on it. The module-level ownership stays as described here;
  the physical home is the crate.
- Overlays are explicit: `RequestContext::with_principal`, `ResolvedRequest`
  is produced by one resolver, `ExecutionContext` is per attempt. No
  `&mut Ctx` across an `await`.
- `axum::http::Extensions` and tonic extensions stop at the transport adapter.
  They are never the internal context. Known semantics are typed fields; an
  extension bag is allowed only at an API/storage boundary, with validation.
- Per-protocol mutable state (chat tool loops, SSE parser state, stream
  aggregation) lives in the codec/stream state object, not in the shared
  request context.
- Typed identifiers (`RequestId`, `ModelId`, `VersionId`, `WorkerId`,
  `StreamId`, `RouteId`, `SequenceId`) with validating constructors at the
  boundary; do not brand every string.
- Lifecycle state is a closed enum plus a transition function, with
  cancellation/cleanup on `Drop`. Deep typestate is deliberately not used:
  long-lived async entities cross task boundaries where type-level state fights
  ownership.

One `RequestMeta` builder converts T1 + T2 + T3 into the worker wire message.
No handler, gRPC RPC, or stream loop assembles it independently.

### Ports and adapters

Inbound:

- `ProtocolCodec` — pure wire decode/encode, detection, neutral response and
  stream frames, error rendering, capability projection (see [protocol adapter
  IR](2026-11-10-protocol-adapter-ir.md)). Transport adapters render its neutral
  output to axum/tonic.
- `CapabilitySet` — the single capability type shared by the worker handshake,
  the codec registry, `/v2` advertisement, and `/v1/models`.
- Application services are concrete structs, not traits, unless multiple
  implementations are real. `InferUseCase`, `StreamUseCase`,
  `ModelLifecycleUseCase`, and `AdminUseCase` own orchestration.

Outbound:

- `WorkerRuntime` — launch spec, handshake decoding, capability negotiation
  (see [worker backend contract](2026-11-10-pluggable-worker-backend-contract.md)).
- `ModelRepository` — scan, load/unload artifacts, version discovery.
- `MetricsSink` / `TelemetrySink` — request metrics, spans, audit.
- `Clock` / `IdGenerator` — injected only where deterministic tests need them,
  not as a blanket abstraction.
- `WorkerTransport` — the object-safe external-backend seam, deferred to 0.10.
  0.9.0 keeps the concrete `WorkerZmqClient` in `InferenceQueue`; the
  architecture gate records that edge as an explicit exception. This is the
  [worker backend contract](2026-11-10-pluggable-worker-backend-contract.md)
  boundary, not a 0.9.0 refactor.

Port traits stay narrow and consumer-defined (the Go-style interface
segregation lesson): a fake should implement only what the consumer reads.
There is no `AppState`-shaped god trait. The composition root uses concrete
types; `Arc<dyn Port>` is reserved for control-plane seams and test doubles,
while the hot inference path may stay concrete/generic to avoid dispatch cost.

### Error boundaries

Split errors by the layer that produces them:

- `DomainError` — not found, not ready, version conflict, invalid model spec,
  unsupported capability, invalid transition.
- `ApplicationError` — queue full, deadline, backend unavailable/failure,
  rate limited, unauthorized, validation rejected by policy.
- `TransportError` — body too large, unsupported media type, malformed wire
  frame, missing route.
- `CanonicalError` — the single protocol-neutral wire value.

One `ErrorMapping` table maps a canonical error to HTTP status, machine code,
OpenAI/KServe error type, gRPC status, and retryability. Adding an error
variant touches one table plus one constructor, not four match blocks.
`AppError::Python` becomes a backend-neutral `BackendError`. Worker status
becomes a `WorkerStatus` enum/newtype instead of `"Ok"`/`"Error"` strings.

0.9.0 freezes the existing 0.8 HTTP/gRPC status and code mapping: the split and
the table consolidation are internal. `DomainError`/`ApplicationError`/
`BackendError` convert into `CanonicalError`, which remains the wire value. Any
status/code change needs a migration note and an explicit release decision.

Panic containment lives at the transport and worker boundaries; domain and
application paths stay panic-free. `anyhow` is not allowed to cross a port.

### Configuration

Resolve configuration once, at composition:

```
RawConfig (serde)
  → ResolvedConfig (validated, defaults applied, source provenance)
  → ResolvedModelConfig (per model/version, model_defaults applied once)
```

- One resolver owns precedence; use cases receive resolved slices, not the
  global `Config`.
- `ModelTunables` becomes table-driven; delete the three parallel
  `apply_to`/`merge_from`/`overridden_paths` maps or derive them from one
  definition.
- Unknown server/model keys are logged once per key in 0.9.0 and startup
  continues; strict rejection starts in 1.0. This preserves 0.8 configs and
  `.lma` artifacts while making typos visible. The warning names the file, key,
  and source. A future `backend:` typo is visible without refusing to boot.
- Discovery is backend-aware: `model.py` is a Python-adapter detail, not a
  domain rule.

### Physical structure

Target workspace, grouped by capability (not one crate per module):

```
crates/
  client-protocol/   # IR, ProtocolCodec, CodecRegistry, CanonicalError
  codec-native/      # pure codecs (no axum/tonic/zmq)
  codec-kserve/
  codec-openai/
  worker-protocol/   # worker wire types + handshake
  worker-sdk/        # contexts, wire, senders, routes
  worker-backend/    # Backend/ChatBackend and callbacks
  worker-runtime/    # ZMQ loop, dispatch, reference backend
  testkit/           # fakes, scripted worker, contract harness
facades/
  lite-server-worker*/  # public facades for published imports
```

The core (`lite-server`) remains one crate through 0.9.0: `engine`,
`transport-http`, and `transport-grpc` are still modules until the ports
stabilize in Phase 7. The worker and codec axes are already physical crates;
`lite_server::...` and the public worker crate names are facades that re-export
the short-named internal crates. The remaining physical crates are extracted
after the ports stabilize, with a deprecation cycle for any moved public type.
`pub(crate)` is the default visibility. A generated module graph is checked in
and freshness-gated in CI, following the deepseek-harness module-graph pattern.

### Enforcement and testing

- `tools/check_architecture.py` (or a cargo test) parses `use crate::` edges
  against an allowlist and fails on forbidden edges:
  `domain/application -> axum|tonic|zmq`,
  `client-protocol -> axum|tonic|transport-*`, `worker -> http`,
  `ensemble -> http`, `registry -> server`. `InferenceQueue -> WorkerZmqClient`
  is a documented 0.10 exception until the external-backend port lands.
- Context invariants are tests: T1 has no `api_protocol`; T2 is built once;
  exactly one `RequestMeta` builder; no context write-back; no transport types
  in application signatures.
- Handler thinness is a test/review rule: handlers do not call
  `registry`/`queue`/`worker` directly; they invoke use cases.
- `testkit` provides an object-safe in-memory worker transport, a scripted
  worker/handshake, recording metrics, and protocol conformance helpers.
  Application tests use fakes, not real ports or processes.
- Existing e2e and byte-snapshot tests remain the behavior gate; the
  architecture work is behavior-preserving.
- Wire outputs use snapshot tests (`expect-test`-style); adding a protocol or
  error variant updates a snapshot rather than scattering asserts.

### Staged slices

**A. 0.9.0 prerequisites (behavior-preserving)**

1. Move `AppState` out of `http` into `app`; introduce narrow `InferenceDeps`
   for ensemble execution; remove `ensemble -> http`.
2. Add `ResolvedRequest` (T2) and `ExecutionContext` (T3); move
   `api_protocol` out of T1; consolidate `RequestMeta` construction into one
   builder.
3. Move `InferEnvelope`/`InferOutput` and the `ProtocolCodec` trait into the
   leaf `client-protocol` crate; move the protocol codecs into the pure
   `codec-native`/`codec-kserve`/`codec-openai` crates. Transport adapters
   render neutral codec output.
4. Introduce `InferUseCase`/`StreamUseCase` wrappers around the current logic;
   handlers become transport adapters. This is a strangler seam first, not a
   rewrite.
5. Define the first outbound ports (`WorkerRuntime`, `ModelRepository`,
   `MetricsSink`) and wrap the existing implementations. Keep `WorkerTransport`
   deferred to 0.10; `InferenceQueue` retains the concrete client as a gate
   exception.
6. Add `testkit` with a scripted worker/handshake and codec contract harness;
   use it in new tests.
7. Add the two worker crates (`lite-server-worker-protocol`,
   `lite-server-worker`) without moving existing public types; keep re-exports.
8. Add the architecture gate.

**B. 0.9.0 feature work**

Client-protocol codecs, transport adapters, the Rust worker, and the OpenAI
path consume the ports and contexts from A. New code must not add direct
`AppState`/`WorkerManager` dependencies.

**C. 0.9.x**

Split `do_infer`, `stream.rs`, and `lifecycle.rs` at the seams exposed by A;
collapse the error-mapping tables; finish the config resolver and tunable table.

**D. 0.10+**

Split `InferenceQueue`, `WorkerManager`, and the ZMQ actor along their existing
concerns; extract the remaining physical crates with a deprecation cycle for
moved public types; enforce the module graph in CI.

PR-level execution and dependency order: [0.9.0 work
breakdown](../process/2026-11-10-0-9-0-work-breakdown.md).

## Alternatives considered

**Single-crate module boundaries only.** Rejected: without a dependency gate
or crate boundary, the existing inversions (`client-protocol -> transport`,
`ensemble -> http`, `worker -> http`) will re-form. The hexagonal target makes
the rule enforceable.

**Big-bang rewrite into the target workspace.** Rejected: 67% of the 108k
lines are tests, and the request path is load-bearing. A staged strangler with
behavior-preserving slices is the only credible path.

**Generic `AppState<Registry, Queue, ...>` dependency injection.** Rejected:
viral generic bounds, monomorphization churn, and test setup cost. Concrete
composition plus narrow `Arc<dyn Port>` seams covers the real variation.

**Task-local ambient context.** Rejected for domain/application code: it is
invisible, it does not cross `tokio::spawn` or blocking threads without
wrapping every boundary, and it creates a second source of truth. The typed
immutable context is passed explicitly; task-locals, if ever used, stay in
transport middleware for logging correlation only.

**One internal extensions map.** Rejected: it becomes an untyped second API
and defeats the "one owner per field" rule. An extension bag is allowed only at
an inbound API boundary, with validation and typed conversion.

**Compile-time typestate for request lifecycle.** Rejected: long-lived async
requests cross task boundaries and cancellation paths; enum states plus
`Drop`-based cleanup (the vLLM calibration) are enough.

**One god port trait per subsystem.** Rejected: wide traits are hard to fake
and hard to implement (the OpenSandbox `SandboxService` lesson). Ports are
narrow and consumer-defined.

**Triton-style global manager singletons or `dlopen` backend ABI.** Rejected:
global state defeats testability, and a C ABI with refcounted objects is
disproportionate for a process-oriented Rust server. Process + protobuf remains
the backend boundary.

**Micro-crates per module.** Rejected: compile orchestration and API churn
without architectural benefit. Crates are grouped by capability.

## Verification

- The dependency gate passes: domain/application do not depend on
  `axum`/`tonic`/`zmq`; `client-protocol` does not depend on
  `axum`/`tonic`/transport crates; worker/ensemble do not depend on `http`;
  registry does not depend on `server`. `InferenceQueue -> WorkerZmqClient` is
  the documented 0.10 exception.
- T1 is immutable and transport-scoped; T2/T3 are built once; exactly one
  `RequestMeta` builder exists; no `api_protocol` field remains in T1. The IR
  lives in application and codecs depend downward.
- HTTP/gRPC handlers only translate transport and invoke use cases; no handler
  reaches `ModelRegistry`, `InferenceQueue`, or `WorkerManager` directly.
- Application use cases are unit-tested with testkit fakes; the core suite no
  longer needs a real ZMQ endpoint or spawned process for those tests.
- Adding an error variant touches one canonical mapping table; adding a
  protocol requires one codec plus a transport adapter only if it introduces a
  new transport, plus port registration.
- Configuration has one resolver and one precedence path. In 0.9.0 unknown
  server/model keys warn once and startup continues; strict rejection is a 1.0
  change. `ModelTunables` has no hand-maintained parallel maps.
- Existing e2e, serial, and byte-snapshot tests pass unchanged; the native hot
  path shows no benchmark regression; 0.8 HTTP/gRPC status and code mappings are
  frozen in 0.9.0.
- The `lite-server` crate's existing public API remains source-compatible; the
  two worker crates are additive and re-export the stable surface.
- The architecture guide documents the layer table, context ownership, port
  list, "how to add a protocol", and "how to add a backend".
- Dead seams: `protocol::mount` is replaced by the app-owned codec registry;
  unused JSON worker structs are deleted; `WorkerTransport` is explicitly
  deferred to 0.10 and allowlisted by the gate, not left as an undocumented
  unused trait.

## Consequences

- **Refactor churn and merge conflicts.** The request path is under active
  feature work. Mitigation: land A as small behavior-preserving slices, keep
  mechanical moves in separate commits, and let new feature code adopt the
  seams first.
- **Over-abstraction.** "Full hexagonal" can become ceremony. Mitigation:
  narrow consumer-defined ports, concrete types inside the hexagon, and no
  trait unless a second implementation or a test double is real.
- **Performance.** Extra `Arc` clones, dynamic dispatch, and context layers can
  regress the hot path. Mitigation: concrete/generic hot path, `Arc<dyn>` only
  for control-plane seams, and the existing benchmark gate.
- **Partial migration limbo.** Old and new paths can coexist indefinitely.
  Mitigation: the dependency gate blocks new violations, and slice C removes
  the old direct paths.
- **Context duplication.** Two context systems (old `RequestContext` and new
  layers) could drift. Mitigation: extend the existing T1/T2 model, one owner
  per field, and invariant tests.
- **Test migration cost.** Moving 67% test code into the new seams is larger
  than the production refactor. Mitigation: add seams first, migrate tests
  incrementally, and keep e2e as the behavior oracle.
- **Crate-split compile time.** Many crates can slow the build. Mitigation:
  group by capability, extract only the stable boundaries, and measure.
- **Public Rust API drift.** Moving public types or renaming crates is a semver
  break. Mitigation: 0.9.0 adds only the two worker crates, keeps
  `lite_server::...` re-exports, and extracts the rest with a deprecation
  cycle.
- **Config warn-only window.** Typos remain non-fatal in 0.9.0. Mitigation:
  log once per key with file/key/source, surface the warning in
  `/v2/server/config`, and make 1.0 rejection a documented milestone.
- **WorkerTransport deferral drift.** The concrete client can outlive its
  intended window. Mitigation: the gate allowlists the edge explicitly, and the
  external-backend slice removes it in 0.10.
- **Ownership ambiguity.** Without a written layer table, reviewers disagree.
  Mitigation: the note's table is the authority; update it in the same change
  that moves a responsibility.

## Implementation notes

- **The three convergence decisions shipped in their strict form.** Handler
  thinness fully converged: production HTTP and gRPC handlers contain zero
  direct `ModelRegistry`/`InferenceQueue`/`WorkerManager` accesses — every
  entry point routes through a use case (68f5307, d6e543e, 3f2baba, 73b6591,
  804e2f8). Exactly one meta builder exists: ensemble `build_step_meta`
  converged into `build_request_meta` (c761f65). `RouteSpec` mounting is real:
  data-plane routes are declared by codecs and mounted through a transport
  handler table (d92c340), not a no-op `protocol::mount`.
- **`WorkerTransport` landed early.** Planned here as deferred to 0.10, the
  object-safe seam shipped in 0.9.0: the queue now consumes
  `Arc<dyn WorkerTransport>` (2623d28), so the allowlisted
  `InferenceQueue -> WorkerZmqClient` exception no longer exists.
- **`AppError::Python` became `AppError::Backend`, not `BackendError`.** The
  rename shipped as a backend-neutral variant (341782f); `BackendError` is the
  worker-sdk error type, a different surface. Error rendering split as
  designed: codecs own `CanonicalError -> ProtocolErrorResponse`
  (`encode_error` in `client-protocol`), transport adapters own the wire write
  (`render` in `transport-http`, gRPC status mapping in `transport-grpc`).
