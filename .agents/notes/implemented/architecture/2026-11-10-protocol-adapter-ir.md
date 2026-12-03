# Agent Note: Protocol adapter IR and registry

Status: implemented

## Problem

The northbound protocol surface is not actually pluggable. Only error rendering
has a seam:

- `src/protocol/mod.rs` defines `ApiProtocol { Legacy, Kserve, OpenaiCompact }`,
  `CanonicalError`, and `render`; `protocol::mount()` is a no-op.
- Request de-framing lives in the `ApiBody` extractor and `RequestBody { Json,
  Raw, TritonBinary }` in `src/http/handlers/mod.rs`; KServe binary responses
  live in `src/http/kserve.rs`.
- `src/protocol/detect.rs` has a header/path prefilter and an envelope probe,
  not a registry.
- OpenAI routing and SSE wrapping live in
  `src/http/handlers/openai_compact.rs` and `src/http/handlers/stream.rs`
  (`SseFrameStyle`), while the semantic translation lives in
  `python/lite_server/helpers/openai.py`.
- WS, h2 bidi, and gRPC each have their own frame loop; protocol differences
  leak into handlers.

Adding a protocol today means touching the extractor, `run_infer`, the
streaming handlers, the gRPC handlers, the error renderer, and route mounting.
There is no canonical request/response object, so every new combination
re-implements framing and error semantics, and there is no single place to
enforce capability or conformance.

## Decision

### IR

Introduce a boundary IR, not a universal DOM:

```
InferEnvelope {
  Native { payload: Bytes, content_type },
  Kserve { head: Bytes, tail: Bytes, ... },
  OpenAiChat(ChatRequest),
}
InferOutput {
  Native/Kserve(raw bytes or JSON),
  OpenAiChat(ChatResponse),
}
```

Native and KServe keep the original `Bytes`; the IR is a typed view, not a copy
or a `serde_json::Value` round-trip. OpenAI is the one protocol that is
canonicalized, because the server owns its validation and response shape. Each
envelope carries the request context (model, version, protocol, stream,
deadline, headers) and a payload schema version.

The IR lives in `lite-server-application` (`application::ir`), not in the
inbound adapter crate. Application/worker code depends on the IR; codecs
implement the codec trait and depend downward. `ResolvedRequest` (T2) carries
the envelope. The ordering is: transport → T1 → codec detect/decode → envelope
plus model hint → resolver → T2 → admission → T3 → codec encode from T4.

### ProtocolCodec and transport adapters

One pure codec trait, registered in a closed registry:

```
trait ProtocolCodec {
  fn name() -> ClientProtocol;
  fn detect(path, headers, body) -> Option<ClientProtocol>;
  fn routes() -> Vec<RouteSpec>;
  fn decode(body, headers, cx) -> Result<InferEnvelope, CanonicalError>;
  fn encode(output, req) -> ProtocolResponse;      // neutral
  fn stream_frames() -> StreamCodec;               // neutral start/chunk/end/error
  fn encode_error(err) -> ProtocolErrorResponse;   // neutral
  fn capabilities() -> CapabilitySet;              // projection of the backend set
}
```

The codec has no `axum` or `tonic` types. `ProtocolResponse`, `ProtocolFrame`,
and `ProtocolErrorResponse` are transport-neutral values. Transport adapters
(`HttpProtocolAdapter` in `transport-http`, `GrpcProtocolAdapter` in
`transport-grpc`) convert them to axum/tonic responses; the dependency gate
forbids `client-protocol -> axum|tonic`.

- Registration is owned by `app`: it builds the codec registry and calls
  `client_protocol::register`; transport adapters mount the returned
  `RouteSpec`s. `protocol::mount()` (currently a no-op) is replaced by this
  seam; there is no global mutable registry.
- Built-in codecs: Native (legacy JSON/raw), KServe/Triton HTTP (binary tensor
  extension, `generate`/`generate_stream`), OpenAI (`/v1/*`).
- Detection precedence stays explicit: a strong header wins, then a path prefix,
  then the KServe envelope probe; the existing T1/T2 logic moves behind the
  KServe codec with its tests.
- The custom LiteServer gRPC service is adapted by a gRPC transport adapter. The
  Triton `inference.GRPCInferenceService` façade remains deferred.

### Capabilities and explicit degradation

- A backend advertises the protocols it can serve through the single
  `CapabilitySet` defined by the [layered context
  note](2026-11-10-layered-request-context-and-seams.md); see also the [worker
  backend contract](2026-11-10-pluggable-worker-backend-contract.md).
- The registry validates backend × protocol × stream support at load time using
  that set; an unsupported request returns the protocol's own error shape with
  an explicit status (`400`/`501`; gRPC mapping included).
- Codecs project the capability set for `/v2` advertisement, model metadata,
  `/v1/models`, and the protocol documentation. There is no parallel
  `ProtocolCapabilities` schema.

### Streaming

- One stream state machine; each codec supplies neutral frames:
  - Native: `data: <chunk>` + `[DONE]` (existing).
  - Triton generate: full JSON per chunk, no `[DONE]` (existing).
  - OpenAI: `data: {json}` chunks, optional usage chunk, in-band error events,
    `[DONE]`.
- WS, h2 bidi, and gRPC continue to use the same worker
  `StreamRequest`/`StreamResponse` frames; the codec owns the neutral frame
  shape and the transport adapter writes the wire bytes. Keepalive, deadline,
  idle timeout, cancellation, and terminal-error semantics remain core behavior,
  not per-handler copies.

### Errors

`CanonicalError` stays the single protocol-neutral error value. Every codec
renders it into a neutral error response; the transport adapter writes it.
Transport status and retry metadata are shared. Streaming errors after headers
are sent remain in-band per protocol, as they are today. 0.9.0 freezes the
existing 0.8 HTTP/gRPC status and code mapping: the error-table consolidation
is an internal refactor, not a wire change.

### Zero-copy and compatibility

- The Native and KServe paths must remain byte-identical: the legacy output
  snapshots and the existing Triton/KServe tests are the gate.
- No payload copy is introduced on the hot path; the IR borrows `Bytes`.
- OpenAI canonicalization is the only new allocation, and it is bounded to the
  `/v1` path.

### Scope boundary

The custom LiteServer gRPC service is adapted by a gRPC transport adapter in
0.9.0. The Triton `inference.GRPCInferenceService` façade is deliberately
deferred: it is a second transport surface, and doing it before the IR settles
would double the migration. External backend adaptation is deferred for the
same reason.

PR-level execution and dependency order: [0.9.0 work
breakdown](../process/2026-11-10-0-9-0-work-breakdown.md).

## Alternatives considered

**Keep adding independent handlers (status quo).** Rejected: each protocol
duplicates parsing, routing, streaming, and error mapping; the combinations are
not testable and capability checks have no single owner.

**Use the OpenAI schema as the internal request model.** Rejected: it couples
the core to one ecosystem's vocabulary and forces native/KServe traffic through
a translation it does not need. The IR keeps protocol-specific types at the
adapter/backend boundary; this is the same lesson as vLLM's Rust frontend.

**A fully materialized tensor/DOM IR.** Rejected: it copies payloads and
destroys the existing zero-copy path, which is a core performance property. Use
`Bytes` plus typed views.

**Dynamic protocol plugins (`dlopen`, WASM).** Rejected for 0.9.0: compile-time
adapters plus a registry cover the stated protocols without an ABI, sandbox, or
version-negotiation surface. Revisit only when third-party protocols are a real
requirement.

**Content-Type-only dispatch.** Rejected: protocol identity also depends on path
and body shape (`/v1/*`, KServe envelope, Triton binary header). Detection is an
adapter concern, not a MIME lookup.

**One giant trait that also translates model semantics.** Rejected: wire,
framing, error, and capability rules are server concerns; chat-to-tensor and
tokenization are model semantics that belong to the backend SDK. Mixing them
makes every protocol change a backend change.

**Return axum/tonic responses from the codec trait.** Rejected: it makes
`client-protocol` depend on the transport layer, violates the dependency rule,
and prevents one codec from serving both HTTP and gRPC. The codec returns
neutral `ProtocolResponse`/`ProtocolFrame` values; transport adapters render
them.

**Implement the Triton gRPC façade in 0.9.0.** Deferred: it is valuable for
ecosystem compatibility, but it is a second transport over the same IR.
Stabilize the IR and the conformance kit first.

## Verification

- Native and KServe behavior is byte-identical; the existing snapshots and
  Triton/KServe tests pass unchanged.
- Adding a built-in or a documented extension protocol requires one codec plus
  a transport adapter only if it introduces a new transport, with no edits to
  `InferenceQueue`, worker management, or the generic streaming loop.
- The IR lives in `lite-server-application`; `client-protocol` contains no
  axum/tonic types. The dependency gate enforces both.
- The app-owned codec registry is the only protocol registration point
  (transport adapters mount its `RouteSpec`s; core health/admin routes stay in
  `create_routes`); no handler contains a protocol-specific branch that belongs
  to a codec.
- Unsupported backend × protocol × stream combinations fail at load or return
  the protocol's explicit error, never an opaque 500.
- 0.9.0 preserves the 0.8 HTTP/gRPC error status and code mapping; only the
  internal rendering tables change.
- Conformance: `openai-python`, `tritonclient.http`, golden SSE/WS/h2 frames, and
  fuzz inputs for Triton binary/KServe/OpenAI bodies run in CI.
- A protocol authoring guide documents the trait, the IR, the error and stream
  contracts, and capability advertisement.
- No regression in the native hot-path benchmark.

## Consequences

- **Over-abstraction.** A trait with too many mandatory methods becomes harder
  than the handlers. Keep the required surface small and let adapters opt into
  streaming and error specifics.
- **Zero-copy regression.** It is easy to accidentally materialize JSON in the
  adapter. The byte-identical snapshots plus a benchmark gate are mandatory.
- **Streaming semantic drift.** Legacy, Triton generate, and OpenAI differ in
  `[DONE]`, error placement, and close semantics. Golden tests must encode each
  difference, not average them.
- **Capability/cardinality.** A protocol enum is bounded; do not turn protocol
  names into open-ended metric labels.
- **Route conflicts.** Protocol prefixes (`/v2`, `/v1`, native paths) and custom
  `@route` tails can collide. Registration must preserve the existing
  reserved-path rules.
- **Scope creep into the gRPC façade or external backends.** Both are deferred;
  the note should be updated, not silently expanded.
- **Codec/transport conversion layer.** Splitting neutral frames from transport
  rendering adds a small conversion step. Keep it allocation-free on the hot
  path and benchmark the native/KServe route.
- **IR ownership drift.** The IR can slide back into the inbound adapter crate.
  The dependency gate and the application-owned IR are the guard.
- **Migration cost.** Moving existing KServe/OpenAI code is a behavior-preserving
  refactor with a large test surface. Land it in reviewable slices behind the
  existing tests.

## Implementation notes

- **`CodecRegistry` placement moved from `app` to `transport-common`.** The
  proposal gave registration to the composition root; shipped, the registry
  type lives in `client-protocol` (`ir.rs`) and is built and held by
  `transport-common` (`state.rs`, `Arc<CodecRegistry>` in the shared state) —
  an accepted placement, since both transports consume it and `app` stays a
  thin composition root.
- **Route mounting is real, not a no-op.** `protocol::mount` was replaced by
  codec-declared `RouteSpec`s mounted through a transport handler table
  (d92c340); core health/admin routes stay in `create_routes` as planned.
- **The IR lives in `client-protocol`; the application layer is a module, not
  a crate.** The Verification bullet below names `lite-server-application`;
  shipped, the IR sits in the leaf `client-protocol` crate and the use cases
  live in `engine`'s `application` module (`crates/engine/src/application/`),
  which depends downward on `client-protocol`. The layering rule is unchanged.
