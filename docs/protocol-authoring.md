# Protocol Authoring Guide

[中文版](zh/protocol-authoring.md)

This guide is for adding a client protocol (a new wire family) to
lite-server. The protocol layer is transport-free: a codec decodes bytes into
the boundary IR, encodes the IR back to a neutral response, and the HTTP,
WebSocket, h2, or gRPC adapter renders the result. See
`crates/client-protocol/src/ir.rs` for the contract types; the core's
`engine::application::ir` re-exports them for existing paths.

## 1. Choose the ownership boundary

The server owns the protocol's wire semantics: request validation, status and
error bodies, framing, and terminal markers. A backend owns model semantics:
templates, tokenization, guided decoding, and generation.

If the new protocol is a thin pass-through, keep it as a worker-side helper.
If the server should validate and advertise the surface, add a typed IR
payload and a codec.

## 2. Add the IR payloads

Add variants to `EnvelopePayload` and `OutputPayload` in
`crates/client-protocol/src/ir.rs`. Use typed values when the server owns the
shape; keep `Bytes` when the body is opaque and zero-copy.

Shared contracts used by both the core and backend SDKs belong in
`crates/worker-protocol`, re-exported by `client-protocol` and
`application::ir`.

## 3. Implement `ProtocolCodec`

Create a `crates/codec-<name>` crate (the built-ins are `codec-native`,
`codec-kserve`, and `codec-openai`) and implement:

- `protocol()` — the `ClientProtocol` value.
- `detect(path, headers, body)` — return `Some` only for a strong signal.
  Registration order is detection precedence; the native codec is the final
  fallback. Never infer the protocol from a body shape another codec also
  accepts.
- `decode(body, meta)` — validate and return `InferEnvelope`. Take `Bytes`, not
  `&[u8]`, so opaque payloads stay zero-copy. Every rejection is a
  `CanonicalError` with a stable `type`, `code`, and (when applicable) `param`.
- `encode(output)` — return a neutral `ProtocolResponse`. Do not write HTTP.
- `encode_error(error)` — the protocol's error envelope.
- `stream_frames()` — a `StreamCodec` for start/chunk/end/error frames.
- `capabilities()` — the protocol flags, not the backend's capabilities.
- `routes()` — only when the registry mounts the paths; otherwise mount the
  transport handler in `create_routes` and return an empty list.

Register the codec in `transport_common::codec_registry()` (defined in
`crates/transport-common/src/state.rs`, re-exported as
`protocol::codec_registry()`) in precedence order.

## 4. Wire the transport adapter

Handlers select the typed path by an explicit capability or endpoint, never by
the request shape. Unsupported combinations must return an explicit
`501`/`400` before dispatch.

Error responses go through `protocol::render`, which selects the codec's
`encode_error`. Do not build an error envelope in a handler.

Streaming transports render `ProtocolFrame` values through
`http/protocol_adapter.rs`; SSE/WS/h2/gRPC differences live there, not in the
codec.

## 5. Tests

Every codec change carries:

- `insta` snapshots for the success and error bodies (see
  `crates/client-protocol/tests/error_bodies.rs`);
- decode rejection tests for each validated parameter;
- detection precedence tests through `CodecRegistry`;
- a truncated/mutated-body test that asserts the parser returns errors and
  never panics;
- golden stream frames when the protocol has a streaming shape;
- a conformance fixture under `tests/parity/` when the protocol crosses the
  worker boundary.

Frozen status/code/body mappings are release contracts: change them only with
a migration note and an updated snapshot.
