# Agent Note: OpenAI protocol as a first-class server surface

Status: implemented

## Problem

The `/v1` surface is a thin forwarder, not a protocol implementation.
`src/http/handlers/openai_compact.rs` parses only `model` and `stream`, then
calls the generic infer/stream path; `python/lite_server/helpers/openai.py`
builds the OpenAI response shapes inside the worker. The helper is minimal:
`build_chat_response` returns content and `finish_reason` but no `usage`;
`build_chat_chunk` emits only a content delta (no role, tool calls, or usage);
there is no tool-calling, structured-output, or logprob support. `/v1/models`
is a name list without stable model metadata.

This is inconsistent with the 0.9.0 direction: the server should own protocol
semantics, and backends should opt into a typed contract (see [protocol codec
IR](../architecture/2026-11-10-protocol-adapter-ir.md), [worker backend
contract](../architecture/2026-11-10-pluggable-worker-backend-contract.md), and
[layered request context](../architecture/2026-11-10-layered-request-context-and-seams.md)).
Today every model that wants OpenAI compatibility must re-implement validation,
streaming shapes, usage, and error conventions in its own worker.

## Decision

### Ownership split

- **Server owns:** route mounting, request validation/normalization, media and
  SSE framing, `[DONE]`, keepalive, usage formatting, finish reasons, OpenAI
  error objects, `/v1/models`, and the in-band stream-error convention.
- **Backend owns:** chat template, tokenization, tool parsing, guided
  decoding/structured-output enforcement, and the actual generation. It receives
  a typed `ChatRequest` and returns a `ChatResponse` or a stream of chunks
  carrying content, tool calls, finish reason, usage, and optional logprobs.

The server never tokenizes and never guesses a usage count. A backend that
advertises `openai.chat` must also advertise `usage_reporting` and return
prompt/completion token counts; load-time validation rejects the combination
otherwise.

### Opt-in capability and compatibility

- The single `CapabilitySet` defined by the [layered request
  context](../architecture/2026-11-10-layered-request-context-and-seams.md)
  gains `openai { chat, completions, embeddings, stream, tools,
  structured_outputs, logprobs, usage_reporting }`. The handshake, registry, and
  `/v1/models` projection reuse that one type.
- If a backend declares `openai.chat`, `/v1` requests are decoded into the typed
  `ChatRequest` IR and dispatched through the new path.
- If it does not, the existing thin-forward + `helpers/openai.py` behavior
  remains the fallback. This makes the migration opt-in and keeps existing
  models working for 0.9.x; the helper is deprecated and removed at 1.0.
- The path is selected by the explicit capability, never inferred from the
  request shape or the backend kind. The Python backend is the wire-behavior
  reference; the Rust worker must implement `ChatBackend` and advertise
  `openai.*` in 0.9.0 as part of the worker parity requirement. Only the
  authoring types differ.

### Endpoint scope for 0.9.0

In:

- `POST /v1/chat/completions` — unary and SSE.
- `POST /v1/completions` — unary and SSE.
- `POST /v1/embeddings`.
- `GET /v1/models` and `GET /v1/models/{model}` from the registry plus the
  capability manifest.

Out (deferred, documented):

- `/v1/responses`, audio/transcriptions/speech, batch, rerank.
- Anthropic/Cohere-compatible routes.
- `n > 1` fan-out in the first cut; the request registry can add it later
  without changing the IR's shape.

### Chat semantics

- Request: `messages`, `model`, `stream`, `stream_options.include_usage`,
  `temperature`, `top_p`, `max_tokens`/`max_completion_tokens`, `stop`, `seed`,
  `tools`, `tool_choice`, `parallel_tool_calls`, `response_format`
  (`json_object`/`json_schema`), `logprobs`/`top_logprobs`, and other
  non-semantic fields passed through to the backend.
- Response: `id`, `object`, `created`, `model`,
  `choices[{index,message,finish_reason,logprobs}]`, and
  `usage{prompt_tokens,completion_tokens,total_tokens}`.
- Streaming: the first chunk carries `delta.role="assistant"`; content and
  tool-call deltas follow; a final chunk carries `finish_reason`; when
  requested, a usage-only chunk follows; then `[DONE]`. SSE comments keep idle
  connections alive. Errors after headers are sent are in-band
  `{"error": {...}}` events, matching the OpenAI convention.
- `finish_reason` is a closed mapping: `stop`, `length`, `tool_calls`,
  `content_filter`; unknown backend values map to `stop` and are logged.
- Tool calls: the backend returns complete tool-call objects
  (id/type/function.name/arguments) or streaming deltas with stable indexes; the
  server serializes the OpenAI shape and validates `tools`/`tool_choice`
  structurally.
- Structured outputs: `response_format` is validated and forwarded; the backend
  enforces the schema. The server does not re-validate the generated JSON in
  0.9.0 (the backend is the authority), but a malformed non-stream response is
  an explicit backend error.
- Logprobs: forwarded when the backend reports them; absent otherwise, and the
  capability flag says whether to expect them.

### Model metadata

- `/v1/models` returns the registry's loaded models plus stable metadata (`id`,
  `object`, `created`, `owned_by`) from the capability manifest.
- `/v1/models/{model}` returns the OpenAI 404 shape for a missing model.
- Model names in the body remain the routing key; per-model auth and policies
  apply after resolution. No `/v1` route may bypass admission, access control,
  rate limiting, or deadlines.

### Errors and status

- One OpenAI error envelope (`type`, `code`, `param`, `message`) rendered by the
  OpenAI codec over the shared `CanonicalError`, not by handlers.
- Status mapping follows the existing semantics: 400 invalid request, 404 model
  not found, 429 rate limit, 503 overload/unavailable, 504 deadline. 0.9.0
  freezes that mapping; the error-table consolidation is internal. Streaming
  errors follow the in-band convention because the status line is already sent.
- Cancellation and deadlines propagate to the worker exactly as on the native
  path; a cancelled stream does not leak a generation.

### Backend SDK

- Python: an optional `ChatAPI` mixin or `chat`/`chat_stream` methods on
  `LitAPI`, with typed request/response helpers; the old `helpers/openai.py`
  remains for legacy models.
- Rust: a `ChatBackend` trait in `lite-server-worker` with the same response
  contract.
- The capability manifest is derived from the implemented surface (or declared
  explicitly) and validated against the handshake.

PR-level execution and dependency order: [0.9.0 work
breakdown](../process/2026-11-10-0-9-0-work-breakdown.md).

## Alternatives considered

**Keep translation in the worker helper (status quo).** Rejected for first-class
support: every model re-implements usage, tool calls, streaming deltas, and
errors; the server cannot advertise or validate capabilities, and the protocol
layer remains half-abstracted.

**Server-side tokenizer and chat template.** Rejected for 0.9.0: tokenization
and templates are model/tokenizer-specific, and owning them in the core would
pull model configuration into the server. The backend reports usage; a future
shared tokenizer crate can be added additively.

**Use the OpenAI schema as the core IR.** Rejected: native and KServe would pay
for a translation they do not need, and the core would be coupled to one API's
evolution. The typed `ChatRequest` lives at the adapter/backend boundary.

**Support the full OpenAI surface (Responses, audio, rerank,
Anthropic/Cohere) in 0.9.0.** Rejected: the surface is large and each family has
its own semantics. The listed subset covers the common
chat/completions/embeddings path; the rest is additive.

**Make the new path the only path immediately.** Rejected: it breaks models that
rely on `helpers/openai.py`. Capability-gated dispatch with a legacy fallback
makes the migration opt-in and testable.

**Detect the path from the request shape.** Rejected: ambiguous, and the same
model may accept both a legacy raw body and a chat request. The backend declares
the capability; the server does not infer it.

## Verification

- `openai-python` conformance tests pass for unary chat, streaming chat, tool
  calls (unary and streamed), `response_format` json_schema/json_object
  pass-through, usage (including `stream_options.include_usage`), and `[DONE]`,
  for both the Python and Rust backends.
- `usage` is present on every chat/completion response because `openai.chat`
  implies `usage_reporting`; the server never fabricates counts.
- `/v1/models` reflects the registry; `/v1/models/{missing}` returns the OpenAI
  404 shape.
- Legacy models using `helpers/openai.py` behave exactly as before; the migration
  note explains the opt-in and deprecation. 0.9.0 is additive for 0.8 models:
  only a backend that declares `openai.chat` sees the new response shapes.
- Streaming cancellation, deadline expiry, and mid-stream backend errors produce
  the documented in-band events and release the worker.
- Per-model auth, policies, and rate limits apply identically on `/v1` and native
  routes; the body `model` cannot bypass them.
- Golden SSE frames and error-body snapshots are versioned and enforced in CI.
- Documentation covers the request/response mapping, capability declaration,
  backend implementation, and unsupported fields.

## Consequences

- **Scope balloon.** Tools, structured outputs, logprobs, and `n>1` are each
  non-trivial. The note caps v1; new features require an explicit update.
- **Usage contract.** Backends may not report token counts. Requiring it for the
  capability avoids silent zeros, but some models will be excluded until they
  implement counting.
- **Tool-call streaming.** Stable indexes, parallel calls, and finish reasons are
  easy to get wrong; conformance tests are mandatory.
- **Structured-output authority.** Forwarding without server-side validation
  trusts the backend. That is deliberate; a later optional validator can be
  added without changing the wire.
- **Legacy fallback drift.** Two translation paths can diverge. Keep the legacy
  path frozen, mark it deprecated, and test it unchanged.
- **In-band errors.** Once the SSE headers are sent, status codes cannot change.
  Clients must inspect events; this is documented, not hidden.
- **Security.** `/v1` model names are client-controlled and discoverable.
  Resolution must happen before per-model policy enforcement, and tests must
  prove no bypass.
- **Cardinality.** Do not add request-level labels derived from model names or
  `owned_by` values without a bound.
