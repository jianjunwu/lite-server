# Agent Note: Worker stage early return and terminal hook context

Status: implemented

## Problem

A parity audit of the 0.9.0 Rust worker against the Python worker found two
authoring-surface gaps behind the already-matching hook and wire behavior.

First, Python's pipeline lets a model short-circuit inside inference:
`LitAPI.decode_request` and `LitAPI.predict` may return a `Response` (or call
`ctx.respond()`), and `Pipeline._stage` turns that into `ctx.early`, skips the
remaining stages and hooks, and ships the response. In Rust the only
short-circuit was the callback-level `CallbackFlow::Respond`; a backend could
not express a cache hit or a model-level rejection from inside `decode_request`
or `predict` at all.

Second, Python's terminal hook sees the response before context headers are
merged: `Pipeline.finalize` runs every `after_encode_response` hook over the
built response, then merges `ctx.response_headers` with explicit response
headers winning. Rust's `Callback::after_encode_response` took
`&RequestContext`, so a terminal audit hook could not attach anything through
the context it was given, and the merge order was not the Python one. This
mattered most for late validation/audit callbacks (for example the JSON Schema
validator), which must run even when an earlier hook already responded.

The parity suite pinned only hook order, not early-return semantics, so both
gaps were invisible to CI.

## Decision

### Typed stage outcome

`worker-backend` gains a public `StageOutcome<T>`:

```rust
pub enum StageOutcome<T> {
    Value(T),
    Early(WorkerResponse),
}

impl<T> From<T> for StageOutcome<T> { ... }
```

`Backend::decode_request` and `Backend::predict` now return
`Result<StageOutcome<_, _>, BackendError>`. `Value` continues the pipeline;
`Early` ships the response as the result. `From<T>` keeps the overwhelmingly
common implementation at `Ok(value.into())` (or equivalently
`Ok(StageOutcome::Value(value))`), so the change is a mechanical migration for
backends that never short-circuit.

An early return is a success, not an error: it never reaches `on_error`, and
metrics reported on the item's context before the early return still reach the
response (`model_metrics_survive_a_predict_stage_early`).

The runtime honors it in every pipeline shape:

- **Unary** (`run_unary_tracked`): decode- and predict-stage early return the
  merged response directly, skipping the remaining hooks and encode.
- **Uni-stream and decode-stream** (`run_stream_tracked`,
  `decode_stream_with_policy`, covering bidi and decoupled open): an
  open-time early emits one chunk and closes with `Done`; the token count
  follows each Python call site (a uni-stream and a bidi `on_open` early
  report zero, a decoupled early counts the response as its only chunk). A
  chunk-time early (decoupled/bidi `process_chunk`) is the final chunk and
  stops draining, so anything queued behind it never ships.
- **Batch** (`run_batch`): an early `decode_request` short-circuits only that
  item; an early `predict` in the per-item fallback is that item's final
  response and skips postprocess. A declared `predict_batch` has no
  `StageOutcome` slot per item, so an author that calls `predict` inside it
  must reject `Early` explicitly.

There is deliberately no `ctx.respond()` side channel. A returned value makes
the control flow visible in the type and keeps the stage's value and its
escape hatch in one expression; interior mutation of a shared context would
introduce ordering ambiguity and would not be expressible for a stage that
also returns a value.

### Terminal hook context and merge timing

`Callback::after_encode_response` now receives
`&mut WorkerResponse, &mut RequestContext`. The terminal chain runs over the
unmerged response, then the runtime merges `ctx.response_headers` with
explicit response headers winning — the `Pipeline.finalize` order. This both
matches Python's precedence and lets a terminal hook accumulate headers (or
audit state) after the body is encoded.

### encode_response difference

Python's `encode_response` may itself return a `Response`, which bypasses the
terminal hook chain. Rust's `encode_response` always returns a
`WorkerResponse`, so the terminal chain always runs. That is intentional: it
keeps late validation and audit hooks effective regardless of how the
response was produced. The divergence is recorded as the single
`early_return_encode_response` exception in the parity matrix rather than
being papered over.

### Batch headers

Python's `_handle_batch` ships every successful item — normally completed or
short-circuited — with only its explicit response headers; it does not merge
`ctx.response_headers`. Rust's `process_batch_item` already behaved that way
for the normal path, but `run_batch` merged ctx headers on its three
short-circuit paths, so early items diverged. Those merges are removed:
batch items now keep only their explicit headers on both runtimes.
`process_batch_item` is unchanged, and regression tests cover both the
terminal-hook path
(`batch_success_items_do_not_merge_terminal_hook_ctx_headers`) and the
short-circuit path (the `batch_before_decode` C4 case asserts
`x-callback-events` is absent).

### Parity coverage

`tests/parity/worker-parity.toml` gains an `early_return` capability row with
fixtures covering hook-level `respond` and the new stage-level early returns
(`unary_decode_request`, `unary_predict`, `stream_decode_request`,
`batch_before_decode`). The C4 e2e
drives both echo runtimes (Python model strings and Rust echo-worker probes)
and compares body, status, and the probe headers; unit tests cover media type
and status on the early responses. The closed exception set now contains only
`early_return_encode_response`.

### Compatibility

The change is breaking for Rust worker authors only: every
`decode_request`/`predict` implementation and any terminal callback that needs
the context must update its signature (`Ok(value)` → `Ok(value.into())`). It
ships in 0.9.1 with the M26 migration entry; the worker protobuf contract,
HTTP, and gRPC surfaces are unchanged. The `rust init` template and the
documented examples are updated in the same release.

## Alternatives considered

**A `ctx.respond()` side channel mirroring Python.** Rejected: it hides
control flow in interior mutability, makes "value and response" ambiguous,
and requires the context to be mutable in stages that otherwise only read it.
The returned `StageOutcome` is explicit and exhaustively matchable.

**`Result<Option<WorkerResponse>>` or a dedicated `EarlyResponse` error.**
Rejected: `Option` erases the decoded value on the `None` path and forces an
awkward tuple; folding an early response into the error type would make it
flow through `on_error`, contradicting the Python semantics where an early
return is a success.

**Separate `decode_request_early` / `predict_early` methods.** Rejected: it
doubles the trait surface and forces every backend to implement two methods
that share almost all of their body.

**An `EncodeOutcome` for `encode_response` too.** Rejected: `encode_response`
already returns a `WorkerResponse` directly, so a wrapper adds nothing. The
Python `Response` return there only means "skip the terminal chain", a
behavior we deliberately do not mirror (see above).

**Keep `after_encode_response(&RequestContext)` and write headers onto the
response.** Rejected: Python hooks attach through the context and later hooks
expect to see it; passing `&mut` aligns the terminal hook with every other
data hook and preserves the merge-after precedence.

**Merge ctx headers before the terminal chain.** Rejected: it would let
callback headers override explicit response headers, the opposite of Python,
and would make terminal hooks unable to distinguish body-owned headers.

**Also merge ctx headers into successful batch items.** Rejected: Python does
not, so this would create a divergence rather than remove one. The
regression test locks the existing behavior.

## Consequences

- **Breaking Rust authoring API**: `decode_request`/`predict` signatures and
  the terminal callback context change. The compiler points at each site;
  `Ok(value.into())` covers the no-early-return case. Recorded as M26 for
  0.9.1; no wire change.
- **Early return is success semantics**: authors wanting error handling must
  return `Err`, not `Early`; `on_error` and error overrides do not apply.
- **Terminal ctx headers on errors**: because the hook now mutates the
  context and unary error frames thread `ctx.response_headers`, post-encode
  audit headers reach the client on a terminal-hook failure. This resolves
  the post-encode error-header asymmetry noted in
  [Rust worker authoring parity](2026-12-05-rust-worker-authoring-parity.md).
- **Batch item headers**: successful and short-circuited batch items keep
  only their explicit response headers on both runtimes;
  `ctx.response_headers` are observed but not merged into batch items.
- **Stream early frame shape**: like any chunk, an open-time early frame
  carries content and `is_final`; status/media-type/headers on that
  `WorkerResponse` do not cross the worker wire on either runtime.
- **Declared `predict_batch` cannot early-return per item**: the trait has one
  output type per batch. Authors must reject `Early` explicitly; the docs show
  the pattern. Python has the same constraint (`ctx.early` per item is handled
  before/after the batched predict, not inside it).
