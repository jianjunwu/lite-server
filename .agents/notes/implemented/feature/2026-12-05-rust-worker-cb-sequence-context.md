# Agent Note: Rust worker continuous-batching per-sequence context

Status: implemented

## Problem

Python's continuous-batching `step` receives `CBSequence` objects that expose
each sequence's own `ctx`, `meta`, `state`, and `output` (the tokens generated
so far). The Rust `ActiveSequence` carried only `id` and `input`, and the
runtime synthesized the batch-level `ctx` passed to `Backend::step` from the
*first* active sequence — silently attributing one sequence's metadata and
state to the whole batch. Python explicitly forbids this shape: the loader
rejects a `ctx` parameter on `LitAPI.step` because the call operates across
sequences and has no single per-request context. This was the last confirmed
authoring gap from the umbrella note
[Worker cross-platform and authoring parity](../../implemented/architecture/2026-12-05-worker-cross-platform-parity.md).

## Decision

Give the sequence its own view and delete the synthetic batch context:

- `ActiveSequence<Input>` gains `ctx: RequestContext` (a clone taken once at
  add time), `meta()` / `state()` convenience accessors (Python
  `CBSequence.meta` / `CBSequence.state`), and `generated: Vec<Bytes>`
  (Python `CBSequence.output`). The `RequestState` bag is `Arc`-backed, so
  state written through the active sequence during `prefill`/`step` is the
  same bag `has_finished`/`encode_sequence` observe — the Python
  `CBSequence.state is ctx.state` identity.
- `Backend::step` loses the `_ctx: &RequestContext` parameter entirely
  (pre-0.9 adjustment, migration entry M24). This is the honest fix: no
  batch-level value exists that is not one sequence's data in disguise, and
  Python's `step(active_sequences)` has the same shape.
- The generated history lives inside the `ActiveSequence` stored in the
  runtime's CB map. Each step moves the sequences out of the map (as before),
  the loop appends each produced token to `active_sequence.generated`, and
  completion moves the vector into `encode_sequence` — no clone of the
  history anywhere, O(tokens produced) total. `has_finished` receives
  `&active_sequence.generated`, preserving its signature and semantics, and
  `encode_sequence` keeps taking `Vec<Bytes>` by value.

**Update (0.9.0):** the decision is unchanged, but the type was renamed to
the Python identifier: `ActiveSequence` is now `CBSequence`, its `id` is
`uid`, and its `generated` token history is `output` (still distinct from
`Backend::Output`, the backend's typed model output). `CBSequence::new(uid,
input, ctx)` keeps the same construction shape. See [migration
M25](../../../../docs/migration.md).

Parity is pinned at two levels: focused runtime unit tests drive the real
step loop with two sequences whose state labels, metadata headers, and
generation limits differ (a batch-attributed ctx would mix them), and the
shared C4 fixture `tests/parity/fixtures/cb_sequence_context.json` (matrix
row `cb_sequence_context`) runs the same two probe sequences concurrently
against both echo runtimes, comparing each step's `[state label, meta
header, generated-so-far]` row on the wire.

## Alternatives considered

- Keeping the batch-level `ctx` parameter and passing the first sequence's
  context: rejected — that is exactly the silent misattribution being fixed,
  and Python rejects it at load time.
- Deprecating the parameter instead of removing it: rejected — a deprecated
  parameter still forces the runtime to synthesize a dishonest value on every
  step; the crate is pre-0.9 (0.9.0-rc0), so a loud compile error with a
  migration entry is cheaper than carrying a lie.
- Cloning the generated history into the active view per step: rejected —
  O(tokens²) copies over a sequence's lifetime; moving the vector in and out
  of the map-owned sequence is free.
- Sharing one `RequestContext` between the runtime's `CbSequence` and the
  model-visible `ActiveSequence` (no clone): rejected as over-coupling — the
  clone happens once per sequence, the mutable channel (`state`) is
  `Arc`-shared, and the runtime keeps its own handle for deadline checks,
  error frames, and encode even while the active view is checked out.

## Consequences

- `Backend::step` implementors drop the `_ctx` parameter (compile error
  points at the signature); `ActiveSequence` struct literals must switch to
  `ActiveSequence::new(id, input, ctx)` or add the fields. Recorded as
  migration entry M24; no worker protobuf or client wire change.
- Rust CB models can now branch per sequence on request metadata and
  per-request state written at `prefill`, matching Python `CBSequence`
  authoring.
- Mutating `ctx.response_headers` through the active sequence's context
  clone does not flow back to the runtime's handle (the state bag does);
  Python's step has no documented header-accumulation contract either, so
  this is accepted rather than papered over with shared interior mutability.
- The echo worker's `probe_sequence` request key opts into the parity probe
  on both runtimes; the plain CB wire (`{"max_tokens": n}` →
  `{"count", "text", "tokens"}`) is unchanged.
