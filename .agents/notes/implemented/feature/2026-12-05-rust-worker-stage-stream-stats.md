# Agent Note: Rust worker ctx.stage and ctx.stream_stats parity

Status: implemented

## Problem

Python's `RequestContext` carries two authoring-surface fields the Rust worker
lacked: `ctx.stage` (the pipeline stage tag error hooks read to learn which
stage raised) and `ctx.stream_stats` (the `{chunks, bytes}` totals a uni-stream
close hook reads). Rust callbacks had no way to observe either, so
error-handling and stream-audit callbacks written against the Python surface
could not be ported.

## Decision

Add both fields to `worker_sdk::context::RequestContext` additively and let
the runtime maintain them at the same points Python does:

- `stage: Option<PipelineStage>` with exactly the four Python values
  (`decode_request` / `predict` / `batch_predict` / `encode_response`). The
  runtime tags the context before each stage runs — `preprocess` /
  `predict_value` / `postprocess` / `batch_predict` parity — including the
  per-item batch fallback tagging `predict` (Python drives it through
  `predict_value`). Python defines no hook-level stage values, so neither
  does the enum; routes leave it `None`.
- `stream_stats: Option<StreamStats>`, an `Arc`-shared counter pair installed
  when a uni-stream run starts consuming (Python `_consume_stream` parity)
  and read at `on_stream_close` on every terminal path. Only emitted chunks
  count: an early frame and a `map_error` replacement ship outside the stats,
  and the pre-consume early/error paths leave the field `None`. Bytes are the
  serialized chunk payload lengths, matching Python's
  `len(serialize_body(body))` — compact JSON on both sides (orjson is a hard
  dependency, serde_json is compact), so the totals compare byte-for-byte.

Parity is pinned by a shared fixture
(`tests/parity/fixtures/context_stage_stats.json`, matrix row
`context_stage_stats`): both echo models expose `include_stage` /
`include_stream_stats` probes and the C4 e2e compares unary, batch, and
uni-stream values across runtimes.

## Alternatives considered

- Storing the stats in `RequestState` (the typed bag) instead of a dedicated
  field: rejected because Python exposes `ctx.stream_stats` as a first-class
  field, and a type-keyed bag entry would hide the contract from the API
  surface.
- Counting the early frame / recovered replacement in the stats: rejected;
  Python increments the dict only on the plain emit path (the early frame
  only bumps the Done metrics token count).

## Consequences

- `Callback` implementors can branch on `ctx.stage` in `on_error`/`map_error`
  and read `ctx.stream_stats` in `on_stream_close`, matching Python.
- The public facade re-exports `PipelineStage`, `StreamStats`, and
  `StreamStatsSnapshot`; no existing API changed.
- Typed OpenAI streams (`chat_stream` / `completion_stream`) do not populate
  `stream_stats`: their Python counterparts never enter `_consume_stream`
  either, so both sides leave the field unset.
