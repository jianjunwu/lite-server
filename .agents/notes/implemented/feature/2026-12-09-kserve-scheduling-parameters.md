# Agent Note: KServe unary scheduling parameters

Status: implemented

## Problem

Triton clients pass scheduling controls in the KServe V2 `parameters` object
of an inference request: `timeout` (int64, microseconds), `sequence_id`
(string or uint64), and `priority` (non-negative int64). lite-server ignored
all of them; the equivalent controls existed only as `x-lite-timeout`,
`x-lite-priority`, and `x-sequence-id` headers carried through the transport
and `crates/engine/src/domain/hints.rs`. A `tritonclient` caller that set
`parameters.timeout` or `parameters.priority` got a silent no-op, which
[the Triton parity gap assessment](2026-12-03-triton-parity-gap-assessment.md)
recorded as a partial/missing inference-extension surface.

The mapping is not mechanical, because the two systems order priority in
opposite directions: Triton treats a smaller number as higher priority, while
the internal queue treats a larger number as higher priority and constrains
clients to only lower their own priority (the anti-starvation rule behind the
existing positive-value clamp).

## Decision

A pure parsing module, `crates/codec-kserve/src/parameters.rs`, reads the
top-level `parameters` object from both the unary JSON body and the Triton
binary JSON head. Parsing is strict-typed but best-effort per field — a
malformed field is absent, never a rejection:

- `timeout`: a positive int64 in microseconds; non-positive, non-integer, or
  int64-overflowing values are ignored.
- `sequence_id`: a non-empty string taken verbatim, or a non-zero uint64
  rendered to its decimal string; empty string, 0, and every other JSON type
  are absent.
- `priority`: a non-negative int64; negative or non-integer values are
  ignored.
- `sequence_start`/`sequence_end` are not read; the request body is never
  rewritten.

The transport mapping lives in `crates/transport-http/src/http/kserve.rs`.
`prepare_unary_request` runs once per unary request in `run_infer` — the
single KServe unary entry point — before `do_infer` reads the headers, so one
injection feeds all three existing readers: deadline resolution
(`deadline::resolve_from_http`), request hints (`RequestHints::from_http`),
and the worker wire metadata (the envelope header projection that
`build_request_meta` and the queue's `item_priority` consume). Injection into
the owned `HeaderMap` never overwrites: an explicit header always wins over
the body, keeping the operator-controlled, proxy-visible channel
authoritative.

- `timeout` microseconds render as an exact decimal seconds string
  (`1`µs → `0.000001`) via integer arithmetic, safe across the whole positive
  int64 range, into `x-lite-timeout`.
- `priority` 0 and 1 collapse onto the internal default 0 (nothing injected);
  2 and above map to `-(priority - 1)`, saturating at `i32::MIN`, into
  `x-lite-priority`. Larger Triton values queue strictly behind smaller ones
  while an unauthenticated client can still only deprioritize itself.
- `sequence_id` maps to `x-sequence-id`; a string that cannot legally appear
  in a header value is ignored.

`prepare_unary_request` also absorbed the `binary_data_output` request
parsing, and its egress counterpart `finalize_unary_response` absorbed the
response conversion, keeping `handlers/inference.rs` under its file-size
baseline (lowered 1408 → 1401). Scheduling aliases and binary-output flags
share one JSON-head decode on the unary path rather than parsing the body
twice. The contradictory priority comment in
`crates/engine/src/domain/hints.rs` now states the real rule (internally
larger dispatches first; client values clamp to ≤ 0); `x-lite-priority`
behavior is unchanged.

The `/v2` server-metadata `extensions` list gained `parameters`. It did not
gain `schedule_policy` or `sequence`: the queue policy is not
client-configurable, and `sequence_start`/`sequence_end` state-machine
semantics do not exist (only routing affinity), so advertising either would
be a false claim. `docs/protocol.md` documents the units, the mapping table,
the header-wins rule, the unary-only scope, and the 0/1-collapse safety
deviation (deviation ⑪).

## Alternatives considered

**Honor body parameters over headers.** Rejected: headers are the
operator-controlled, proxy-visible channel; letting a request body override
them would let a client silently defeat gateway-set limits. Header-wins keeps
the trusted channel authoritative.

**Reject requests with malformed parameters.** Rejected: the existing hint
philosophy treats bad hints as absent hints; turning a parse failure into a
4xx would break clients that send opportunistic parameters to mixed fleets.

**Map Triton priority 1 to a distinct level.** Rejected: the internal queue
has one default level and a lower-only client range. Collapsing 0/1 onto the
default and saturating 2+ downward is the only mapping that keeps the
anti-starvation invariant; inventing intermediate internal levels would be a
queue redesign, not a codec feature.

**Cover streaming and batch endpoints too.** Rejected: the unary path is
where `tritonclient` sends these parameters and where the deadline machinery
already exists; extending scope multiplies the test matrix without a
demonstrated caller.

## Consequences

- `tritonclient` callers get working `timeout`, `priority`, and
  `sequence_id` on unary infer with no client-side changes; the parameters
  behave like the equivalent headers downstream because they are injected
  before the single header-reading point.
- The priority mapping is lossy by design. Clients expecting full Triton
  priority levels get the documented table, not Triton's scheduler; the
  `parameters` extension name must not be read as a scheduling-policy claim.
- Malformed values are silently ignored (consistent with existing hint
  handling), which can hide client bugs; the request still succeeds, so a
  client that depends on a hint must verify behavior, not delivery.
- Non-KServe codecs, gRPC, streaming, and batch dispatch are untouched; the
  injection runs only when protocol detection resolved KServe on the unary
  path, so native-schema bodies never pay for it.

## Follow-up

[Worker metadata callback and sequence lifecycle](2026-12-09-worker-metadata-sequence-contract.md)
supersedes two statements in the Decision above, which describe the state
when this note shipped:

- `parameters.sequence_start` / `sequence_end` are now parsed as strict JSON
  booleans by the same module — still best-effort per field, and the
  request body is still never rewritten — and feed the core's
  sequence-lifecycle admission plus the worker wire meta. The envelope-meta
  channel (never header injection) follows the same "read once at the
  unary ingress, shared by all readers" design this note records.
- The `/v2` extensions list still does not declare `sequence`, but the
  reason changed: lifecycle semantics now exist and are core-enforced on
  the KServe unary path, while the extension name would promise Triton's
  ordered per-sequence scheduler and a same-worker guarantee that the
  design deliberately does not provide.

## Verification

- `cargo test -p codec-kserve`: JSON-body and binary-head parsing, every
  malformed field type, 1µs and `i64::MAX` timeouts, numeric and string
  `sequence_id` (empty/0 absent), priority 0/1/2/`i64::MAX`, and
  one-bad-field isolation.
- `cargo test -p transport-http`: microsecond→seconds rendering (`1` →
  `0.000001`, `i64::MAX` → `9223372036854.775807`), the priority mapping
  table (0/1 → absent, 2 → `-1`, 3 → `-2`, `i64::MAX` → `i32::MIN`) fed
  through `RequestHints::from_http`, header-wins for all three headers,
  header-illegal sequence strings ignored, Triton-binary-head injection with
  the body provably unrewritten, and the combined
  `prepare_unary_request`/`binary_data_output` path.
- Engine queue tests: `item_priority` clamps client values to ≤ 0, a client
  header cannot preempt default-priority traffic, and the new
  `kserve_mapped_priorities_queue_behind_default_traffic` channel test pins
  the dispatch order of the exact mapped values (default first, then
  strictly decreasing). The queue collector pops the heap greedily, so a
  spaced-request reorder is not observable end to end; ordering is asserted
  at the channel level.
- `cargo test --test triton_parameters_e2e -- --test-threads=1`: a real
  server honoring `parameters.timeout` as the deadline (1µs → 504, generous
  → 200, header-wins → 200, malformed values ignored), the Triton binary
  head carrying the timeout, `parameters.sequence_id` (string, numeric,
  header-wins) reaching the worker wire metadata, the priority mapping
  (0/1 → absent, 2 → `-1`, 3 → `-2`, `i64::MAX` → `i32::MIN`, header-wins)
  observed on the worker wire by a Python probe model, and the `/v2`
  extensions claim.
