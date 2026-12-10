# Agent Note: Worker metadata callback and sequence lifecycle contract

Status: implemented

## Problem

Two Triton-facing capabilities bottom out in the same place — the worker
wire contract — and were tracked together in this note:

- **Model metadata.** `GET /v2/models/{m}[/versions/{v}]` returned empty
  `inputs`/`outputs` because no worker metadata callback existed and the
  core cannot know a Python model's tensor schema on its own. The gap
  assessment in
  [the Triton parity gap assessment](2026-12-03-triton-parity-gap-assessment.md)
  classified this as partial with a document-only disposition.
- **Sequence lifecycle.** Triton's sequence batching carries
  `sequence_start`/`sequence_end` per request and runs a per-sequence state
  machine in the backend. lite-server carried only a `sequence_id` routing
  affinity hint; a worker never learned that a sequence opened or closed,
  so stateful models (streaming ASR, session-carrying LLM frontends) could
  not manage per-sequence state, and the core enforced nothing about id
  reuse.

The joint evaluation mattered because both features extend the same
handshake and request path: designing a metadata callback without
considering how sequence lifecycle events would also ride the worker
protocol invited two incompatible extensions of one contract.

## Decision

The two capabilities shipped on different schedules, which the proposal
explicitly allowed as a fallback:

**Model metadata shipped first, independently.** A worker capability
declares KServe-style tensor metadata (`name` / `datatype` / `shape` per
input and output) **pushed at handshake**: Python `LitAPI.metadata()`, Rust
`Backend::metadata()`. The core's model registry caches the declaration per
`(model, version)` — the first non-empty declaration wins, later
conflicting ones from the same version's workers are logged as a warning,
and empty declarations are never stored so `None` keeps meaning "no worker
declared any". The KServe model-metadata endpoints read the cache; the
versioned endpoint answers with the requested version's cached declaration,
and workers without the callback keep the empty-list fallback (a legal
KServe degradation; tritonclient does not require non-empty). The metadata
is descriptive, not a validation contract: the core never rejects a request
against it.

**Sequence lifecycle shipped second, as a core-enforced state machine** on
the KServe unary path:

- `parameters.sequence_start` / `parameters.sequence_end` are accepted as
  strict JSON booleans from the KServe unary `parameters` object (both the
  plain JSON body and the Triton-binary JSON head), parsed by
  `crates/codec-kserve/src/parameters.rs`. A non-boolean value is ignored
  per field, independently, exactly like the other scheduling fields;
  there are no lifecycle headers and no new fields on the native, OpenAI,
  or gRPC surfaces. Ensemble envelopes carrying a true marker are rejected
  with 400 before any DAG execution; absent/false markers and a plain
  `sequence_id` keep the historical ensemble behavior.
- Admission runs in `crates/engine/src/sequence_lifecycle.rs` before the
  queue submission, keyed by `(model, version, sequence_id)`. An admitted
  boundary holds an RAII `SequenceReservation` that rides the `QueueItem`
  and commits the terminal state only on a successful terminal worker
  response; failure, cancellation, or drop rolls the transition back, so a
  retried worker attempt can never strand a sequence half-transitioned.
  Outcomes: start on unknown → Open on success / forgotten on rollback;
  start+end on unknown → a valid one-request sequence committing Closed;
  plain request on Open → refreshes the TTL; end on Open → Closed on
  success / Open on rollback. Errors: start or end without a non-empty
  `sequence_id` → 400; duplicate start, end on unknown, any request while a
  start/end is in flight, and any unary request on a live Closed id → 409;
  a full lifecycle map → the existing QueueFull/503 path.
- Lifecycle state lives in per-process memory, in a map deliberately
  separate from the affinity map (affinity stays keyed by `sequence_id`
  alone and remains a best-effort routing hint — start, middle, and end can
  reach different workers). Both maps share the `server.sequence_ttl_secs`
  and `server.max_sequences` configuration. There is no live eviction:
  expired entries are cleaned up first, and only then may a full map reject
  new lifecycle sequences, so a closed id stays reserved until its TTL
  elapses and cannot be silently reused. A restart forgets everything;
  multi-instance fleets do not share state.
- Dynamic batching preserves the markers per item: `BatchItem` carries the
  item's own wire meta whenever the item has sequence identity or lifecycle
  markers, and the worker runtimes (Python `_handle_batch` and the Rust
  `handle_batch` parity) build each item's context from that meta with the
  item `uid` as the request id. Python's typed `sequence_id` drop is fixed: `ctx.meta.sequence_id` /
  `sequence_start` / `sequence_end` survive batching per item, and model
  transitions must be idempotent by `sequence_id` because delivery can be
  retried.

The sequence wire extension deliberately left the versioned handshake and
capability schema unchanged: additive optional proto fields do not require a
protocol-version bump, so `crates/worker-protocol` and
`crates/engine/src/worker/protocol.rs` were not modified. The actual parity
set changed together: `src/proto/liteserver.proto` and its regenerated pb2,
the engine's request-meta and queue dispatch paths, `crates/worker-sdk`,
`crates/worker-runtime`, `python/lite_server/context.py` and
`python/lite_server/worker/`, plus the shared fixtures and real-server
assertions under `tests/parity/` and `tests/worker_parity_e2e.rs`.

Scope is deliberately unary-first: no lifecycle enforcement on streaming,
bidi, decoupled, custom `@route`, or ensemble DAG steps, and the `/v2`
extensions list keeps declaring `parameters` — **not** `sequence`: this is
not Triton's ordered per-sequence scheduler and gives no same-worker
guarantee.

## Alternatives considered

**Ship metadata and sequence support independently.** Accepted in the end
for metadata: the handshake extension is small, backward-compatible
(capability-shaped, older workers simply declare nothing), and the
sequence evaluation concluded later on its own timeline, so the joint
evaluation served as a design checklist rather than a bundling rule.

**Infer metadata by inspecting the model at load time in Python.**
Rejected: the core deliberately does not introspect user model objects, and
schema-by-convention breaks for dynamic shapes; an explicit callback is
the honest contract.

**Forward-only lifecycle (the core just forwards start/end to the worker,
no state machine).** Rejected by the user: forwarding-only pushes
correctness onto model authors (a client that reuses a closed id, or sends
requests after `end`, gets silently wrong behavior) and leaves the core
unable to answer "is this id still open" for admission decisions. The
chosen design enforces invariants in the core and still forwards the
markers to the worker.

**Live eviction of lifecycle entries under capacity pressure.**
Rejected: evicting a live or closed entry to make room would let a fresh
sequence silently reuse an id whose previous sequence may still be
draining, breaking the whole point of reserving closed ids. Capacity
instead yields only to TTL expiry — expired entries are reaped first, and a
still-full map rejects new lifecycle sequences with the existing 503 path
rather than forgetting state.

**Implement sequence lifecycle purely in the core as sticky routing.**
Rejected as already-insufficient: affinity routing without start/end events
was the pre-existing state, and it leaves stateful workers unable to free
per-sequence resources — the lifecycle events reaching the worker are the
actual feature.

**Declare the `sequence` `/v2` extension once the markers exist.**
Rejected: the extension name promises Triton's ordered per-sequence
scheduler and same-worker guarantee, which this design explicitly does not
provide. Advertising it would be a false claim.

## Consequences

- **Limits are explicit.** Sequence state is per-process memory bounded by
  `server.sequence_ttl_secs` and `server.max_sequences`; a restart drops
  it, multi-instance fleets do not share it (clients must pin a sequence
  to one instance), and at capacity new lifecycle sequences are rejected
  rather than existing state forgotten.
- **Best-effort affinity, enforced lifecycle.** The affinity hint can send
  a sequence's requests to different workers; the lifecycle contract
  (400/409/503 admission outcomes) still holds. Worker models must make
  transitions idempotent by `sequence_id`.
- **Workers are the state owners.** The core tracks Open/Closed for
  admission; per-sequence model state lives and is freed in the worker on
  start/end markers.
- **False metadata confidence.** Worker-declared schemas can drift from
  what the model actually accepts; the metadata is descriptive, not a
  validation contract, and `docs/protocol.md` says so.
- **Unary-first surface.** Streaming, bidi, decoupled, custom routes, and
  ensemble DAG steps carry no lifecycle semantics; widening the surface is
  separate work with its own design.

## Verification

- `crates/engine/src/sequence_lifecycle.rs`: the state machine covers
  every transition and rollback above, including generation-token stale
  reservation protection and poisoning tolerance on the request path.
- `crates/engine/src/inference_queue/tests/extra/seq_lifecycle.rs` and
  `crates/engine/src/inference_queue/responses.rs`: unary and per-item success
  commits with rollback on failure. `crates/engine/src/application/infer_use_case.rs`
  covers admission rollback and client-facing error mapping (400/409/503).
- `crates/codec-kserve/src/parameters.rs`: strict-boolean parsing per field
  (one bad field does not poison the other).
  `crates/transport-http/src/http/handlers/inference_sequence_tests.rs` pins
  KServe-only envelope population and the ensemble 400-before-DAG rejection.
- `crates/transport-http/src/http/handlers/admin_metadata_tests.rs` and
  the engine registry tests: handshake push, per-version cache, first-wins
  conflict policy, empty fallback, and the versioned endpoint answering
  with the requested version's declaration.
- `crates/worker-runtime` batch tests plus the Python worker tests: the
  per-item meta (sequence identity and lifecycle markers) reaching each
  item's context, and the item `uid` winning as the request id in batch
  contexts on both runtimes.
- `tests/parity/fixtures/sequence_lifecycle.json` and
  `tests/worker_parity_e2e.rs`: Python and Rust workers expose identical
  typed sequence metadata on the KServe start/middle/end path.
- `tests/triton_parameters_e2e.rs`: eleven real-server tests pass, including
  the complete lifecycle, conflict cases, missing ids, and one-request
  start+end sequences.
- `docs/protocol.md` (Sequence Lifecycle section, deviation ⑦, error
  codes), `docs/model-authoring.md`, `docs/rust-worker.md`,
  `docs/configuration.md`, and the `docs/zh/` counterparts carry the
  user-facing contract; `python tools/verify_agent_notes.py` and
  `python tools/check_comment_language.py` pass.
