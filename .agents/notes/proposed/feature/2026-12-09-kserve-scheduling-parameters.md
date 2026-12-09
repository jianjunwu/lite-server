# Agent Note: KServe unary scheduling parameters

Status: proposed

## Problem

Triton clients pass scheduling controls in the KServe V2 `parameters` object
of an inference request: `timeout` (int64, microseconds), `sequence_id`
(string or uint64), and `priority` (non-negative int64). lite-server ignores
all of them; the only honored controls are the `x-lite-priority` and
sequence-affinity headers read in
`crates/engine/src/request_context.rs` and carried by
`crates/engine/src/domain/hints.rs`. A `tritonclient` caller that sets
`parameters.timeout` or `parameters.priority` today gets silent no-ops, which
the gap assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
recorded as a partial/missing inference-extension surface.

The mapping is not mechanical, because the two systems order priority in
opposite directions: Triton treats a smaller number as higher priority, while
the internal queue treats a larger number as higher priority and constrains
clients to only lower their own priority (the anti-starvation rule behind the
existing positive-value clamp).

## Proposal

If approved, add a pure parsing module in `crates/codec-kserve` that reads
`parameters` from both the unary JSON head and the Triton binary-tensor-data
header, and map each field onto existing internal machinery:

- `timeout`: a positive int64 in microseconds, converted to the seconds the
  existing deadline machinery consumes. Malformed, non-positive, or
  overflowing values are ignored under the existing request-hint rules — a
  bad hint degrades to no hint, never to a rejected request.
- `sequence_id`: accepted as a string or as a uint64 rendered to its decimal
  string; an empty string or 0 means absent. A string that cannot legally
  appear in an HTTP header value is ignored.
- `priority`: a non-negative int64. Triton 0 and 1 both map to the internal
  default 0 (Triton's two highest levels collapse onto "normal"); Triton 2 and
  above saturate-map to `-(priority - 1)` in internal terms. This preserves
  the "a client may only lower its own priority" anti-starvation constraint
  while making larger Triton priority values strictly queue behind smaller
  ones. Full Triton priority-level semantics are not claimed.

In the transport-http KServe helper, parsed parameters are injected into an
owned `HeaderMap` only when the corresponding header is absent, so an explicit
header always wins over the JSON body. Injection happens at the single unary
entry point and feeds the existing deadline, request-hint, and wire-metadata
paths; request bodies are not rewritten, gRPC is untouched, and streaming and
batch endpoints are out of scope.

The contradictory priority comment in `crates/engine/src/domain/hints.rs` is
corrected in the same change; `x-lite-priority` behavior and its positive
clamp are unchanged.

The `/v2` server-metadata `extensions` list gains `parameters`. It does not
gain `schedule_policy` or `sequence`: the queue policy is not
client-configurable, and `sequence_start`/`sequence_end` state-machine
semantics do not exist (only routing affinity), so advertising either would be
a false claim. `docs/protocol.md` documents the units, the mapping table, the
header-wins rule, and the unary-only scope.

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

**Cover streaming and batch endpoints too.** Rejected for this proposal: the
unary path is where `tritonclient` sends these parameters and where the
deadline machinery already exists; extending scope multiplies the test matrix
without a demonstrated caller.

## Acceptance criteria

- JSON-head and binary-head requests carrying `parameters.timeout` set the
  same deadline the equivalent `x-lite-timeout`-style control would set, with
  microseconds correctly converted to seconds.
- `sequence_id` as string and as uint64 both produce the same affinity
  behavior as the existing header; empty string and 0 are treated as absent.
- Priority values 0 and 1 land at internal priority 0; 2, 3, and large values
  land at strictly decreasing internal priorities behind the default, verified
  by queue-order tests.
- When both a header and a body parameter are present, the header wins.
- Malformed values (negative timeout, non-integer priority, header-illegal
  sequence string) are ignored, not rejected.
- Non-KServe codecs and streaming/batch endpoints are behaviorally unchanged.
- `/v2` metadata reports the `parameters` extension and not `schedule_policy`
  or `sequence`; `docs/protocol.md` records the units, mapping, precedence,
  and scope.

## Risks

- **Divergent priority semantics.** Clients expecting Triton's full priority
  levels get a lossy mapping; the docs must present the mapping table as the
  contract, and the extension name `parameters` must not be read as a
  scheduling-policy claim.
- **Silent ignores.** Ignoring malformed values can hide client bugs;
  debug-level logging of dropped hints is the mitigation, consistent with
  existing hint handling.
- **Deadline unit confusion.** Microseconds-to-seconds conversion is the kind
  of arithmetic that regresses quietly; acceptance requires explicit
  conversion tests at the boundary values.
