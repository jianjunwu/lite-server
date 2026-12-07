# Agent Note: Typed boundary IDs and sealed ports

Status: implemented

## Problem

The 0.9.0 codebase passed identifiers, protocol selection, worker status, and
port implementations around as raw values. The gaps were concrete:

- **Raw IDs.** The request-ID stash type was `RequestId(pub String)`, while
  `RequestContext.request_id` itself was a bare `String`
  (`crates/engine/src/request_context.rs`); the worker SDK carried
  `SequenceId(pub u64)` (`crates/worker-sdk/src/sender.rs`). Both exposed a
  public tuple field, so every caller could construct or mutate an invalid
  value. `ModelId`, `VersionId`, `WorkerId`, `StreamId`, and `RouteId` did not
  exist as types at all; they traveled as `String`, `Option<String>`, or `u32`
  across the engine, the transports, and the worker wire boundary.
- **An open public surface.** `ApiProtocol` and `CanonicalError`
  (`crates/client-protocol/src/error.rs`) were plain public enums/structs, and
  `ErrorKind` (`crates/worker-sdk/src/error.rs`) and `WorkerStatus`
  (`crates/engine/src/registry/types.rs`) had no `#[non_exhaustive]`. Adding a
  variant or field was therefore a breaking change even when the addition was
  expected.
- **Sentinel strings.** The core-side parsed `WorkerHandshake`
  (`crates/engine/src/worker/protocol.rs`) modeled status as `status: String`
  plus a `legacy: bool`; readiness was the string comparison `status ==
  "ready"`.
- **No sealed ports.** `WorkerTransport`, `MetricsSink`, `ModelRepository`, and
  the `WorkerStream*` traits were public and implementable outside their
  owning crate, so the runtime's internal contracts could be extended by any
  downstream implementation.
- **No builders.** `ServerConfig` (`crates/engine/src/config.rs`) was
  constructed through struct literals, and `WorkerLaunchSpec` plus the
  request-shaped inputs had no checked construction path. The trybuild suite
  could not express illegal transitions because there was no builder surface
  to reject.

The engineering-standards track (`E4`) listed these as intended work; this
note records the shipped design and the rejected placements. The process
counterpart for error and rustdoc contracts is
[the E5 note](../process/2026-12-03-error-and-rustdoc-contracts.md); the
scope moves are recorded in
[the Rust engineering standards](../process/2026-11-11-rust-engineering-standards.md),
[the 0.9.0 work breakdown](../process/2026-11-10-0-9-0-work-breakdown.md),
and [the implementation order](../process/2026-11-10-0-9-0-implementation-order.md).

## Decision

### A dependency-free `crates/ids` leaf

A new leaf crate, `crates/ids`, owns the seven identifier newtypes plus
`RetryClass` as the shared scalar vocabulary. It has no dependencies (beyond
`std`/`core`) and no knowledge of HTTP, gRPC, protobuf, the worker wire, or
the registry.

The placement is forced by the dependency graph:

- `client-protocol` is the client-facing IR leaf. The worker axis cannot
  depend on it, and loading it with `RequestId`/`WorkerId` would put client
  vocabulary on the worker side.
- `worker-protocol` is the worker wire contract. It must not carry client or
  domain vocabulary, and making the engine depend on it for `RequestId` would
  invert the ownership of the core-side model.
- A single small crate is the only location all three axes (engine,
  transport, worker) can depend on without a cycle, while keeping the types
  identical across them.

This is a deliberate exception to the "no micro-crates per module" non-goal in
[the Rust engineering standards](../process/2026-11-11-rust-engineering-standards.md).
The exception is narrow: the crate exists as shared *vocabulary*, not as a
per-module split, and every type is a validated scalar wrapper. If it grows a
single transport, serde, or runtime dependency, the exception is void and the
type belongs somewhere else.

### Seven newtypes, one construction rule

Each type has a private field, a checked constructor (`try_new`) that returns a
typed validation error, and accessors (`as_str`/`as_u32`/`as_u64`). None has
`From<String>`, `DerefMut`, or a public tuple field; construction must go
through validation.

| Type | Invariant |
|---|---|
| `RequestId` | non-empty, at most 512 ASCII bytes |
| `ModelId` | 1-64 bytes, `[A-Za-z0-9_-]` only |
| `VersionId` | 1-64 bytes, `[A-Za-z0-9._-]` only, no `..`, no leading or trailing `.` |
| `WorkerId` | `u32`, 0-based; wraps the existing worker slot identity |
| `StreamId` | non-empty, at most 128 ASCII bytes, no control characters |
| `RouteId` | non-empty, at most 512 ASCII bytes, no control characters |
| `SequenceId` | `u64` |

The validation rules are the ones already enforced at the entry
points, not a new policy: `RequestId` reuses the existing
`is_valid_request_id` check, and the model/version rules moved down from
`engine::validation`. Tightening a rule would change accepted wire input and
was out of scope.

**Two different sequence concepts are not conflated.** `SequenceId(u64)`
is the worker-internal continuous-batching sequence identity used by the SDK. The
wire `RequestMeta.sequence_id` (`src/proto/liteserver.proto`) is an
`Option<String>` cross-request affinity hint used to bias routing; it is not a
`SequenceId` and is never converted into one. The note records the
distinction so a later cleanup does not "unify" two unrelated values.

Typed IDs apply at **boundaries only**: transport entry points, public engine
signatures, and the worker-facing conversion points. `RequestId` is typed
through T1 (`RequestContext`) and T2 (the decoded extensions type);
`ModelId`/`VersionId` are typed at the boundaries, and `WorkerId`/`StreamId`/
`RouteId` are typed at the execution, stream, and resolved-request boundaries.
Protobuf messages, the codec IR, and internal map keys keep `String`/`u32`
where typing them would be a large mechanical migration that creates no new
invariant. Old paths stay reachable through re-exports.

### Curated `#[non_exhaustive]`

Only the types whose evolution is expected and whose matches are
error/status-oriented are marked:

- `ApiProtocol`
- `CanonicalError`, whose fields are now private behind a builder and
  accessors
- `ErrorKind`
- `WorkerStatus`
- the public error enums that gained variants during the E5 restructuring

Stable domain enums are deliberately **not** marked. `#[non_exhaustive]` is a
one-way door: it forces wildcard arms downstream and hides the exhaustive
check that catches a missing case. Blanket-marking every public enum would
trade compile-time exhaustiveness for a future convenience we do not need.

### Sentinel string to enum

The parsed handshake's `status: String` plus `legacy: bool` is replaced by a
`WorkerHandshakeStatus` enum whose serde representation is byte-identical to
the wire names (`"ready"` stays `"ready"`); `legacy` is derived from the
protocol version rather than stored. The wire struct in `worker-protocol`
keeps the same JSON field and value; only the core-side parsed model and its
readiness check changed. This preserves the v2/legacy compatibility window and
the worker parity contract.

### Sealed ports and explicit exceptions

The internal ports are sealed with a private supertrait in a private module:
`WorkerTransport` (`crates/engine/src/transport/mod.rs`), `MetricsSink`
(`crates/engine/src/application/ports.rs`), `ModelRepository`
(`crates/engine/src/application/model_repository.rs`), and
`WorkerStreamPort`/`WorkerStreamSession`/`WorkerStreamHandle`
(`crates/engine/src/application/stream_port.rs`). Only the engine may add
implementations.

Two exceptions are explicit and documented:

- **`HealthReporter` stays unsealed.** Its only implementation lives in
  `transport-grpc` (`crates/transport-grpc/src/grpc/`). Sealing it would force
  `engine` to depend on `tonic`, a layering inversion the architecture gate
  forbids. The trait is documented as an intentional open seam.
- **`Backend`/`ChatBackend` stay open.** Model authors implement them, so they
  follow the additive-only rule (defaults or capability gating) rather than
  sealing.

### Builders without privatizing `ServerConfig`

`ServerConfig` keeps its public fields and `Default`; it gained an **additive**
`ServerConfigBuilder` (setters plus a validating `build`) so callers can opt
into checked construction. E4 said "use builders", not "privatize fields", and
the existing struct literals encode no new invariant that privatizing would
protect. Privatizing would be churn without a safety gain.

`WorkerLaunchSpec` gained a builder, and `ResolvedRequestParts` /
`ExecutionContextParts` gained checked construction so illegal combinations
fail at the construction site. These are the inputs where partial construction
is actually dangerous.

### Compatibility

The change breaks the public Rust API (private fields, fallible constructors,
sealed ports, `#[non_exhaustive]`). The break is accepted under 0.x minor
semantics, is recorded in `docs/migration.md` (M14-M18 and the accessor
renames in M21), and was caught by the semver gate with an explicit
`--release-type minor`. The HTTP/gRPC wire does **not** change:
protobuf stays `String`/`u32`, and the error/body snapshots stay
byte-identical.

## Alternatives considered

**Put the IDs in `client-protocol`.** Rejected: `client-protocol` is a
client-facing leaf, and the worker axis cannot depend on it without pulling
client vocabulary across the boundary. Two copies of `RequestId` would be
worse than one small crate.

**Put the IDs in `worker-protocol`.** Rejected: `worker-protocol` is the wire
contract for workers. Hanging client/domain IDs on it makes `engine` depend on
a wire crate for domain vocabulary and invites protocol drift into unrelated
types.

**Split six IDs into one crate and keep `SequenceId` in `worker-sdk`.**
Rejected: two homes for the same family make import choices arbitrary and
guarantee a later merge. `SequenceId` lives in `crates/ids` and `worker-sdk`
re-exports it.

**Privatize all `ServerConfig` fields.** Rejected: there is no new invariant
to enforce and the migration would touch dozens of literals for no safety
gain. The builder is additive and lets callers adopt it incrementally.

**Seal `HealthReporter` too.** Rejected: its implementation is in
`transport-grpc`; sealing forces `engine` to depend on `tonic`, which the
layering gate rejects. The exception is documented rather than hidden.

**Blanket `#[non_exhaustive]` on all public enums.** Rejected: it is a
one-way door and destroys exhaustive-match checking for stable domain enums.
It is applied only to the error/status types whose evolution is expected.

## Verification

- `crates/ids` exists, is dependency-free, is a workspace member, and passes
  `tools/check_architecture.py` and `tools/check_workspace.py`.
- All seven newtypes have private fields and checked constructors; no
  `From<String>`, `DerefMut`, or public tuple field can bypass validation.
  Property tests cover each validation rule (boundary lengths, character sets,
  `..`, leading/trailing dot, control characters).
- `RequestContext.request_id` and the model/version/worker/stream/route
  boundary conversions are typed; the wire `sequence_id` remains an
  affinity-hint `String`.
- The curated set is `#[non_exhaustive]` with wildcard arms added; stable
  domain enums are unchanged. `trybuild` cases prove the rejected
  constructions fail to compile.
- `WorkerHandshakeStatus` parses the same wire JSON and preserves `"ready"`;
  worker parity and handshake tests stay green.
- The listed ports are sealed; `HealthReporter`, `Backend`, and `ChatBackend`
  are documented as open with reasons.
- `ServerConfigBuilder`, the `WorkerLaunchSpec` builder, and checked
  request-part construction exist; `ServerConfig` still has public fields and
  `Default`.
- HTTP/gRPC wire output is unchanged; client-protocol error snapshots and the
  metric contract are byte-identical.
- `docs/migration.md` records the breaking public Rust API (M14-M18, M21); the
  semver gate ran with `--release-type minor`.

## Consequences

- **Call-site breadth was contained.** Model/version IDs appear in dozens of
  files; converting boundaries and public signatures only, keeping internal
  map keys raw, and splitting the work by ID family kept the diff reviewable.
- **The semver gate reported the expected minor break.** It was declared
  explicitly with `--release-type minor` and recorded in the migration note.
- **`#[non_exhaustive]` is irreversible.** The curated set limits the cost;
  stable domain enums keep exhaustive matches.
- **trybuild `.stderr` expectations are toolchain-sensitive.** The toolchain
  is pinned; expectations are regenerated only for intentional changes.
- **Validation did not tighten.** The exact existing checks moved down into
  the newtypes, so accepted wire input is unchanged; a rule change remains a
  separate decision with wire tests.
- **The two sequence concepts are documented apart.** The note and rustdoc
  state that `SequenceId(u64)` is worker-internal and the wire `sequence_id`
  is a routing hint, so a later cleanup does not merge them.
- **The micro-crate exception is on a leash.** `crates/ids` is
  dependency-free and frozen except for the vocabulary types; the exception
  lapses if it gains a transport or runtime dependency.
