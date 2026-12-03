# Agent Note: Typed boundary IDs and sealed ports

Status: proposed

## Problem

The 0.9.0 codebase passes identifiers, protocol selection, worker status, and
port implementations around as raw values. The gaps are concrete:

- **Raw IDs.** The request-ID stash type is `RequestId(pub String)`, while
  `RequestContext.request_id` itself is a bare `String`
  (`crates/engine/src/request_context.rs`); the worker SDK carries
  `SequenceId(pub u64)` (`crates/worker-sdk/src/sender.rs`). Both expose a
  public tuple field, so every caller can construct or mutate an invalid value.
  `ModelId`, `VersionId`, `WorkerId`, `StreamId`, and `RouteId` do not exist as
  types at all; they travel as `String`, `Option<String>`, or `u32` across the
  engine, the transports, and the worker wire boundary.
- **An open public surface.** `ApiProtocol` and `CanonicalError`
  (`crates/client-protocol/src/error.rs`) are plain public enums/structs, and
  `ErrorKind` (`crates/worker-sdk/src/error.rs`) and `WorkerStatus`
  (`crates/engine/src/registry/types.rs`) have no `#[non_exhaustive]`. Adding a
  variant or field is therefore a breaking change even when the addition is
  expected.
- **Sentinel strings.** The core-side parsed `WorkerHandshake`
  (`crates/engine/src/worker/protocol.rs`) models status as `status: String`
  plus a `legacy: bool`; readiness is the string comparison `status == "ready"`.
  The wire `WorkerHandshakeV2` (`crates/worker-protocol/src/handshake.rs`) also
  carries `status: String`.
- **No sealed ports.** `WorkerTransport`, `MetricsSink`, `ModelRepository`, and
  the `WorkerStream*` traits are public and implementable outside their owning
  crate, so the runtime's internal contracts can be extended by any downstream
  implementation.
- **No builders.** `ServerConfig` (`crates/engine/src/config.rs`) is
  constructed through struct literals, and `WorkerLaunchSpec` plus the
  request-shaped inputs have no checked construction path. The trybuild suite
  cannot express illegal transitions because there is no builder surface to
  reject.

The engineering-standards track (`E4`) already lists these as intended work;
this note records the concrete design and the rejected placements. The process
counterpart for error and rustdoc contracts is
[the E5 note](../process/2026-12-03-error-and-rustdoc-contracts.md); the
scope moves are recorded in
[the Rust engineering standards](../../implemented/process/2026-11-11-rust-engineering-standards.md),
[the 0.9.0 work breakdown](../../implemented/process/2026-11-10-0-9-0-work-breakdown.md),
and [the implementation order](../../implemented/process/2026-11-10-0-9-0-implementation-order.md).

## Proposal

### A dependency-free `crates/ids` leaf

Add a new leaf crate, `crates/ids`, that owns the seven identifier newtypes.
It has no dependencies (beyond `std`/`core`) and no knowledge of HTTP, gRPC,
protobuf, the worker wire, or the registry.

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
[the Rust engineering standards](../../implemented/process/2026-11-11-rust-engineering-standards.md).
The exception is narrow: the crate exists as shared *vocabulary*, not as a
per-module split, and every type is a validated scalar wrapper. If it grows a
single transport, serde, or runtime dependency, the exception is void and the
type belongs somewhere else.

### Seven newtypes, one construction rule

Each type has a private field, a checked constructor (`try_new`) that returns a
typed validation error, and accessors (`as_str`/`as_u32`/`as_u64`). None gets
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

The validation rules are the ones already enforced at the current entry
points, not a new policy: `RequestId` reuses the existing
`is_valid_request_id` check, and the model/version rules move down from
`engine::validation`. Tightening a rule would change accepted wire input and is
out of scope.

**Two different sequence concepts must not be conflated.** `SequenceId(u64)`
is the worker-internal continuous-batching sequence identity used by the SDK. The
wire `RequestMeta.sequence_id` (`src/proto/liteserver.proto`) is an
`Option<String>` cross-request affinity hint used to bias routing; it is not a
`SequenceId` and must not be converted into one. The note records the
distinction so a later cleanup does not "unify" two unrelated values.

Typed IDs apply at **boundaries only**: transport entry points, public engine
signatures, and the worker-facing conversion points. Protobuf messages and the
codec IR keep `String`/`u32`; internal map keys may stay raw (`String`) where
that avoids a large mechanical migration and creates no new invariant. A
`RequestContext.request_id` moves from `String` to `RequestId` at the HTTP/gRPC
entry and at worker-meta conversion, while old paths stay reachable through a
re-export during the transition.

### Curated `#[non_exhaustive]`

Mark only the types whose evolution is expected and whose matches are
error/status-oriented:

- `ApiProtocol`
- `CanonicalError`
- `ErrorKind`
- `WorkerStatus`
- the public error enums that gain variants during the E5 restructuring

Stable domain enums are deliberately **not** marked. `#[non_exhaustive]` is a
one-way door: it forces wildcard arms downstream and hides the exhaustive
check that catches a missing case. Blanket-marking every public enum would
trade compile-time exhaustiveness for a future convenience we do not need.

### Sentinel string to enum

Replace the parsed handshake's `status: String` plus `legacy: bool` with a
`WorkerHandshakeStatus` enum whose serde representation is byte-identical to
the current wire names (`"ready"` stays `"ready"`). The wire struct in
`worker-protocol` keeps the same JSON field and value; only the core-side
parsed model and its readiness check change. This preserves the v2/legacy
compatibility window and the worker parity contract.

### Sealed ports and explicit exceptions

Seal the internal ports with a private supertrait in a private module:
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

`ServerConfig` keeps its public fields and `Default`; it gains an **additive**
`ServerConfigBuilder` (setters plus a validating `build`) so callers can opt
into checked construction. E4 says "use builders", not "privatize fields", and
the existing 199 struct literals / 214 field accesses encode no new invariant
that privatizing would protect. Privatizing would be churn without a safety
gain.

`WorkerLaunchSpec` gains a builder, and `ResolvedRequestParts` /
`ExecutionContextParts` gain checked construction (`try_*` or builder) so
illegal combinations fail at the construction site. These are the inputs where
partial construction is actually dangerous.

### Compatibility

This breaks the public Rust API (private fields, fallible constructors, sealed
ports, `#[non_exhaustive]`). The break is accepted under 0.x minor semantics,
recorded in `docs/migration.md`, and caught by the semver gate with an explicit
`--release-type minor` on the first PR. The HTTP/gRPC wire does **not** change:
protobuf stays `String`/`u32`, and the error/body snapshots stay byte-identical.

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
guarantee a later merge. `SequenceId` moves to `crates/ids` and `worker-sdk`
re-exports it.

**Privatize all `ServerConfig` fields.** Rejected: there is no new invariant
to enforce and the migration touches 199 literals for no safety gain. The
builder is additive and lets callers adopt it incrementally.

**Seal `HealthReporter` too.** Rejected: its implementation is in
`transport-grpc`; sealing forces `engine` to depend on `tonic`, which the
layering gate rejects. The exception is documented rather than hidden.

**Blanket `#[non_exhaustive]` on all public enums.** Rejected: it is a
one-way door and destroys exhaustive-match checking for stable domain enums.
Apply it only to the error/status types whose evolution is expected.

## Acceptance criteria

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
- `ServerConfigBuilder`, `WorkerLaunchSpecBuilder`, and checked request-part
  construction exist; `ServerConfig` still has public fields and `Default`.
- HTTP/gRPC wire output is unchanged; client-protocol error snapshots and the
  metric contract are byte-identical.
- `docs/migration.md` records the breaking public Rust API; the first PR runs
  the semver gate with `--release-type minor`.

## Risks

- **Call-site breadth.** Model/version IDs appear in dozens of files.
  Mitigation: convert boundaries and public signatures only, keep internal map
  keys raw, and split the work by ID family.
- **Semver gate surprise.** The first PR will report a minor break.
  Mitigation: declare `--release-type minor` explicitly and record it in the
  migration note.
- **`#[non_exhaustive]` is irreversible.** Mitigation: curated set only;
  stable domain enums keep exhaustive matches.
- **trybuild `.stderr` sensitivity.** Mitigation: the toolchain is pinned;
  regenerate expectations only for intentional changes.
- **Tighter validation changes accepted input.** Mitigation: reuse the exact
  existing checks; a rule change is a separate decision with wire tests.
- **Two sequence concepts drift back together.** Mitigation: the note and
  rustdoc state that `SequenceId(u64)` is worker-internal and the wire
  `sequence_id` is a routing hint.
- **Micro-crate maintenance.** Mitigation: the crate is dependency-free and
  frozen except for the seven vocabulary types; the exception lapses if it
  gains a transport or runtime dependency.
- **Hot-file conflicts.** `config.rs`, `request_context.rs`,
  `registry/types.rs`, `worker-sdk/src/error.rs`, `tests/public_api.rs`, and
  `tests/compile_fail.rs` are shared with the E5 work and must serialize.
