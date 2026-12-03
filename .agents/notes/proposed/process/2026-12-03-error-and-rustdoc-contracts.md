# Agent Note: Error and rustdoc contracts

Status: proposed

## Problem

The 0.9.0 error surface and its documentation are inconsistent, and the gaps
are both structural and mechanical:

- **String and tuple errors.** Many engine error paths still carry `String`
  payloads, and `AppError` has positional variants such as
  `VersionNotFound(String, String)` and `VersionAlreadyLoaded(String, String)`
  (`crates/engine/src/error.rs`). Callers cannot distinguish which string is
  the model and which is the version, and there is no `#[source]` chain.
- **`anyhow` in the wrong layer.** `engine` implements `From<anyhow::Error>`
  for `AppError` (`crates/engine/src/error.rs`); the generic bridge erases the
  failure type on a library boundary. `run_server` (`src/lib.rs`) returns
  `Box<dyn std::error::Error + Send + Sync>` instead of the crate's own error.
- **Retry classification is split.** `RetryClass`
  (`crates/client-protocol/src/error.rs`) is the wire vocabulary;
  `AppError::retry_class` (`crates/engine/src/error.rs`) maps it; the ensemble
  has its own `is_retryable_error` policy (`crates/engine/src/ensemble/assemble.rs`);
  and `BackendError` exposes a boolean `retryable()` (`crates/worker-sdk/src/error.rs`).
  Four places can disagree about what "retryable" means.
- **Rustdoc API-guideline debt.** 167 of 179 public `Result` functions lack
  `# Errors`, 10 public panic paths lack `# Panics`, and several `get_*`
  accessors violate the API guidelines. `RUSTDOCFLAGS="-D warnings"` cannot
  catch a contract that was never written.

The engineering-standards track (`E5`) defines the intent; this note records
the concrete restructuring and staging. The process counterpart is
[the E4 note](../architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md);
the scope moves are recorded in
[the Rust engineering standards](../../implemented/process/2026-11-11-rust-engineering-standards.md),
[the 0.9.0 work breakdown](../../implemented/process/2026-11-10-0-9-0-work-breakdown.md),
and [the implementation order](../../implemented/process/2026-11-10-0-9-0-implementation-order.md).

## Proposal

### Structured errors with `thiserror`

Convert the following to `thiserror` enums with `#[source]` where a cause
exists, preserving the current `Display` text byte-for-byte:

- `QueueError` (`crates/engine/src/inference_queue.rs`)
- `LpmError` (`crates/engine/src/streaming/lpm.rs`)
- `PickError` (`crates/engine/src/worker/routing.rs`)
- `ConfigPatchError` (`crates/engine/src/application/admin/config.rs`)
- `CanaryWeightsError` (`crates/engine/src/application/admin/control.rs`)
- `CodecError` (`crates/client-protocol/src/error.rs`)
- `HandshakeParseError` (`crates/engine/src/worker/protocol.rs`)
- `ArgsError` (`crates/worker-runtime/src/runtime/args.rs`)

`CodecError` already has `Serialization(serde_json::Error)`; it gains
`#[source]` rather than a stringified variant. `HandshakeParseError`'s
`Json`/`UnsupportedVersion` payloads become typed where doing so preserves the
current message.

`AppError` keeps variants whose payload is a deliberately opaque,
already-sanitized client message (for example `Internal(String)` where the
string is the final wire text). That exception is documented on the enum.
Variants that carry an ID or path become structured fields:

- `ModelNotFound(String)` -> a record with a `ModelId`.
- `VersionNotFound(String, String)` / `VersionAlreadyLoaded(String, String)` ->
  `{ model: ModelId, version: VersionId }` (or the pre-typed ID types landed by
  E4).
- Path-bearing variants get a named path field rather than a positional
  `String`.

The `Display`/HTTP/status/code mapping and the four `client-protocol` error
snapshots stay byte-identical; any diff is a regression.

### Remove the `anyhow` bridge

Delete the generic `From<anyhow::Error>` (and the equivalent
`From<Box<dyn Error>>`) conversion after confirming there are no callers.
`anyhow` remains a CLI/binary convenience and never appears in a library
public signature. `run_server` returns `AppError` so the crate's own boundary
is typed; the binary may still convert to a process exit.

### One retry vocabulary

`RetryClass` is the single vocabulary for retry decisions. Concretely:

- `BackendError` gains `retry_class()` and keeps its hand-written `Display`
  (the wire message and the existing constructors are unchanged);
  `retryable()` stays as a compatibility shim implemented in terms of
  `retry_class`.
- The ensemble's deliberately narrower policy is named and documented: it
  retries only transient worker-inference failures and treats queue pressure,
  4xx, and crash/readiness handling as out of scope. It is expressed through
  `RetryClass` and has an explicit test so a later edit cannot silently widen
  or narrow it.
- The engine mapping table remains the authority; its compile-time exhaustive
  check (`expected_retry_class` in `crates/engine/src/error.rs`) stays.

### Rustdoc backfill in two stages

Backfill `# Errors` on the 167 public fallible items and `# Panics` on the 10
public panic paths, split by dependency axis:

- **6a — client/codec/worker axis:** `client-protocol`, the `codec-*` crates,
  `worker-protocol`, `worker-sdk`, `worker-backend`, `worker-runtime`, and the
  public worker facade.
- **6b — engine/transport/root/testkit axis:** `engine`, `transport-common`,
  `transport-http`, `transport-grpc`, the root crate, and
  `lite-server-testkit`.

Avoidable panics are removed rather than documented where the fix is local.
Enable `clippy::missing_errors_doc` and `clippy::missing_panics_doc` only in
the final PR, after both stages land, so the workspace does not carry a
workspace-wide lint failure while the backfill is in flight.

### API guidelines

- Rename the three engine `get_*` accessors that violate the guideline
  (`as_`/`to_`/`into_` naming).
- Re-export common types at crate roots.
- Rewrite the six doctests to use `?` instead of `unimplemented!()`/`expect`.
- Keep `Headers::get_all` as an explicit std-mirror exception (or add a
  deprecated alias); do not rename it blindly.

## Alternatives considered

**Use `anyhow` everywhere.** Rejected: library callers must match failure
modes and map them to wire output. `anyhow` erases the type and makes the
mapping table impossible; it belongs only in `main`/CLI.

**Rewrite every `AppError` variant at once.** Rejected: it is a large PR on a
hot file with a byte-stable wire contract. Stage the ID/path variants, keep
the opaque-client-message variants as a documented exception, and guard each
stage with snapshots.

**One giant documentation PR.** Rejected: 167 items across the whole workspace
cannot be reviewed meaningfully and would leave the workspace red for the
whole backfill. Split 6a/6b and enable the lint last.

**Blanket `get_*` renames.** Rejected: some accessors mirror `std`
(`Headers::get_all`). Rename only the three real guideline violations; keep the
std mirror or deprecate it explicitly.

**Keep the per-layer retry booleans and document the differences.** Rejected:
four vocabularies are exactly how a retryable error becomes non-retryable on
the wire. One `RetryClass` plus one named narrow policy is auditable.

## Acceptance criteria

- The eight listed error enums use `thiserror`; `#[source]` is present where a
  cause exists; `Display` text is unchanged.
- `AppError` ID/path variants are structured; opaque client-message variants
  are documented as an explicit exception. The four error snapshots and the
  metric contract are byte-identical.
- No library public signature mentions `anyhow`; the generic bridge is gone;
  `run_server` returns `AppError`; `engine` no longer depends on `anyhow`.
- `RetryClass` is the only vocabulary; `BackendError::retry_class` exists and
  `retryable()` is a shim; the ensemble's narrower policy is named and has a
  test; the engine's per-variant exhaustive check still compiles.
- All public fallible items document `# Errors` (167) and panic paths document
  `# Panics` (10), or the avoidable panics are removed. `cargo doc` with
  `RUSTDOCFLAGS="-D warnings"` is clean.
- `clippy::missing_errors_doc` and `clippy::missing_panics_doc` are enabled in
  `[workspace.lints.clippy]` only in the final PR.
- The `get_*` renames, root re-exports, and `?` doctests land under
  `tests/public_api.rs`/`cargo test --doc` coverage.
- `docs/migration.md` records the error-structuring and `run_server` signature
  changes; the semver gate runs with an explicit minor release type.

## Risks

- **Wire drift.** Restructuring an error can change `Display`, a status, or a
  code. Mitigation: byte snapshots, the frozen mapping table, and treating any
  diff as a regression.
- **Documentation volume.** 167 items is a long backfill. Mitigation: split
  6a/6b, land the lint last, and generate a per-crate checklist so nothing is
  silently skipped.
- **Late lint reveal.** Enabling the lint at the end may surface missed items.
  Mitigation: the final PR is itself the gate; fix remaining items there rather
  than reopening earlier stages.
- **`anyhow` removal breaks a caller.** Mitigation: grep for conversions,
  compile the whole workspace, and keep `anyhow` available to the binary.
- **Retry semantics drift.** Mitigation: one vocabulary, the compile-time
  exhaustive mapping test, and an explicit ensemble-policy test.
- **Public renaming churn.** Mitigation: limit renames to the three real
  guideline violations, re-export old names where practical, and record the
  break in the migration note.
- **Error chains leaking internal detail.** Mitigation: `#[source]` chains are
  for logs and internal callers; the wire rendering continues to use the
  sanitized `CanonicalError` path.
- **Hot-file conflicts.** `error.rs`, `registry/types.rs`,
  `worker-sdk/src/error.rs`, and `tests/public_api.rs` are shared with E4 and
  must serialize.
