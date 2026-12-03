# Agent Note: Error and rustdoc contracts

Status: implemented

## Problem

The 0.9.0 error surface and its documentation were inconsistent, and the gaps
were both structural and mechanical:

- **String and tuple errors.** Many engine error paths still carried `String`
  payloads, and `AppError` had positional variants such as
  `VersionNotFound(String, String)` and `VersionAlreadyLoaded(String, String)`
  (`crates/engine/src/error.rs`). Callers could not distinguish which string
  was the model and which was the version, and there was no `#[source]` chain.
- **`anyhow` in the wrong layer.** `engine` implemented `From<anyhow::Error>`
  for `AppError` (`crates/engine/src/error.rs`); the generic bridge erased the
  failure type on a library boundary. `run_server` (`src/lib.rs`) returned
  `Box<dyn std::error::Error + Send + Sync>` instead of the crate's own error.
- **Retry classification was split.** `RetryClass`
  (`crates/client-protocol/src/error.rs`) was the wire vocabulary;
  `AppError::retry_class` (`crates/engine/src/error.rs`) mapped it; the
  ensemble had its own `is_retryable_error` policy
  (`crates/engine/src/ensemble/assemble.rs`); and `BackendError` exposed a
  boolean `retryable()` (`crates/worker-sdk/src/error.rs`). Four places could
  disagree about what "retryable" means.
- **Rustdoc API-guideline debt.** 167 of 179 public `Result` functions lacked
  `# Errors`, 10 public panic paths lacked `# Panics`, and several `get_*`
  accessors violated the API guidelines. `RUSTDOCFLAGS="-D warnings"` could
  not catch a contract that was never written.

The engineering-standards track (`E5`) defined the intent; this note records
the shipped restructuring. The process counterpart is
[the E4 note](../architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md);
the scope moves are recorded in
[the Rust engineering standards](../process/2026-11-11-rust-engineering-standards.md),
[the 0.9.0 work breakdown](../process/2026-11-10-0-9-0-work-breakdown.md),
and [the implementation order](../process/2026-11-10-0-9-0-implementation-order.md).

## Decision

### Structured errors with `thiserror`

The following are `thiserror` enums with `#[source]` where a cause exists,
with the `Display` text preserved byte-for-byte:

- `QueueError` (`crates/engine/src/inference_queue.rs`)
- `LpmError` (`crates/engine/src/streaming/lpm.rs`)
- `PickError` (`crates/engine/src/worker/routing.rs`)
- `ConfigPatchError` (`crates/engine/src/application/admin/config.rs`)
- `CanaryWeightsError` (`crates/engine/src/application/admin/control.rs`)
- `CodecError` (`crates/client-protocol/src/error.rs`)
- `HandshakeParseError` (`crates/engine/src/worker/protocol.rs`)
- `ArgsError` (`crates/worker-runtime/src/runtime/args.rs`)

`CodecError::Serialization(serde_json::Error)` carries `#[source]` rather than
a stringified variant.

`AppError` keeps variants whose payload is a deliberately opaque,
already-sanitized client message; that exception is documented on the enum and
covers `ModelNotFound` and `CodecError::Invalid` alongside the other
opaque-message variants. Variants that carried an ID pair became structured
fields: `VersionNotFound` and `VersionAlreadyLoaded` are struct variants with
typed `{ model: ModelId, version: VersionId }` fields.

The `Display`/HTTP/status/code mapping and the four `client-protocol` error
snapshots stayed byte-identical; any diff was treated as a regression.

### The `anyhow` bridge is gone

The generic `From<anyhow::Error>` conversion is deleted after confirming there
were no callers. `anyhow` remains a CLI/binary convenience and never appears
in a library public signature. `run_server` returns `AppError` so the crate's
own boundary is typed; the CLI text is preserved by `AppError::Startup`, a
raw-`Display` variant whose payload is printed verbatim, and the binary still
converts to a process exit.

### One retry vocabulary

`RetryClass` is the single vocabulary for retry decisions, and it lives in the
dependency-free `ids` crate so every axis shares it; it is re-exported
unchanged at its old paths (`client_protocol::RetryClass`). Concretely:

- `BackendError` has `retry_class()` and keeps its hand-written `Display`
  (the wire message and the existing constructors are unchanged);
  `retryable()` stays as a compatibility shim implemented in terms of
  `retry_class`.
- The ensemble's deliberately narrower policy is named
  `ensemble_step_retry_class` and documented: it retries only transient
  worker-inference failures and treats queue pressure, 4xx, and
  crash/readiness handling as out of scope. It is expressed through
  `RetryClass` and has an explicit test so a later edit cannot silently widen
  or narrow it.
- The engine mapping table remains the authority; its compile-time exhaustive
  check (`expected_retry_class` in `crates/engine/src/error.rs`) stays.

### Rustdoc backfill

Every public fallible item documents `# Errors` and every public panic path
documents `# Panics`, backfilled by dependency axis (client/codec/worker,
engine, and transport/root/testkit).
`clippy::missing_errors_doc` and `clippy::missing_panics_doc` are denied
workspace-wide in `[workspace.lints.clippy]`; generated tonic stubs are the
only lint exception.

Four avoidable engine panics were rewritten rather than documented, and a
poison regression test covers the rewritten path.

### API guidelines

- The `get_` prefix was dropped from the guideline-violating accessors
  (`InferenceQueue::outlier_state`, `ModelRegistry::active_version`,
  `ModelRegistry::strategy`, and the `WorkerManager::outlier_state` variant).
- Common types are re-exported at the `engine` crate root and `AppError` at
  the `lite_server` root.
- The doctests use `?` instead of `unimplemented!()`/`expect`.
- `Headers::get`/`get_all` keep their names as an explicit std-mirror
  exception.

### Compatibility

The restructuring breaks the public Rust API (structured variants,
`non_exhaustive` error enums, the `run_server` signature, accessor renames)
and is recorded in `docs/migration.md` (M18-M22). There is **no runtime or
wire behavior change**: `Display` text, HTTP status/code mapping, snapshots,
and retry behavior are unchanged.

## Alternatives considered

**Use `anyhow` everywhere.** Rejected: library callers must match failure
modes and map them to wire output. `anyhow` erases the type and makes the
mapping table impossible; it belongs only in `main`/CLI.

**Rewrite every `AppError` variant at once.** Rejected: it is a large PR on a
hot file with a byte-stable wire contract. The ID/path variants were staged,
the opaque-client-message variants stayed as a documented exception, and each
stage was guarded with snapshots.

**One giant documentation PR.** Rejected: 167 items across the whole workspace
could not be reviewed meaningfully and would have left the workspace red for
the whole backfill. The backfill was split by axis and the lint landed last.

**Blanket `get_*` renames.** Rejected: some accessors mirror `std`
(`Headers::get`/`get_all`). Only the real guideline violations were renamed;
the std mirror kept its names.

**Keep the per-layer retry booleans and document the differences.** Rejected:
four vocabularies are exactly how a retryable error becomes non-retryable on
the wire. One `RetryClass` plus one named narrow policy is auditable.

## Verification

- The eight listed error enums use `thiserror`; `#[source]` is present where a
  cause exists; `Display` text is unchanged.
- `AppError::VersionNotFound`/`VersionAlreadyLoaded` are structured; the
  opaque client-message variants (including `ModelNotFound` and
  `CodecError::Invalid`) are documented as an explicit exception. The four
  error snapshots and the metric contract are byte-identical.
- No library public signature mentions `anyhow`; the generic bridge is gone;
  `run_server` returns `AppError` with the raw-`Display` `AppError::Startup`
  preserving the CLI text; `engine` no longer depends on `anyhow`.
- `RetryClass` is the only vocabulary; `BackendError::retry_class` exists and
  `retryable()` is a shim; the ensemble's narrower policy is named
  `ensemble_step_retry_class` and has a test; the engine's per-variant
  exhaustive check still compiles.
- All public fallible items document `# Errors` and panic paths document
  `# Panics`; the four avoidable engine panics are rewritten and covered by
  the poison regression test. `cargo doc` with `RUSTDOCFLAGS="-D warnings"` is
  clean.
- `clippy::missing_errors_doc` and `clippy::missing_panics_doc` are denied in
  `[workspace.lints.clippy]`, with generated tonic stubs as the only
  exception.
- The `get_*` renames, root re-exports, and `?` doctests are covered by
  `tests/public_api.rs` and `cargo test --doc`.
- `docs/migration.md` records the error-structuring and `run_server`
  signature changes (M18-M22); the semver gate ran with an explicit minor
  release type.

## Consequences

- **Wire drift was the standing risk and is now guarded.** Byte snapshots, the
  frozen mapping table, and treating any diff as a regression kept
  restructuring from changing `Display`, a status, or a code.
- **The documentation backfill was long but bounded.** Splitting it by axis
  and landing the lint last kept the workspace green throughout; the final
  lint-enabled change was itself the gate that caught stragglers.
- **Error chains are internal-only.** `#[source]` chains serve logs and
  internal callers; the wire rendering continues to use the sanitized
  `CanonicalError` path, so internal detail does not leak.
- **Renaming churn was contained.** Only the real guideline violations were
  renamed, old import paths survive through re-exports, and the break is
  recorded in the migration note.
- **Retry semantics can no longer drift silently.** One vocabulary, the
  compile-time exhaustive mapping check, and the explicit ensemble-policy test
  make a widened or narrowed policy a deliberate, visible edit.
