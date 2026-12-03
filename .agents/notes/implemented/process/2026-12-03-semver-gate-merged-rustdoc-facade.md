# Agent Note: Semver gate for the split facade via merged rustdoc JSON

Status: implemented

## Problem

0.9.0 treats the `lite-server` Rust crate as a public semver API, and the
`public API semver check` CI job enforces it with cargo-semver-checks against
the PR base ref. The workspace split moved the implementation into
`crates/*` and left `lite-server` as a facade of `pub use engine::...`
re-exports. rustc resolves those paths fine — downstream `lite_server::...`
imports compile — but cargo-semver-checks cannot follow cross-crate
re-exports (obi1kenobi/cargo-semver-checks#638, open): rustdoc JSON records
only the facade's own items plus opaque `use` pointers, so the checker
reported 727 `*_missing` failures for items that exist and are public.

Two distinct problem classes hid behind that wall:

1. **Tool visibility.** Every item behind a cross-crate re-export was
   invisible to the checker, so the gate could not validate the facade at
   all.
2. **Genuine drift.** A small set of paths really was lost in the split:
   `pub(crate)` demotions in the HTTP/gRPC adapters
   (`http::handlers::ConfigPatch*`, config handlers, ensemble gRPC helpers),
   helpers whose tonic/axum dependencies moved them across the layering
   boundary (`telemetry::extract_grpc`, `error::ProtocolError`,
   `request_context::context_middleware`), and the `python` module path.

## Decision

**Merge rustdoc JSON before checking.** The semver job now generates rustdoc
JSON for the whole workspace (same flags cargo-semver-checks uses:
`RUSTC_BOOTSTRAP=1`, `--document-private-items --document-hidden-items
--output-format=json`) and runs
[tools/semver_facade_rustdoc.py](../../../../tools/semver_facade_rustdoc.py)
to splice the workspace crates into the facade JSON: dependency items are
copied with offset ids, `use` items targeting workspace crates are rewired to
the merged item ids (so the checker's module-tree walk follows facade
re-exports exactly like rustc), and every item reachable from the facade root
is registered under its `lite_server::...` path — preferring the baseline's
canonical path when an item has several. `cargo semver-checks
check-release --current-rustdoc ... --baseline-rustdoc ...` then compares the
real public surface. The baseline JSON is generated from a checkout of the PR
base ref with the same flags. Self-tests live in
[tools/tests/test_semver_facade_rustdoc.py](../../../../tools/tests/test_semver_facade_rustdoc.py).

**Restore the genuinely lost paths.** Adapter-internal demotions were reverted
(`ConfigPatch*` types and config handlers are `pub` again in transport-http;
`dag_selector_from_grpc`/`header_pool_from_grpc` are `pub` in transport-grpc).
Types that cannot move back across the layering boundary are re-exported
through inline facade modules at their historical paths: `error`,
`request_context`, `telemetry`, `ensemble`. `extract_grpc` is a thin shim
over `engine::telemetry::extract_with`, and the facade regained the (empty)
`python` module. Every restored path has a compile-time assertion in
[tests/public_api.rs](../../../../tests/public_api.rs).

## Alternatives considered

- **`#[doc(inline)]` on the facade re-exports.** Inlines re-exported items in
  rustdoc HTML but not in rustdoc JSON, so the checker still saw an empty
  facade. Rejected after measuring both outputs.
- **Silence or narrow the CI job.** The gate is the only automated check that
  the split preserves the public surface; weakening it would let real drift
  through. Rejected.
- **Move the displaced types back into `engine`.** `extract_grpc` needs
  tonic, `context_middleware`/`ProtocolError` need axum; `engine` is
  transport-free by the layering rule, so the types stay in the adapters and
  the facade bridges the historical paths instead.
- **Restore every removed item to force a green run.** The legacy worker v1
  JSON structs, `HeaderLookup`, and the old handler signatures were deleted
  or reworked deliberately on this branch; resurrecting them would re-add
  dead code and fight the accepted 0.9.0 decisions. They are listed as
  intentional instead.

## Consequences

- The gate went from 727 false `*_missing` failures to a short list of real
  diffs. What remains is intentional 0.9.0 churn, accepted per the work
  breakdown (`.agents/notes/implemented/process/2026-11-10-0-9-0-work-breakdown.md`)
  and expected to pass once the version reads 0.9.0 (0.x minor bump allows
  breaking changes): the deleted legacy worker v1 JSON structs and
  `WorkerManager::pending` (0cd45a7), `http::handlers::mount` and the
  `openai_infer_handler` pair (d92c340, ea79be2), the `HeaderLookup` trait
  (8396d0e, orphan-rule constraint), the `AppError::Python` variant split
  into `NotImplemented`/`Backend`, the `RequestContext.api_protocol` field
  (context split), `WorkerTransport` method-set changes (trait deferred to
  0.10), HTTP handler extractor arity growth (`HttpContext`/`HttpProtocolHint`),
  and new public fields on `AppState`/`ModelVersion`/`ModelConfig`/`QueueItem`
  plus the generated `StreamOpen.bidi`/`RequestMeta.operation`.
- The checker's verdict is only as strong as the merger; the merger mirrors
  rustc name resolution (modules, named and glob re-exports, alias chains)
  and is covered by synthetic-JSON unit tests run in the tools gate.
- `#[doc(inline)]` was considered and rejected: it inlines re-exports in
  rustdoc HTML but not in rustdoc JSON, so it cannot help the checker.
