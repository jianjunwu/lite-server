# Agent Note: Runtime logging control via /v2/logging

Status: proposed

## Problem

Triton operators can read and adjust server logging at runtime through
`GET/POST /v2/logging`. lite-server's log filtering is fixed at process start:
`src/logging.rs` builds a main filter and an info file filter once, `RUST_LOG`
overrides the configured level, and the control-plane audit target
(`lite_server::audit`) is deliberately pinned to `info` in every filter so an
operator cannot silence the audit trail by accident. Changing verbosity today
means editing config and restarting, which is exactly what an operator
debugging a live incident cannot do. The gap assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
lists the logging endpoint as missing.

Two structural obstacles stand in the way. First, the tracing subscriber is
installed once per process; a re-`serve` in the same process must not hand out
a control handle that reports "updated" while the real subscriber keeps the
old filter. Second, when a valid `RUST_LOG` is in effect it is the operator's
explicit override — a network client silently rewriting it would subvert the
person closest to the machine.

## Proposal

If approved:

- Define a narrow `LogLevelControl` trait in `crates/transport-common` so the
  root crate's subscriber generics never leak into the transport layer;
  `AppState` carries an optional control handle threaded from
  `src/lib.rs`/`src/main.rs` through `LiteServer` and `HttpServerOptions`.
- In `src/logging.rs`, make both the main filter and the info file filter
  reloadable layers updated together; the error file filter keeps receiving
  only errors. A rebuilt filter reuses the existing level normalization and
  default directives and always re-pins `lite_server::audit=info`.
- When a valid `RUST_LOG` supplied the effective filter, network reads and
  writes are locked (the env var is the authority); when an invalid `RUST_LOG`
  already fell back to the configured level, the endpoint stays writable.
- Re-`serve` reuses the first successfully installed subscriber through a
  process-level shared handle; it must never return a fresh handle whose
  updates do not take effect. If an external subscriber already owns the
  process, the control reports unavailable instead.
- Add a logging handler exposing `GET/POST /v2/logging` with the Triton field
  subset `log_file`, `log_info`, `log_warning`, `log_error`,
  `log_verbose_level`, `log_format`. GET returns the currently expressible
  state; POST applies a partial update and returns the full resulting state.
  The boolean level flags and verbose levels 0/1/2 map onto the existing
  leveled filters; combinations a level filter cannot express (for example
  info on while warning is off) return 400. `log_file` updates over the network
  and any non-default `log_format` return 501. A locked filter returns 409 for
  both GET and POST; a missing control handle returns 503.
- Changes are not persisted — a restart falls back to config — and every
  successful POST writes a control-plane audit record, which the pinned audit
  directive keeps visible regardless of the new level.
- The route inherits the default Admin classification, fail-closed behavior,
  and unsafe-method CSRF protection; no new auth bypass is introduced.
- The `/v2` server-metadata `extensions` list gains `logging`, and
  `docs/observability.md` documents that the control covers the Rust core
  only, that worker logging is unaffected, and that changes do not survive a
  restart.

## Alternatives considered

**Persist runtime changes to config.yaml.** Rejected: a debugging tweak that
silently becomes permanent configuration surprises the next restart and races
with operators editing the file; explicit non-persistence matches Triton's
runtime-only semantics.

**Expose the raw `RUST_LOG` string for writing.** Rejected: it would let a
remote caller craft directives that silence the audit target or explode log
volume; the Triton boolean/verbose field subset constrains updates to shapes
the server can validate and keep safe.

**Make the audit pin overridable through the endpoint.** Rejected: the pinned
audit directive exists because an audit trail that disappears with a logging
setting is not an audit trail; that invariant is load-bearing and stays.

**A bespoke lite-server logging schema instead of Triton's fields.** Rejected:
the point of the endpoint is that Triton-fluent operators and tooling already
know the field names; a private schema would add a second vocabulary for no
expressiveness gain within the supported subset.

## Acceptance criteria

- POST changes take effect on both the main filter and the info file filter
  without a restart; the error file filter still receives only errors.
- The audit target emits at `info` even after the level is raised above it,
  verified by a test that sets a restrictive level and still observes the
  audit record.
- A re-`serve` in the same process applies later POSTs to the live subscriber;
  an externally owned subscriber yields 503, never a fake-success handle.
- With a valid `RUST_LOG` in effect, GET and POST return 409; with an invalid
  `RUST_LOG` that fell back to config, POST works.
- Unrepresentable boolean combinations return 400; `log_file` network updates
  and non-default `log_format` return 501; missing control returns 503.
- Unauthenticated callers are denied under fail-closed defaults and cross-site
  unsafe requests are rejected by the existing CSRF protection.
- GET after POST returns the merged full state; a restart reverts to the
  configured level.
- `/v2` metadata reports the `logging` extension; `docs/observability.md`
  documents scope, non-persistence, and the RUST_LOG lock.

## Risks

- **Partial-filter drift.** Reloading two filters as one logical update can
  leave them inconsistent if one reload fails; the update must treat the pair
  atomically or report failure.
- **Field-subset confusion.** Returning 400/501 for shapes Triton accepts may
  surprise porting operators; the docs must enumerate the supported subset and
  the exact error for everything else.
- **Global-state fragility.** The process-level shared handle trades purity
  for correctness across re-serve; the tests must cover the re-serve path
  explicitly or the fake-success regression returns.
- **Scope misreading.** Operators may expect worker (Python) logs to follow;
  the docs must state the control is Rust-core only.
