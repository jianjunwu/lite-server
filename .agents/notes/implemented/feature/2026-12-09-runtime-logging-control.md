# Agent Note: Runtime logging control via /v2/logging

Status: implemented

## Problem

Triton operators can read and adjust server logging at runtime through
`GET/POST /v2/logging`. lite-server's log filtering was fixed at process
start: `src/logging.rs` built a main filter and an info file filter once,
`RUST_LOG` overrode the configured level, and the control-plane audit target
(`lite_server::audit`) was deliberately pinned to `info` in every filter so
an operator cannot silence the audit trail by accident. Changing verbosity
meant editing config and restarting, which is exactly what an operator
debugging a live incident cannot do. The gap assessment in
[the Triton parity gap assessment](2026-12-03-triton-parity-gap-assessment.md)
listed the logging endpoint as missing.

Two structural obstacles stood in the way. First, the tracing subscriber is
installed once per process; a re-`serve` in the same process must not hand
out a control handle that reports "updated" while the real subscriber keeps
the old filter. Second, when a valid `RUST_LOG` is in effect it is the
operator's explicit override — a network client silently rewriting it would
subvert the person closest to the machine.

## Decision

The work landed in three layers.

Control seam, in `crates/transport-common/src/log_control.rs`:

- A narrow `LogLevelControl` trait (`current_level` / `set_level` /
  `env_locked` / `log_file`) plus the `LogLevel` enum, with no
  tracing-subscriber types in any signature, so the root crate's subscriber
  generics never leak into the transports. `AppState` carries
  `Option<Arc<dyn LogLevelControl>>`, injected post-construction like
  `access_control`; `None` (including every test-constructed state) makes
  the endpoint answer 503.

Reloadable filters and ownership, in `src/logging.rs` and
`src/logging/control.rs`:

- The main filter became a `tracing_subscriber::reload::Layer<EnvFilter>`;
  the info-file sink reloads by swapping its whole filtered fmt layer. The
  error file filter is deliberately not reloadable — it stays error-only.
- `RuntimeLogControl` erases both typed reload handles into closures and
  applies an update to the info filter first, then the main filter, rolling
  the info filter back when the main reload fails: the pair moves together
  or the update reports the inconsistency, never a silent split. Rebuilt
  filters reuse the startup directive shape (level normalization, server
  targets, pinned dependencies) and always re-pin `lite_server::audit=info`.
- `logging::init` returns the guard plus an optional control. A
  process-level `OnceLock` stores the control of the first successfully
  installed subscriber: a re-`serve` returns the same `Arc` (its reloads
  still hit the live filters), and when `try_init` fails with the slot empty
  an external subscriber owns the process and `init` returns `None`.
- `build_filter` now also reports whether a valid `RUST_LOG` supplied the
  filter; that flag is the control's `env_locked`. An invalid `RUST_LOG`
  that fell back to the configured level leaves the endpoint writable.

HTTP surface, in `crates/transport-http/src/http/handlers/logging.rs`:

- `GET/POST /v2/logging` with the Triton field subset `log_file`,
  `log_info`, `log_warning`, `log_error`, `log_verbose_level`, `log_format`.
  GET returns the full state; POST merges a partial update over it and
  returns the full resulting state. The level mapping is
  trace=(all true, 2), debug=(all true, 1), info=(all true, 0),
  warn=(false, true, true, 0), error=(false, false, true, 0),
  off=(all false, 0); verbose levels ≥ 2 normalize onto trace/2, and any
  combination a leveled filter cannot express (a severity gap, verbose
  logging with a severity off, negative verbose) is a 400.
- Any `log_file` network update and every non-default `log_format` are 501;
  a locked filter is 409 for GET and POST; a missing control is 503 via the
  new `AppError::Unavailable` variant (code `unavailable`, not retryable).
  Unknown fields, wrong types, and explicit nulls are 400 through
  `deny_unknown_fields` + strict optional-field deserialization.
- Every successful POST writes a `logging_update` control-plane audit
  record after the level moved — the pinned audit directive keeps the
  record visible even when the update turned logging off.
- The route is registered in the static admin table with no auth wiring of
  its own: `classify_http_path` already classes it Admin, so the
  fail-closed default, the access-control middleware, and the cross-site
  CSRF guard apply unchanged. The `/v2` metadata `extensions` list gained
  `logging`.
- Changes are runtime-only; nothing is persisted and a restart returns to
  the configured level.

`docs/protocol.md` documents the endpoint, the field mapping, the error
codes, and the deviation from full Triton logging semantics;
`docs/observability.md` and both configuration references state the
Rust-core-only scope, the non-persistence, and the `RUST_LOG` lock.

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

**Reload the info filter's inner `EnvFilter` instead of the whole filtered
fmt layer.** Rejected as unnameable: a per-layer `reload::Handle` over
`Filtered<fmt::Layer<..>>` drags the entire layered subscriber type into the
control's signature; wrapping the whole sink layer and erasing the handle
into a closure keeps the generics inside `logging::init`.

## Consequences

- Operators can raise verbosity during an incident without a restart, from
  Triton-fluent tooling, with every change attributed in the audit trail.
- **Runtime-only state.** A restart silently discards runtime changes;
  `docs/observability.md` and `docs/protocol.md` say so explicitly.
- **Rust core only.** Worker (Python) logging is unaffected; the docs state
  the scope so operators do not expect worker logs to follow.
- **Field-subset surprise.** Shapes Triton accepts (log destination or
  format changes, severity gaps) return 501/400 here; the protocol doc
  enumerates the exact subset and error for everything else.
- **Global-state discipline.** The process-level `OnceLock` trades purity
  for correctness across re-serve; the reuse and external-subscriber paths
  are pinned by tests so the fake-success regression cannot return.
- `AppError::Unavailable` (503, code `unavailable`) is a new shared error
  row available to future in-process-capability endpoints.

## Verification

- Unit: `src/logging/control.rs` (joint reload, rollback on partial
  failure, env-lock refusal, re-serve reuse, external-subscriber `None`,
  audit pin at off/error/warn), `src/logging.rs` (valid/invalid/absent
  `RUST_LOG` lock flag, external subscriber via the testkit global),
  `crates/transport-common/src/log_control.rs` (level parsing),
  `crates/transport-http/src/http/handlers/logging.rs` (full GET state per
  level, partial-merge POSTs, every error code, audit on success including
  `off`), and the route-table/`classify_http_path` assertions.
- End-to-end: `tests/triton_logging_e2e.rs` boots real servers for the
  default GET, POST debug/off round-trips, the 400/501 surface, the
  valid/invalid `RUST_LOG` lock, admin-key auth and the cross-site CSRF
  rejection, the `logging` extension claim, restart-reverts-to-config, and
  an in-process re-serve reuse check against the real global subscriber.
