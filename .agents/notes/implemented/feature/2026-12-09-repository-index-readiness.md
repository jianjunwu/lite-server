# Agent Note: Repository index readiness state and filtering

Status: implemented

## Problem

Triton's `POST /v2/repository/index` accepts an optional JSON body
`{"ready": bool}` and reports each model's `state` (`READY`/`UNAVAILABLE`) with
a `reason`. lite-server's repository index handler took no body and returned
`{"models":[...]}` with disk-oriented fields but no lifecycle state, so an
operator could not ask "which models are actually serving right now?" — the
registry knew (`VersionStatus::is_serving` in
`crates/engine/src/registry/types.rs`), but the index did not say. The gap
assessment in
[the Triton parity gap assessment](2026-12-03-triton-parity-gap-assessment.md)
dispositioned this row as implement in the 0.9.x line.

The subtlety is that the index merges two kinds of rows: versions registered
in the registry (which have a lifecycle state) and disk-only artifacts such as
`.lma` files (which do not). An artifact row must never inherit a `READY`
state from a same-named active version — presence on disk is not evidence of
a loaded, serving version.

## Decision

- The engine owns the join. `AdminUseCase::repository_index` moved out of
  `crates/engine/src/application/admin/catalog.rs` into
  `crates/engine/src/application/admin/repository_index.rs` and now returns
  transport-neutral `RepositoryIndexEntry` rows: the disk facts from
  `scan_repository` (unchanged, so the drift report and the ensemble-scan
  guards are untouched) plus `state` (`READY`/`UNAVAILABLE`) and `reason`.
  `READY` means the version's registry status `is_serving()` (`Ready` or
  `Impaired` — an impaired version still takes traffic) with an empty
  reason; every other registered lifecycle state is `UNAVAILABLE` with its
  stable snake_case word (`pending`, `loading`, `warming_up`, `degraded`,
  `failed`, `unloading`); a disk-only version and every `.lma` artifact are
  `UNAVAILABLE` with reason `not loaded`. Only a row naming a concrete
  version consults the registry, so an artifact (`version: None`) cannot
  inherit a same-named active version's state by construction.
- The HTTP handler moved from the file-size-baselined
  `crates/transport-http/src/http/handlers/admin.rs` into a new
  `crates/transport-http/src/http/handlers/repository.rs`, keeping the
  `{"models":[...]}` wrapper and every pre-existing field (`name`,
  `version`, `path`, `has_config`, `type`, conditional `artifact_source`);
  `state` and `reason` are appended. `admin.rs`'s baseline entry was
  lowered in the same change.
- The request body is optional. An empty or whitespace-only body preserves
  the historical no-filter behavior. A non-empty body is parsed strictly as
  `{"ready": bool}` with `ready` defaulting to false
  (`#[serde(default)]` + `deny_unknown_fields`, plus a first-byte object
  gate because serde would otherwise read a JSON array as a positional
  struct): `null`, bare strings/numbers, wrong-typed `ready`, unknown
  fields, and malformed JSON all return 400.
- The `ready=true` filter lives in the handler, at the transport edge: the
  engine always reports the full joined index, and `ready=false`/absent
  means "no filter" — Triton's filter semantics inside the wrapped shape.
- The `/v2` server-metadata `extensions` list did not gain
  `model_repository`: Triton's extension promises its bare-array repository
  shape, and advertising it would misdescribe the wire format.
  `docs/protocol.md` records the state/reason vocabulary (new Repository
  Index section) and the wrapped-shape deviation (deviation ⑬).
- The WebUI BFF needed no change: `python/lite_server/webui/proxy.py`
  streams every non-GET/HEAD request body upstream verbatim, the viewer
  exemption for `POST /v2/repository/index` in `webui/auth.py` matches on
  the path only (a filter body stays read-only), and the ownership list
  filter operates on the unchanged `{"models": [...]}` wrapper. No pytest
  regression was added because no gap was found; no UI change.

## Alternatives considered

**Adopt Triton's bare-array response.** Rejected: the wrapped shape and its
private fields are already consumed by the WebUI and existing operators;
breaking them buys conformance to a shape no lite-server client asked for.

**Report `READY` from disk presence.** Rejected: a model directory on disk
says nothing about a loaded worker; conflating the two would tell operators a
model is serving when requests to it would fail.

**Require the body unconditionally.** Rejected: every existing caller sends an
empty body; making the body mandatory would break them for no expressiveness
gain, since an absent body already means "no filter".

**Declare `model_repository` and adjust the shape later.** Rejected:
extensions are claims about the current wire contract, not aspirations; the
honest list stays shorter until the shape actually matches.

**Filter in the engine.** Rejected in favor of one filter at the transport
edge: the joined index is a complete projection other adapters (or the drift
surface) can reuse, and a single, documented filter point keeps the
semantics unambiguous.

## Consequences

- Existing callers that POST with no body see the same wrapper, entry order,
  and fields, plus `state`/`reason` on every row — additive, not breaking.
- Operators can now ask `{"ready": true}` for exactly the versions that take
  traffic; `Impaired` reporting `READY` is deliberate (it still serves) and
  the docs point to the health endpoints for per-worker detail.
- The state read is the state at scan time: a version mid-transition may be
  reported in either adjacent state. Accepted — the docs do not promise
  transactional consistency across entries.
- A typo'd body field is a 400, not a silent unfiltered response, because
  unknown fields are rejected.
- The gRPC surface is unchanged; the transport-neutral entry type leaves
  room for a future admin RPC to render the same join.

## Verification

- `crates/engine/src/application/admin/repository_index.rs` unit tests:
  every `VersionStatus` maps to its documented `state`/`reason` pair with
  `Ready`/`Impaired` producing `READY`; a disk-only version is
  `UNAVAILABLE`/`not loaded`; an `.lma` artifact next to a same-named active
  version stays `UNAVAILABLE`/`not loaded`; the join preserves scan order
  and every disk fact.
- `crates/transport-http/src/http/handlers/repository.rs` unit tests: empty
  and whitespace bodies parse as no filter; `{}`/`{"ready": bool}` parse;
  `null`, strings, numbers, arrays, wrong-typed `ready`, unknown fields,
  and malformed JSON are `InvalidRequestBody` (400 at the handler); the
  empty-body response keeps the wrapper and every legacy field; the ready
  filter keeps only serving rows.
- `tests/triton_repository_e2e.rs` boots a real server (port block
  21600-21699) with a loaded v1, a disk-only v2, and a same-named `.lma`
  artifact: wrapper/legacy fields/state/reason verified over HTTP, ready
  true/false/absent/whitespace filtering, all invalid bodies 400, and the
  `/v2` extensions list does not claim `model_repository`.
- `tests/model_repository_test.rs` and `tests/audit_repository.rs` pass
  unchanged — their index assertions (emptiness after delete) are
  field-agnostic and needed no update.
- The BFF proxy/ownership/auth paths were re-read for this change: the
  generic proxy forwards POST bodies (`request.stream()`), the viewer
  exemption is path-only, and the ownership list filter matches the
  unchanged wrapper.
