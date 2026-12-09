# Agent Note: Unversioned model config resolves the active version

Status: implemented

## Problem

Triton serves `GET /v2/models/{name}/config` without a version segment.
lite-server implemented only the versioned form
(`GET/PATCH /v2/models/{m}/versions/{v}/config`, mounted in
`crates/transport-http/src/http/routes.rs`), so unversioned config requests
404 — a gap the assessment in
[the Triton parity gap assessment](2026-12-03-triton-parity-gap-assessment.md)
marked as missing with a small severity.

The interesting decision was not the route but the resolution rule. Triton
resolves the unversioned config against the numerically highest version.
lite-server's registry has its own notion of which version matters: the
active-version pointer that routing actually uses
(`AdminUseCase::active_version` in
`crates/engine/src/application/admin/health.rs`). With canary or weighted
routing, the highest-numbered version may be receiving no traffic at all;
reporting its config as "the model's config" would describe a version no
client is hitting.

## Decision

- `GET /v2/models/:model_name/config` is served by
  `model_config_active_handler` in
  `crates/transport-http/src/http/handlers/config_active.rs` (a new file —
  `handlers/config.rs` sits on the file-size baseline). The handler
  validates the model id, resolves the active version through
  `AdminUseCase::active_version`, and renders it through the existing
  `model_version_config_json` path, so the response is byte-identical in
  shape to the versioned GET — the same redacted config.yaml wrapper and
  the same etag discipline. A model with no active version returns the
  standard 404, matching the versioned route's behavior for a missing
  version.
- No unversioned PATCH exists. Writes stay on the explicit versioned route,
  where the caller has named the version it intends to mutate; an
  unversioned write that silently retargets when the active pointer moves
  is a foot-gun. `PATCH` on the unversioned path is the router's standard
  405.
- `config` joined the admin-leaf exclusion list in
  `crates/engine/src/access_control.rs` (`access_log_target`), so both the
  bare and the versioned form classify as Admin — fail-closed to loopback
  when `access_control` is unconfigured. Before this, the bare path fell
  into the custom-`@route` arm and classified as Inference (public by
  default).
- The route-table contract test gained `/v2/models/m/config` with `GET`
  only, plus an explicit PATCH-is-405 assertion; classification regression
  tests pin both forms as Admin.
- `docs/protocol.md` deviation ④ records the deliberate active-version
  deviation, the `@route` shadowing, and the absent
  `model_configuration` extension; the README endpoint tables and reserved
  tail lists name `config`.
- The `/v2` server-metadata `extensions` list did not gain
  `model_configuration`: the response is lite-server's own config.yaml
  wrapper, not a Triton `ModelConfig`, and advertising the extension would
  promise a schema the endpoint does not speak.

## Alternatives considered

**Resolve the highest-numbered version like Triton.** Rejected: it
contradicts the routing truth. When the active pointer sits on version 1
while version 2 sits idle, Triton's rule reports version 2's config to an
operator asking about the config in effect. The deviation is deliberate
and documented.

**Also add unversioned PATCH.** Rejected: an unversioned write whose
target changes with the active pointer invites mutating the wrong version;
explicit versioned writes are the existing, safer contract.

**Redirect to the versioned URL.** Rejected: a redirect forces clients to
handle two response shapes for one logical call and leaks the resolution
decision into client code; serving the resolved config directly keeps the
call self-contained.

**Declare the `model_configuration` extension anyway.** Rejected: the
extension name commits to Triton's `ModelConfig` schema; the wrapper is
not that schema, and an honest extension list is worth more than a longer
one.

## Consequences

- Ported Triton tooling that expects highest-numbered resolution gets the
  active version instead; `docs/protocol.md` presents this as an
  intentional deviation in the deviation table, not buried in prose.
- A config read concurrent with an active-version switch may describe the
  newly active version; this matches the semantics of every other
  active-resolving surface (bare load/unload/reload/download) and is
  accepted.
- `config` is now a reserved built-in tail under `/v2/models/{name}/`: a
  deployment with a custom `@route.get("/config")` at the model scope
  loses it to the built-in, and the same request now classifies as Admin
  instead of Inference. The reservation is documented alongside the
  existing `stats`/`generate` shadowing rule.
- The unversioned read inherits the versioned path's redaction and etag
  behavior by construction (it calls the same use case), so future
  redaction fixes apply to both forms at once.

## Verification

- `crates/transport-http/src/http/handlers/config_active.rs` unit tests:
  versions 1 and 2 registered with the pointer on 1 returns version 1's
  config (the anti-highest-numbered pin); the body equals the versioned
  `model_version_config_json` output including etag and redaction; no
  active version is `ModelNotFound`; an invalid model name is
  `Validation`.
- `crates/engine/src/access_control.rs`:
  `classify_config_is_admin_not_inference` pins both forms as Admin and
  out of `access_log_target`.
- `crates/transport-http/src/http/routes.rs` contract test: the new path
  is registered with GET, PATCH answers 405, and the access-log target
  assertions cover the new tail.
- `tests/triton_config_e2e.rs` boots a real server with versions 1 and 2
  loaded and the pointer on 1: the unversioned GET returns version 1's
  config byte-identical to the versioned GET, PATCH is 405, and an unknown
  model is the standard 404.
