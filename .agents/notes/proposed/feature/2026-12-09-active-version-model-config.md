# Agent Note: Unversioned model config resolves the active version

Status: proposed

## Problem

Triton serves `GET /v2/models/{name}/config` without a version segment.
lite-server implements only the versioned form
(`GET/PATCH /v2/models/{m}/versions/{v}/config`, mounted in
`crates/transport-http/src/http/routes.rs`), so unversioned config requests
404 — a gap the assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
marked as missing with a small severity.

The interesting decision is not the route but the resolution rule. Triton
resolves the unversioned config against the numerically highest version.
lite-server's registry has its own notion of which version matters: the
active-version pointer that routing actually uses
(`AdminUseCase::active_version` in
`crates/engine/src/application/admin/health.rs`). With canary or weighted
routing, the highest-numbered version may be receiving no traffic at all;
reporting its config as "the model's config" would describe a version no
client is hitting.

## Proposal

If approved:

- Add a handler for `GET /v2/models/:model_name/config` that resolves the
  model's active version through `AdminUseCase::active_version` and renders it
  through the existing `model_version_config_json` path, so the response is
  byte-identical in shape to the versioned GET — the same redacted config
  wrapper and ETag discipline.
- A model with no active version returns 404, matching the versioned route's
  behavior for a missing version.
- No unversioned PATCH is added. Writes stay on the explicit versioned route,
  where the caller has named the version it intends to mutate; an unversioned
  write that silently retargets when the active pointer moves is a foot-gun.
- `config` is classified as Admin in the access-control table with a
  regression test, and the routes contract test gains the new path.
- `docs/protocol.md` records the deliberate deviation — active version rather
  than Triton's highest-numbered — and notes that the built-in `config`
  segment now shadows a same-named custom `@route`, as it already does for the
  versioned path.
- The `/v2` server-metadata `extensions` list does not gain
  `model_configuration`: the response is lite-server's own config.yaml
  wrapper, not a Triton `ModelConfig`, and advertising the extension would
  promise a schema the endpoint does not speak.

## Alternatives considered

**Resolve the highest-numbered version like Triton.** Rejected: it contradicts
the routing truth. When the active pointer sits on version 2 while version 3
sits idle, Triton's rule reports version 3's config to an operator asking
about the config in effect. The deviation is deliberate and documented.

**Also add unversioned PATCH.** Rejected: an unversioned write whose target
changes with the active pointer invites mutating the wrong version; explicit
versioned writes are the existing, safer contract.

**Redirect to the versioned URL.** Rejected: a redirect forces clients to
handle two response shapes for one logical call and leaks the resolution
decision into client code; serving the resolved config directly keeps the
call self-contained.

**Declare the `model_configuration` extension anyway.** Rejected: the
extension name commits to Triton's `ModelConfig` schema; the wrapper is not
that schema, and an honest extension list is worth more than a longer one.

## Acceptance criteria

- `GET /v2/models/:model_name/config` returns the same body and ETag behavior
  as the versioned GET for the active version.
- A test pins the deliberate deviation: with versions 1 and 2 on disk and the
  active pointer on 1, the unversioned route returns version 1's config.
- No active version yields 404; an invalid model name yields the standard
  error shape; the response passes the existing redaction checks.
- The route is Admin-classified under fail-closed defaults, proven by a
  classification regression test.
- No unversioned PATCH exists; `PATCH` on the unversioned path returns
  405/not-found per the router's normal behavior.
- `docs/protocol.md` documents the active-version deviation and the custom
  `@route` shadowing; `/v2` metadata does not list `model_configuration`.

## Risks

- **Triton-client surprise.** Ported tooling that expects highest-numbered
  resolution gets the active version instead; the protocol doc must present
  this as an intentional deviation, not bury it.
- **Pointer movement between calls.** A config read concurrent with an
  active-version switch may describe the newly active version; this matches
  the semantics of every other active-resolving surface and is accepted.
- **Shadowed custom routes.** A deployment with a custom `@route.get("/config")`
  at the model scope loses it to the built-in; the documented reservation is
  the mitigation, consistent with the versioned path.
