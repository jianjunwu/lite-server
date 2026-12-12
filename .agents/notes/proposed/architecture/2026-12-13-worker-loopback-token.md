# Agent Note: Per-worker loopback token for ctx.server

Status: proposed

## Problem

When `access_control` configures an admin or inference key, a worker's
loopback `ctx.server` calls (registry list, metrics scrape, cross-model
infer) are rejected with 401: the worker is launched with only
`--server-http`, and `ServerProxy` sends no credential. Forwarding the
configured admin key to workers would hand model code an admin credential,
which conflicts with the fail-closed access-control defaults.

## Proposal

- The core generates a random 128-bit token per worker process at spawn and
  passes it through the environment as `LITESERVER_WORKER_TOKEN`. It is never
  placed in argv, logs, error bodies, or metrics labels.
- The Python `ServerProxy` and the Rust worker SDK `ServerProxy` send
  `x-lite-worker-token` on every loopback call.
- The HTTP access-control middleware accepts the token only when:
  - the transport peer is loopback (from `ConnectInfo`, never XFF), and
  - the method/path is in the worker allowlist: `GET /v2/models`,
    `GET /metrics`, `POST /v2/models/{model}/infer`, and
    `POST /v2/models/{model}/versions/{version}/infer`.
- A token-authenticated request bypasses the endpoint-class key gate and the
  admin CSRF check (a worker is not a browser), and is marked in the
  `RequestContext` so the per-model `policies.auth` gate can honor the worker
  principal.
- Tokens are stored in `WorkerManager` and revoked when the worker exits,
  is unloaded, or is replaced by a respawn. Validation is constant-time.

## Alternatives considered

- Forward the configured admin/inference keys to workers. Rejected: model
  code could read and replay an admin credential.
- Only document the limitation and warn at startup. Rejected: leaves
  `ctx.server` unusable whenever keys are configured.
- A dedicated unauthenticated internal listener. Deferred: it duplicates the
  HTTP surface; the scoped token keeps the public listener as the only
  surface while granting a narrow worker capability.

## Acceptance criteria

- With keys configured, a valid worker token allows registry list, metrics
  scrape, and cross-model infer; absent/invalid tokens keep the existing 401
  behavior.
- The token is rejected for non-loopback peers, for admin mutation paths, and
  after revocation.
- Python and Rust workers send the header; the token never appears in argv,
  logs, or client-visible errors.
- Unit tests cover the allowlist and revocation, and an end-to-end `@route`
  cross-model inference succeeds with keys configured.

## Risks

- Model code can read its own worker token. The allowlist limits it to
  read/infer on loopback; it cannot mutate admin state.
- The middleware must not bypass CSRF for browser-originated requests: the
  custom header cannot be set cross-origin without a failing preflight, and
  the peer must be loopback.
- The per-model auth bypass must key off the token-authenticated
  `RequestContext` marker, not merely the loopback peer address.
