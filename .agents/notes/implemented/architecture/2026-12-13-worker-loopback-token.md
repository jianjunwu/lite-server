# Agent Note: Per-worker loopback token for ctx.server

Status: implemented

## Problem

When `access_control` configures an admin or inference key, a worker's
loopback `ctx.server` calls (registry list, metrics scrape, cross-model
infer) were rejected with 401: the worker is launched with only
`--server-http`, and `ServerProxy` sent no credential. Forwarding the
configured admin key to workers would hand model code an admin credential,
which conflicts with the fail-closed access-control defaults.

## Decision

The core provisions a per-worker loopback credential and the HTTP boundary
accepts it only for a narrow, loopback-only capability:

- Token lifetime: `WorkerManager` generates a fresh 256-bit token per spawned
  process, at both the initial load and respawn paths. Two
  `uuid::Uuid::new_v4().simple()` values are concatenated. The token is stored
  on the `WorkerProcess` record and dropped with it, so unload, respawn, and
  shutdown revoke it.
- Delivery: the token is passed through the environment as
  `LITESERVER_WORKER_TOKEN`, never argv, logs, error bodies, or metrics
  labels. Both the Python and Rust launch-spec factories set it.
- Wire: workers send the `x-lite-worker-token` request header. The Python
  `server_proxy` and the Rust `worker_sdk::server_proxy::ServerProxy` read the
  variable per call and add the header on every loopback request. The Rust
  proxy's explicit builder (`with_worker_token`) exists for tests; the
  propagation allowlist cannot override the credential.
- Allowlist (`access_control::worker_token_allows`): `GET /v2/models`,
  `GET /metrics`, `POST /v2/models/{model}/infer`, and
  `POST /v2/models/{model}/versions/{version}/infer`. At most one trailing
  slash is tolerated; model and version segments must be non-empty; other
  methods, admin mutations, extra segments, and other reads are rejected.
- Validation: the HTTP access-control middleware computes loopback from the
  transport peer (never `X-Forwarded-For`) and calls
  `WorkerManager::validate_worker_token`, which checks the allowlist first and
  then compares the presented value with every live worker token using a
  constant-time comparison, OR-ing all results without early exit. A valid
  token inserts a `WorkerTokenAuth` request extension and bypasses the
  endpoint-class key gate and the admin CSRF check; the token header is
  stripped from the request before anything downstream (including
  `RequestMeta`) can observe or forward it, for invalid tokens too.
- Handler cooperation: the unary inference handlers read
  `Option<Extension<WorkerTokenAuth>>` and skip the per-model `policies.auth`
  gate (and the unknown-model auth-masking gate) for a worker principal. No
  second-layer admin gate exists on `GET /v2/models`, so the middleware
  bypass suffices there.

## Alternatives considered

- Forward the configured admin/inference keys to workers. Rejected: model
  code could read and replay an admin credential.
- Only document the limitation and warn at startup. Rejected: it leaves
  `ctx.server` unusable whenever keys are configured.
- A dedicated unauthenticated internal listener. Deferred: it duplicates the
  HTTP surface; the scoped token keeps the public listener as the only
  surface while granting a narrow worker capability.

## Consequences

- With keys configured, a valid worker token allows registry list, metrics
  scrape, and cross-model infer; absent, invalid, non-loopback, or revoked
  tokens keep the existing 401 behavior. Admin mutations remain denied.
- Model code can read its own worker token. The allowlist limits it to
  read/infer on loopback, so it cannot mutate admin state or authenticate to a
  different server.
- A compromised worker can still call infer on other models (and list/model
  and scrape metrics); that is the intended capability, not a regression.
- The token is bearer-only and per-process; the process must not expose its
  environment to untrusted code, which already holds the same trust level as
  the model implementation.
