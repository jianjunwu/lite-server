# Agent Note: CLI status and models subcommands

Status: implemented

## Problem

The `lite-server` CLI could start a server, manage model repositories, and run
benchmarks, but it could not answer the two questions an operator asks most
against a running server: "is it up and healthy?" and "what is loaded?".
Those questions required hand-rolled HTTP calls, manual handling of admin
credentials, and JSON parsing. This is operator convenience, not a claim that
Triton provides equivalent server-side CLI subcommands.

The proposal assumed that the repository index was a GET and contained the
active version. The actual contract is `POST /v2/repository/index`, whose
wrapped rows intentionally omit active-version state. The implementation had
to preserve the complete on-disk inventory without adding a server endpoint
or bypassing access control.

## Decision

Two read-only subcommands live behind thin parser/dispatch wrappers in
`python/lite_server/cli.py`; HTTP, validation, aggregation, and rendering are
in `python/lite_server/cli_admin.py`.

- `lite-server status` GETs `/v2/health/live` and `/v2/health/ready`. HTTP 200
  determines each boolean, and the command exits 0 only when both are true.
  Human output includes both response bodies; `--json` emits `live`, `ready`,
  both HTTP status codes, and both decoded JSON bodies. A non-200 health
  response is a negative probe result, while transport/authentication errors
  and malformed JSON in a 200 response are operational failures.
- `lite-server models` POSTs `{}` to `/v2/repository/index` and GETs `/health`.
  It groups every index row by model, preserving row order and all fields
  except the duplicated model name, and joins `active_version` from the health
  summary. Disk-only versions and artifact rows therefore remain visible.
  The human table marks the exact active version with `*`; `--json` exposes
  the same grouped inventory.
- Both commands default to `http://127.0.0.1:8000`, accept `--url`, `--json`,
  a positive finite `--timeout`, and repeatable `-H`. Loopback clients disable
  proxy-environment lookup so a system proxy cannot break local probes.
- `LITE_SERVER_ADMIN_KEY` supplies a credential without a dedicated secret
  flag. `LITE_SERVER_ADMIN_KEY_HEADER` selects its header, defaulting to
  `authorization`; that header uses `Bearer <key>`, while custom headers use
  the raw value. An explicit `-H` for the selected header overrides the
  environment. The docs recommend environment credentials because literal
  command-line secrets can leak through shell history and process listings.
- Runtime and malformed-response failures return 1 without a traceback;
  invalid arguments return 2. Credentials and request headers are never
  included in diagnostics. No server route, protocol, or registry behavior
  changed.

## Alternatives considered

**Tell operators to use curl.** Rejected as the long-term answer: auth headers,
the POST-based read endpoint, response wrapping, and JSON wrangling are exactly
the friction a CLI exists to remove.

**Expose the queries through gRPC instead of HTTP.** Rejected: the admin HTTP
surface already has stable JSON shapes, and a Python CLI gains nothing from
generating proto stubs for these read-only calls.

**Use only `/health` for model inventory.** Rejected: the health summary does
not include every disk-only and artifact row returned by the repository index.
The two-call join preserves inventory completeness and active-version state.

**Read the server YAML to discover credentials.** Rejected: the admin header
and secret-source names are deployment configuration, not fixed client-side
conventions, and a remote CLI need not have the server config or secret files.
Explicit environment variables work uniformly for local and remote clients.

**Add mutating subcommands at the same time.** Rejected: read-only inspection
needs no confirmation flow and cannot mutate server state. Lifecycle commands
would require a separate proposal.

## Consequences

- The CLI is another consumer of the health and repository-index JSON shapes;
  changes to those shapes must consider both human and `--json` output.
- `models` needs both the admin repository endpoint and the health summary to
  succeed. In deployments that protect those classes with different credentials,
  the caller must supply the corresponding explicit headers.
- Literal secrets supplied through generic `-H` have ordinary command-line
  exposure; environment variables are the documented default.
- The commands remain deliberately read-only. Adding load/unload operations is
  separate work, not a natural extension to slip into this surface.

## Verification

- `.venv/bin/python -m pytest python/tests/test_cli_admin.py python/tests/test_cli.py -n 0`:
  97 passed. Coverage includes ready/not-ready/down, exact JSON shapes,
  malformed responses, loaded/disk-only/artifact aggregation, active versions,
  empty inventory, auth construction and override, secret redaction, proxy
  behavior, invalid URLs, and invalid timeouts.
- `PATH="$PWD/.venv/bin:$PATH" .venv/bin/python -m pytest python/tests/test_cli_status_e2e.py -n 0`:
  10 passed against a real in-process server with a loaded model, an unloaded
  on-disk model, and keyed admin access. Coverage includes human/JSON output,
  missing/wrong/correct credentials, explicit-header override, and secret
  non-disclosure.
- `python tools/verify_agent_notes.py` validates the implemented note structure.
