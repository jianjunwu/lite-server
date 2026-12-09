# Agent Note: CLI status and models subcommands

Status: proposed

## Problem

The `lite-server` CLI (`python/lite_server/`) can start a server, manage model
repositories, and run benchmarks, but it cannot answer the two questions an
operator asks most against a running server: "is it up and healthy?" and
"what is loaded?". Today those questions require hand-rolled `curl` calls
against `/v2/health/ready` and `/v2/repository/index`, with manual handling of
admin API keys and JSON parsing. This is an operator-convenience proposal, not
a claim that Triton provides equivalent server-side CLI subcommands.

This note is a proposal only; no implementation is scheduled.

## Proposal

If approved, add two read-only CLI subcommands that talk to a running
server's HTTP admin surface:

- `lite-server status` — server-level liveness/readiness and summary: calls
  `/v2/health/live` and `/v2/health/ready`, prints a compact verdict and exits
  non-zero when not ready, so it composes into shell health checks.
- `lite-server models` — model-level inventory: calls the repository index
  (and per-model detail where needed), prints name, versions, state, and
  active version in a table, with a `--json` flag for scripting.

Both take `--url` (default `http://127.0.0.1:8000` or the configured port),
read the admin API key from the existing environment/config conventions rather
than a new flag-first secret flow, and never mutate server state. The CLI
stays a thin HTTP client: no new server endpoints, no direct registry access,
no bypass of the admin access-control surface.

## Alternatives considered

**Tell operators to use curl.** Rejected as the long-term answer: auth headers,
CSRF-free read paths, and JSON wrangling are exactly the friction a CLI
exists to remove; but it is the correct interim answer while this stays
proposed.

**Expose the queries through gRPC instead of HTTP.** Rejected for a first
version: the admin HTTP surface already exists with stable JSON shapes, and a
Python CLI gains nothing from generating proto stubs for read-only calls.

**Add mutating subcommands (load/unload) at the same time.** Rejected:
read-only status commands are safe to run anywhere and need no confirmation
flow; mixing them with lifecycle mutations would force confirmation and
permission design into what should be a trivially safe tool. Mutations can be
a follow-up proposal if demand appears.

## Acceptance criteria

- `lite-server status` exits 0 when the server is ready and non-zero
  otherwise, with the verdict readable by a human and parseable by `--json`.
- `lite-server models` lists every indexed model with versions, state, and
  the active version, matching the repository index response.
- Both honor the existing admin-key configuration and fail with a clear error
  (not a traceback) when auth is required and missing.
- When the server is down, both commands exit non-zero with a clean connection
  error rather than a traceback.
- pytest coverage exercises both against a real server fixture, and the CLI
  help/`docs/` mention the subcommands.

## Risks

- **Duplicated surface.** The CLI becomes a third consumer of the admin JSON
  shapes (after the WebUI and scripts); shape changes must consider it, though
  its read-only nature limits the blast radius.
- **Secret handling.** Printing or logging the admin key would be a
  regression; the commands must follow existing redaction conventions.
- **Scope creep.** A successful `status`/`models` invites load/unload requests;
  keeping mutations out is a deliberate boundary, not an oversight, and any
  change to that boundary deserves its own note.
