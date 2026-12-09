"""Read-only admin HTTP clients backing the ``status`` and ``models`` CLI commands.

Thin synchronous httpx wrappers around the KServe V2 health endpoints, the
repository index, and the combined health summary. All client construction,
aggregation, and rendering lives here so ``cli.py`` stays a parser/dispatch
shell. Failures surface as one-line messages through the CLI logger — never a
traceback, never a secret.
"""

import json
import logging
import math
import os
from urllib.parse import urlsplit

import httpx

_logger = logging.getLogger("lite_server.cli")

DEFAULT_TIMEOUT = 5.0

# Loopback hosts bypass proxy env vars: a system proxy would route localhost
# through itself and 502 every probe (same idiom as the profile command).
_LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")

# Health endpoints signal "not serving" with 503 — that is data, not an
# error. Only auth failures abort a probe.
_AUTH_STATUSES = (401, 403)


class AdminError(Exception):
    """Fatal status/models failure; the message is safe to log."""


class AdminUsageError(AdminError):
    """Bad CLI input (header syntax, timeout); exits 2 like argparse errors."""


def _normalize_base(url: str) -> str:
    """Join base_url semantics need a trailing slash; add one, never strip."""
    return url if url.endswith("/") else url + "/"


def _is_loopback(url: str) -> bool:
    try:
        host = urlsplit(url).hostname
    except ValueError:
        return False
    return host in _LOOPBACK_HOSTS


def _effective_timeout(args) -> float:
    timeout = getattr(args, "timeout", None)
    if timeout is None:
        return DEFAULT_TIMEOUT
    if not math.isfinite(timeout) or timeout <= 0:
        raise AdminUsageError("--timeout must be a finite positive number")
    return timeout


def _auth_message(method: str, path: str, status_code: int) -> str:
    return (
        f"{method} {path} authentication failed (HTTP {status_code}); "
        "check LITE_SERVER_ADMIN_KEY or -H credentials"
    )


def resolve_headers(header_args, environ=None) -> dict:
    """Merge explicit -H headers with the environment admin credentials.

    ``LITE_SERVER_ADMIN_KEY`` supplies a secret sent as ``Bearer <secret>``
    on the ``authorization`` header by default; ``LITE_SERVER_ADMIN_KEY_HEADER``
    selects a custom header, where the raw secret is sent instead. An
    explicit -H entry naming the selected header always wins over the
    env-derived value. Header names are lowercased by the shared parser.
    """
    from lite_server.cli import _parse_header_args

    env = os.environ if environ is None else environ
    try:
        headers = _parse_header_args(header_args)
    except ValueError as e:
        raise AdminUsageError(f"--header: {e}") from e

    secret = env.get("LITE_SERVER_ADMIN_KEY")
    if secret:
        name = (env.get("LITE_SERVER_ADMIN_KEY_HEADER") or "authorization")
        name = name.strip().lower()
        if not name:
            raise AdminUsageError("LITE_SERVER_ADMIN_KEY_HEADER must not be empty")
        if name not in headers:
            headers[name] = f"Bearer {secret}" if name == "authorization" else secret
    return headers


class _AdminClient:
    """Synchronous httpx client bound to one server base URL."""

    def __init__(self, base_url: str, headers: dict, timeout: float):
        try:
            parsed = urlsplit(base_url)
            if parsed.scheme not in ("http", "https") or not parsed.hostname:
                raise ValueError("expected an http(s) URL with a host")
            self._client = httpx.Client(
                base_url=_normalize_base(base_url),
                headers=dict(headers),
                timeout=timeout,
                trust_env=not _is_loopback(base_url),
            )
        except (TypeError, ValueError, httpx.InvalidURL) as e:
            raise AdminUsageError(f"invalid client options: {e}") from e

    def close(self) -> None:
        self._client.close()

    def request(self, method: str, path: str, **kwargs):
        """Perform one request; transport failures become clean AdminErrors."""
        try:
            return self._client.request(method, path, **kwargs)
        except httpx.HTTPError as e:
            raise AdminError(
                f"cannot reach server ({type(e).__name__}: {e})"
            ) from e

    def expect_200(self, method: str, path: str, **kwargs):
        """Request that must return HTTP 200; auth errors get a dedicated hint."""
        resp = self.request(method, path, **kwargs)
        if resp.status_code in _AUTH_STATUSES:
            raise AdminError(_auth_message(method, path, resp.status_code))
        if resp.status_code != 200:
            raise AdminError(f"{method} {path} returned HTTP {resp.status_code}")
        return resp


def _decode_json(resp, what: str):
    try:
        return resp.json()
    except ValueError as e:
        raise AdminError(f"{what} returned malformed JSON: {e}") from e


def _open_client(args):
    """Build the client or report a usage error. Returns (client, exit_code)."""
    try:
        headers = resolve_headers(getattr(args, "header", None))
        client = _AdminClient(
            args.url, headers, _effective_timeout(args),
        )
    except AdminUsageError as e:
        _logger.error("%s", e)
        return None, 2
    return client, 0


def _probe(client, path: str):
    """One health probe: (is_ok, http_status, detail).

    Any completed HTTP response is data — 503 means "not serving", not an
    error. Only transport failures, auth rejections, and a successful response
    with malformed JSON abort. Non-JSON error bodies have a None detail.
    """
    resp = client.request("GET", path)
    if resp.status_code in _AUTH_STATUSES:
        raise AdminError(_auth_message("GET", path, resp.status_code))
    detail = None
    try:
        detail = resp.json()
    except ValueError as e:
        if resp.status_code == 200:
            raise AdminError(f"{path} returned malformed JSON: {e}") from e
        detail = None
    return resp.status_code == 200, resp.status_code, detail


def _detail_text(detail) -> str:
    if detail is None:
        return "-"
    return json.dumps(detail, ensure_ascii=False)


# ===== status =====

def cmd_status(args) -> int:
    """Probe /v2/health/live and /v2/health/ready; 0 only when both are 200."""
    client, rc = _open_client(args)
    if client is None:
        return rc
    try:
        try:
            live, live_status, live_detail = _probe(client, "/v2/health/live")
            ready, ready_status, ready_detail = _probe(client, "/v2/health/ready")
        except AdminError as e:
            _logger.error("status: %s", e)
            return 1
    finally:
        client.close()

    if getattr(args, "json", False):
        print(json.dumps({
            "live": live,
            "ready": ready,
            "live_status": live_status,
            "ready_status": ready_status,
            "live_detail": live_detail,
            "ready_detail": ready_detail,
        }, indent=2))
    else:
        print(f"Live:  {'true' if live else 'false'}  (HTTP {live_status})")
        print(f"Ready: {'true' if ready else 'false'}  (HTTP {ready_status})")
        print(f"  live detail:  {_detail_text(live_detail)}")
        print(f"  ready detail: {_detail_text(ready_detail)}")

    return 0 if (live and ready) else 1


# ===== models =====

def _aggregate_models(index_rows: list, health_models: list) -> list:
    """Group index rows by model, preserving server row order and row fields.

    Every index row becomes one version entry under its model, including
    disk-only and artifact rows; only the duplicated ``name`` is dropped.
    ``active_version`` comes from /health and is None when the model is
    absent there or reports no active version.
    """
    active_by_name = {}
    for entry in health_models:
        if isinstance(entry, dict) and isinstance(entry.get("name"), str):
            active_by_name[entry["name"]] = entry.get("active_version")

    grouped = {}
    order = []
    for row in index_rows:
        name = row["name"]
        if name not in grouped:
            grouped[name] = {
                "name": name,
                "active_version": active_by_name.get(name),
                "versions": [],
            }
            order.append(name)
        grouped[name]["versions"].append(
            {k: v for k, v in row.items() if k != "name"}
        )
    return [grouped[name] for name in order]


def _models_table(models: list) -> str:
    """Human table: one line per index row; '*' marks the exact active version
    and '-' fills missing values."""
    header = ("NAME", "VERSION", "STATE", "ACTIVE", "TYPE", "REASON")
    lines = []
    for model in models:
        for row in model["versions"]:
            version = row.get("version")
            lines.append((
                model["name"],
                "-" if version is None else str(version),
                str(row.get("state") or "-"),
                "*" if (model["active_version"] is not None
                        and version == model["active_version"]) else "",
                str(row.get("type") or "-"),
                str(row.get("reason") or "-"),
            ))
    widths = [
        max(len(h), max(len(line[i]) for line in lines))
        for i, h in enumerate(header)
    ]
    out = ["  ".join(h.ljust(w) for h, w in zip(header, widths)).rstrip()]
    for line in lines:
        out.append("  ".join(c.ljust(w) for c, w in zip(line, widths)).rstrip())
    return "\n".join(out)


def cmd_models(args) -> int:
    """Inventory from POST /v2/repository/index + GET /health."""
    client, rc = _open_client(args)
    if client is None:
        return rc
    try:
        try:
            index = _decode_json(
                client.expect_200("POST", "/v2/repository/index", json={}),
                "/v2/repository/index",
            )
            if not isinstance(index, dict) \
                    or not isinstance(index.get("models"), list):
                raise AdminError(
                    "malformed /v2/repository/index response: "
                    'expected {"models": [...]}'
                )
            rows = []
            for row in index["models"]:
                if not isinstance(row, dict) \
                        or not isinstance(row.get("name"), str):
                    raise AdminError(
                        "malformed /v2/repository/index response: every row "
                        'must be an object with a string "name"'
                    )
                rows.append(row)

            health = _decode_json(
                client.expect_200("GET", "/health"), "/health",
            )
            if not isinstance(health, dict):
                raise AdminError("malformed /health response: expected a JSON object")
            health_models = health.get("models", [])
            if not isinstance(health_models, list):
                raise AdminError(
                    'malformed /health response: "models" must be a list'
                )
        except AdminError as e:
            _logger.error("models: %s", e)
            return 1
    finally:
        client.close()

    models = _aggregate_models(rows, health_models)

    if getattr(args, "json", False):
        print(json.dumps({"models": models}, indent=2))
    elif not models:
        print("No models found.")
    else:
        print(_models_table(models))

    return 0
