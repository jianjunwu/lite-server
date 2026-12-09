"""Unit tests for the ``status`` and ``models`` admin CLI commands.

The httpx layer is faked by patching ``lite_server.cli_admin.httpx`` so no
real network or server is involved; every test exercises the CLI end-to-end
through either ``cli.main`` dispatch or the ``cli_admin.cmd_*`` entry points.
"""

import json

import pytest

from lite_server import cli, cli_admin


# ===== fakes =====

# Raised by FakeClient when the route value is RAISE_CONNECT_ERROR, so the
# exception is an instance of the fake module's own HTTPError subclass.
RAISE_CONNECT_ERROR = object()


def _make_fake_httpx(routes, captured):
    """Build a fake httpx module.

    ``routes`` maps (method, path) to a FakeResponse, an Exception instance
    to raise, or RAISE_CONNECT_ERROR for a connection failure. ``captured``
    is a dict collecting client constructor kwargs and per-request records
    for assertions.
    """

    class FakeHTTPError(Exception):
        pass

    class FakeConnectError(FakeHTTPError):
        pass

    class FakeTimeoutException(FakeHTTPError):
        pass

    class FakeResponse:
        def __init__(self, status_code=200, payload=None):
            self.status_code = status_code
            self._payload = payload

        def json(self):
            if isinstance(self._payload, Exception):
                raise self._payload
            return self._payload

    class FakeClient:
        def __init__(self, **kwargs):
            captured.setdefault("client_kwargs", []).append(kwargs)

        def request(self, method, path, **kwargs):
            captured.setdefault("requests", []).append((method, path, kwargs))
            outcome = routes[(method, path)]
            if outcome is RAISE_CONNECT_ERROR:
                raise FakeConnectError("connection refused")
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        def close(self):
            pass

    return type("FakeHttpx", (), {
        "Client": FakeClient,
        "HTTPError": FakeHTTPError,
        "InvalidURL": FakeHTTPError,
        "ConnectError": FakeConnectError,
        "TimeoutException": FakeTimeoutException,
    })()


def _ok(payload, status=200):
    class FakeResponse:
        def __init__(self, status_code=200, payload=None):
            self.status_code = status_code
            self._payload = payload

        def json(self):
            if isinstance(self._payload, Exception):
                raise self._payload
            return self._payload

    return FakeResponse(status, payload)


def _status_args(**overrides):
    base = {
        "url": "http://127.0.0.1:8000",
        "json": False,
        "timeout": None,
        "header": None,
    }
    base.update(overrides)
    return type("Args", (), base)()


def _models_args(**overrides):
    return _status_args(**overrides)


READY_ROUTES = {
    ("GET", "/v2/health/live"): _ok({"status": "alive"}),
    ("GET", "/v2/health/ready"): _ok({"status": "ready", "models": ["m/1"]}),
}


# ===== parser / dispatch =====

class TestParser:
    def test_status_help_lists_common_options(self, capsys):
        with pytest.raises(SystemExit) as exc_info:
            cli.main(["status", "--help"])
        assert exc_info.value.code == 0
        out = capsys.readouterr().out
        assert "--url" in out
        assert "--json" in out
        assert "--timeout" in out
        assert "--header" in out

    def test_models_help_lists_common_options(self, capsys):
        with pytest.raises(SystemExit) as exc_info:
            cli.main(["models", "--help"])
        assert exc_info.value.code == 0
        out = capsys.readouterr().out
        assert "--url" in out
        assert "--json" in out
        assert "--timeout" in out
        assert "--header" in out

    def test_unknown_command_exits_2(self):
        with pytest.raises(SystemExit) as exc_info:
            cli.main(["statuz"])
        assert exc_info.value.code == 2

    def test_malformed_header_exits_2(self, caplog):
        rc = cli.main(["status", "-H", "no-colon-here"])
        assert rc == 2
        assert "--header" in caplog.text

    def test_dispatch_reaches_cli_admin(self, monkeypatch, capsys):
        captured = {}
        fake = _make_fake_httpx(dict(READY_ROUTES), captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)

        rc = cli.main(["status"])
        assert rc == 0
        assert captured["requests"] == [
            ("GET", "/v2/health/live", {}),
            ("GET", "/v2/health/ready", {}),
        ]


# ===== status =====

class TestStatus:
    def test_both_ready_exits_0(self, monkeypatch, capsys):
        captured = {}
        fake = _make_fake_httpx(dict(READY_ROUTES), captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args()) == 0
        out = capsys.readouterr().out
        assert "Live:  true  (HTTP 200)" in out
        assert "Ready: true  (HTTP 200)" in out
        assert '"status": "alive"' in out

    def test_not_ready_exits_1(self, monkeypatch, capsys):
        routes = {
            ("GET", "/v2/health/live"): _ok({"status": "alive"}),
            ("GET", "/v2/health/ready"): _ok(
                {"status": "not_ready", "reason": "no models available"}, 503,
            ),
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args()) == 1
        out = capsys.readouterr().out
        assert "Live:  true  (HTTP 200)" in out
        assert "Ready: false  (HTTP 503)" in out
        assert "no models available" in out

    def test_draining_live_is_not_ok(self, monkeypatch):
        routes = {
            ("GET", "/v2/health/live"): _ok({"status": "draining"}, 503),
            ("GET", "/v2/health/ready"): _ok(
                {"status": "draining", "reason": "graceful shutdown in progress"}, 503,
            ),
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        args = _status_args(json=True)
        assert cli_admin.cmd_status(args) == 1

    def test_json_shape_exactly_six_keys(self, monkeypatch, capsys):
        fake = _make_fake_httpx(dict(READY_ROUTES), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args(json=True)) == 0
        data = json.loads(capsys.readouterr().out)
        assert set(data.keys()) == {
            "live", "ready", "live_status", "ready_status",
            "live_detail", "ready_detail",
        }
        assert data["live"] is True and data["ready"] is True
        assert data["live_status"] == 200 and data["ready_status"] == 200
        assert data["live_detail"] == {"status": "alive"}

    def test_json_not_ready_reports_status_codes(self, monkeypatch, capsys):
        routes = {
            ("GET", "/v2/health/live"): _ok({"status": "alive"}),
            ("GET", "/v2/health/ready"): _ok(
                {"status": "not_ready", "reason": "x"}, 503,
            ),
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args(json=True)) == 1
        data = json.loads(capsys.readouterr().out)
        assert data["live"] is True and data["ready"] is False
        assert data["ready_status"] == 503
        assert data["ready_detail"] == {"status": "not_ready", "reason": "x"}

    def test_malformed_success_body_exits_1(self, monkeypatch, caplog):
        routes = {
            ("GET", "/v2/health/live"): _ok(ValueError("not json")),
            ("GET", "/v2/health/ready"): _ok({"status": "ready"}),
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args(json=True)) == 1
        assert "malformed JSON" in caplog.text
        assert "Traceback" not in caplog.text

    def test_connection_refused_exits_1_clean(self, monkeypatch, caplog):
        routes = {
            ("GET", "/v2/health/live"): RAISE_CONNECT_ERROR,
        }
        captured = {}
        fake = _make_fake_httpx(routes, captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args()) == 1
        assert "cannot reach server" in caplog.text
        assert "ConnectError" in caplog.text
        assert "Traceback" not in caplog.text

    def test_auth_error_exits_1_without_secret(self, monkeypatch, caplog):
        routes = {
            ("GET", "/v2/health/live"): _ok({"error": "unauthorized"}, 401),
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args()) == 1
        assert "authentication failed (HTTP 401)" in caplog.text
        assert "Traceback" not in caplog.text


# ===== models: fixtures =====

def _index_row(name, version, state, reason=None, kind="python", **extra):
    row = {
        "name": name,
        "version": version,
        "path": f"/repo/{name}/{version}",
        "has_config": True,
        "type": kind,
        "state": state,
        "reason": reason,
    }
    row.update(extra)
    return row


INDEX_ROWS = [
    _index_row("alpha", "1", "ready"),
    _index_row("alpha", "2", "unloaded", reason="not loaded"),
    _index_row("beta", None, "unloaded", reason="artifact not staged",
               kind="artifact", artifact_source="beta_v3.lma"),
]
HEALTH_MODELS = {
    "models": [
        {"name": "alpha", "active_version": "1", "versions": []},
        {"name": "gamma", "active_version": None, "versions": []},
    ],
}


def _models_routes(overrides=None):
    routes = {
        ("POST", "/v2/repository/index"): _ok({"models": INDEX_ROWS}),
        ("GET", "/health"): _ok(HEALTH_MODELS),
    }
    routes.update(overrides or {})
    return routes


# ===== models =====

class TestModels:
    def test_json_aggregation(self, monkeypatch, capsys):
        fake = _make_fake_httpx(_models_routes(), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args(json=True)) == 0
        data = json.loads(capsys.readouterr().out)
        assert set(data.keys()) == {"models"}
        names = [m["name"] for m in data["models"]]
        assert names == ["alpha", "beta"], "server row order must be preserved"

        alpha, beta = data["models"]
        assert alpha["active_version"] == "1"
        assert beta["active_version"] is None

        # Every index row becomes a version entry, name dropped, fields kept:
        # the unloaded v2 and the disk-only artifact row must survive.
        assert [v["version"] for v in alpha["versions"]] == ["1", "2"]
        assert all("name" not in v for v in alpha["versions"])
        assert alpha["versions"][0]["state"] == "ready"
        assert alpha["versions"][1]["state"] == "unloaded"
        assert alpha["versions"][1]["reason"] == "not loaded"
        assert beta["versions"][0]["version"] is None
        assert beta["versions"][0]["artifact_source"] == "beta_v3.lma"

    def test_index_posts_empty_json_object(self, monkeypatch):
        captured = {}
        fake = _make_fake_httpx(_models_routes(), captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 0
        assert captured["requests"][0] == (
            "POST", "/v2/repository/index", {"json": {}},
        )

    def test_human_table_marks_active_and_fills_dashes(self, monkeypatch, capsys):
        fake = _make_fake_httpx(_models_routes(), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 0
        out = capsys.readouterr().out
        header = out.splitlines()[0].split()
        assert header == ["NAME", "VERSION", "STATE", "ACTIVE", "TYPE", "REASON"]
        lines = out.splitlines()[1:]
        assert len(lines) == 3, "one row per index row"
        assert lines[0].startswith("alpha")
        assert " 1 " in f" {lines[0]} " and "*" in lines[0]
        assert " 2 " in f" {lines[1]} " and "*" not in lines[1]
        assert "unloaded" in lines[1] and "not loaded" in lines[1]
        # Artifact row: null version renders as '-', artifact row kept.
        assert " beta " in f" {lines[2]} "
        assert "-" in lines[2] and "artifact" in lines[2]

    def test_empty_inventory(self, monkeypatch, capsys):
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok({"models": []})},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 0
        assert "No models found." in capsys.readouterr().out

    def test_empty_inventory_json(self, monkeypatch, capsys):
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok({"models": []})},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args(json=True)) == 0
        assert json.loads(capsys.readouterr().out) == {"models": []}

    def test_unwrapped_index_is_malformed(self, monkeypatch, caplog):
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok([1, 2, 3])},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "malformed" in caplog.text
        assert "Traceback" not in caplog.text

    def test_non_json_index_body_is_malformed(self, monkeypatch, caplog):
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok(ValueError("bad json"))},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "malformed JSON" in caplog.text

    def test_row_missing_name_is_malformed(self, monkeypatch, caplog):
        bad_rows = [{"version": "1", "state": "ready"}]
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok({"models": bad_rows})},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "malformed" in caplog.text

    def test_malformed_health_shape_errors(self, monkeypatch, caplog):
        fake = _make_fake_httpx(_models_routes(
            {("GET", "/health"): _ok("not an object")},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "malformed /health" in caplog.text

    def test_index_http_500_exits_1(self, monkeypatch, caplog):
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok({}, 500)},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "HTTP 500" in caplog.text
        assert "Traceback" not in caplog.text

    def test_index_401_clean_auth_error(self, monkeypatch, caplog):
        fake = _make_fake_httpx(_models_routes(
            {("POST", "/v2/repository/index"): _ok({}, 401)},
        ), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "authentication failed (HTTP 401)" in caplog.text
        assert "Traceback" not in caplog.text

    def test_connection_refused_exits_1(self, monkeypatch, caplog):
        routes = {
            ("POST", "/v2/repository/index"): RAISE_CONNECT_ERROR,
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 1
        assert "cannot reach server" in caplog.text
        assert "Traceback" not in caplog.text


# ===== auth header construction =====

class TestAuthHeaders:
    def _set_env(self, monkeypatch, env):
        for var in ("LITE_SERVER_ADMIN_KEY", "LITE_SERVER_ADMIN_KEY_HEADER"):
            monkeypatch.delenv(var, raising=False)
        for k, v in env.items():
            monkeypatch.setenv(k, v)

    def _headers_sent(self, monkeypatch, env, header_args):
        self._set_env(monkeypatch, env)
        captured = {}
        fake = _make_fake_httpx(dict(READY_ROUTES), captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)
        args = _status_args(header=header_args)
        assert cli_admin.cmd_status(args) == 0
        return captured["client_kwargs"][0]["headers"]

    def test_env_key_sends_bearer_on_authorization(self, monkeypatch):
        headers = self._headers_sent(
            monkeypatch, {"LITE_SERVER_ADMIN_KEY": "s3cret"}, None,
        )
        assert headers == {"authorization": "Bearer s3cret"}

    def test_custom_header_env_sends_raw_secret(self, monkeypatch):
        headers = self._headers_sent(
            monkeypatch,
            {
                "LITE_SERVER_ADMIN_KEY": "s3cret",
                "LITE_SERVER_ADMIN_KEY_HEADER": "X-Admin-Key",
            },
            None,
        )
        assert headers == {"x-admin-key": "s3cret"}

    def test_explicit_header_overrides_env(self, monkeypatch):
        headers = self._headers_sent(
            monkeypatch,
            {"LITE_SERVER_ADMIN_KEY": "s3cret"},
            ["authorization: Bearer explicit"],
        )
        assert headers == {"authorization": "Bearer explicit"}

    def test_explicit_header_overrides_custom_env_header(self, monkeypatch):
        headers = self._headers_sent(
            monkeypatch,
            {
                "LITE_SERVER_ADMIN_KEY": "s3cret",
                "LITE_SERVER_ADMIN_KEY_HEADER": "X-Admin-Key",
            },
            ["x-admin-key: explicit-raw"],
        )
        assert headers == {"x-admin-key": "explicit-raw"}

    def test_no_env_no_headers(self, monkeypatch):
        headers = self._headers_sent(monkeypatch, {}, None)
        assert headers == {}

    def test_secret_never_logged_on_401(self, monkeypatch, caplog):
        self._set_env(monkeypatch, {"LITE_SERVER_ADMIN_KEY": "s3cret"})
        routes = {
            ("POST", "/v2/repository/index"): _ok({}, 401),
        }
        fake = _make_fake_httpx(routes, {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        rc = cli_admin.cmd_models(_models_args())
        assert rc == 1
        assert "authentication failed (HTTP 401)" in caplog.text
        assert "s3cret" not in caplog.text
        assert "Bearer" not in caplog.text

    def test_models_applies_same_env_headers(self, monkeypatch):
        self._set_env(monkeypatch, {"LITE_SERVER_ADMIN_KEY": "s3cret"})
        captured = {}
        fake = _make_fake_httpx(_models_routes(), captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_models(_models_args()) == 0
        assert captured["client_kwargs"][0]["headers"] == {
            "authorization": "Bearer s3cret",
        }


# ===== client construction =====

class TestClientConstruction:
    def _kwargs(self, monkeypatch, url, timeout=None):
        captured = {}
        fake = _make_fake_httpx(dict(READY_ROUTES), captured)
        monkeypatch.setattr(cli_admin, "httpx", fake)
        args = _status_args(url=url, timeout=timeout)
        assert cli_admin.cmd_status(args) == 0
        assert len(captured["client_kwargs"]) == 1
        return captured["client_kwargs"][0]

    def test_loopback_disables_trust_env(self, monkeypatch):
        kwargs = self._kwargs(monkeypatch, "http://127.0.0.1:8000")
        assert kwargs["trust_env"] is False

    def test_remote_enables_trust_env(self, monkeypatch):
        kwargs = self._kwargs(monkeypatch, "http://example.com:9000")
        assert kwargs["trust_env"] is True

    def test_base_url_normalized_with_trailing_slash(self, monkeypatch):
        kwargs = self._kwargs(monkeypatch, "http://127.0.0.1:8000")
        assert kwargs["base_url"] == "http://127.0.0.1:8000/"
        kwargs = self._kwargs(monkeypatch, "http://127.0.0.1:8000/")
        assert kwargs["base_url"] == "http://127.0.0.1:8000/"

    def test_default_timeout(self, monkeypatch):
        kwargs = self._kwargs(monkeypatch, "http://127.0.0.1:8000")
        assert kwargs["timeout"] == cli_admin.DEFAULT_TIMEOUT

    def test_explicit_timeout(self, monkeypatch):
        kwargs = self._kwargs(monkeypatch, "http://127.0.0.1:8000", timeout=1.5)
        assert kwargs["timeout"] == 1.5

    @pytest.mark.parametrize("timeout", [0.0, -1.0, float("nan"), float("inf")])
    def test_invalid_timeout_exits_2(self, monkeypatch, caplog, timeout):
        fake = _make_fake_httpx(dict(READY_ROUTES), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args(timeout=timeout)) == 2
        assert "finite positive number" in caplog.text
        assert "Traceback" not in caplog.text

    @pytest.mark.parametrize("url", ["", "127.0.0.1:8000", "ftp://example.com"])
    def test_invalid_url_exits_2(self, monkeypatch, caplog, url):
        fake = _make_fake_httpx(dict(READY_ROUTES), {})
        monkeypatch.setattr(cli_admin, "httpx", fake)

        assert cli_admin.cmd_status(_status_args(url=url)) == 2
        assert "invalid client options" in caplog.text
        assert "Traceback" not in caplog.text
