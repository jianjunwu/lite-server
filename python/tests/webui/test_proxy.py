"""Port of ui/server/test/proxy.test.ts."""

import asyncio
import threading
import time
from types import SimpleNamespace

import httpx
import pytest

import lite_server.webui.auth as auth_module
from lite_server.webui.app import build_app
from lite_server.webui.auth import UserStore
from lite_server.webui.config import InstanceConfig

from .conftest import MapRegistry, unused_port

CSRF = {"x-requested-with": "lite-ui"}


@pytest.fixture
def registry(upstream):
    return MapRegistry([
        InstanceConfig(id="plain", name="Plain", base_url=upstream.base_url),
        InstanceConfig(id="keyed", name="Keyed", base_url=upstream.base_url, admin_key="server-key"),
        InstanceConfig(id="dead", name="Dead", base_url=f"http://127.0.0.1:{unused_port()}"),
    ])


@pytest.fixture
def client(registry, client_factory):
    return client_factory(build_app(registry))


def test_should_list_instances_without_leaking_admin_key(client):
    res = client.get("/api/instances")
    assert res.status_code == 200
    body = res.json()
    assert len(body["instances"]) == 3
    keyed = next(i for i in body["instances"] if i["id"] == "keyed")
    assert keyed["has_admin_key"] is True
    assert "server-key" not in res.text


def test_should_forward_get_with_query_and_return_upstream_response(client):
    res = client.get("/api/i/plain/v2/models?x=1")
    assert res.status_code == 200
    assert res.json() == {"ok": True, "url": "/v2/models?x=1"}
    assert res.headers["x-request-id"] == "req-123"


def test_streamed_response_forwards_upstream_content_length(client):
    """The raw streaming path forwards byte-identical bytes, so the upstream
    content-length stays valid and is the UI's only download-progress signal."""
    res = client.get("/api/i/plain/v2/models/m/versions")
    assert res.status_code == 200
    assert res.headers.get("content-length") == str(len(res.content))


def test_head_response_forwards_upstream_content_length(client):
    """HEAD has no body; content-length is its only size signal."""
    res = client.head("/api/i/plain/v2/models")
    assert res.status_code == 200
    assert "content-length" in res.headers
    assert int(res.headers["content-length"]) > 0


def test_should_return_404_for_unknown_instance(client):
    res = client.get("/api/i/nope/v2/models")
    assert res.status_code == 404
    assert res.json()["error"] == "unknown_instance"


def test_should_inject_instance_admin_key_when_browser_sends_none(client, upstream):
    client.get("/api/i/keyed/v2/models")
    assert upstream.last_request["headers"].get("x-admin-key") == "server-key"


def test_should_prefer_browser_admin_key_over_instance_key(client, upstream):
    client.get("/api/i/keyed/v2/models", headers={"x-admin-key": "browser-key"})
    assert upstream.last_request["headers"].get("x-admin-key") == "browser-key"


def test_should_not_send_admin_key_header_for_keyless_instance(client, upstream):
    client.get("/api/i/plain/v2/models")
    assert "x-admin-key" not in upstream.last_request["headers"]


def test_should_forward_post_body(client, upstream):
    res = client.post("/api/i/plain/v2/models/m/infer",
                      content=b'{"input": 21}', headers={"content-type": "application/json"})
    assert res.status_code == 200
    assert upstream.last_request["body"] == '{"input": 21}'


def test_should_stream_sse_response_end_to_end(client):
    res = client.get("/api/i/plain/sse")
    assert res.status_code == 200
    assert "text/event-stream" in res.headers["content-type"]
    assert res.text == "data: one\n\ndata: two\n\n"


def test_should_not_buffer_sse_chunks(registry, live):
    server = live(build_app(registry))
    start = time.monotonic()
    with httpx.Client(base_url=server.base_url) as client:
        with client.stream("GET", "/api/i/plain/sse-slow") as res:
            first_chunk_at = None
            chunks = []
            for chunk in res.iter_bytes():
                if first_chunk_at is None:
                    first_chunk_at = time.monotonic() - start
                chunks.append(chunk)
    # The upstream waits 0.5s between events; the first must arrive well before that.
    assert first_chunk_at is not None and first_chunk_at < 0.4
    assert b"".join(chunks) == b"data: one\n\ndata: two\n\n"


def test_should_pass_through_upstream_error_status_and_body(client):
    res = client.get("/api/i/plain/fail500")
    assert res.status_code == 500
    assert res.json() == {"error": "boom"}


def test_should_return_502_when_instance_unreachable(client):
    res = client.get("/api/i/dead/v2/models")
    assert res.status_code == 502
    body = res.json()
    assert body["error"] == "instance_unreachable"
    assert body["instance"] == "dead"


def test_should_not_forward_browser_credentials_to_upstream(client, upstream):
    client.get("/api/i/plain/v2/models",
               headers={"cookie": "lite_ui_token=SECRETJWT", "authorization": "Bearer abc"})
    assert "cookie" not in upstream.last_request["headers"]
    assert "authorization" not in upstream.last_request["headers"]


def test_should_not_forward_browser_origin_or_referer_to_upstream(client, upstream):
    # The proxy is the origin of the upstream request; the browser's own
    # Origin/Referer must not be relayed (a cross-origin value would trip the
    # upstream's admin CSRF guard and break the admin UI).
    client.get("/api/i/plain/v2/models", headers={
        "origin": "http://localhost:5173",
        "referer": "http://localhost:5173/settings",
    })
    assert "origin" not in upstream.last_request["headers"]
    assert "referer" not in upstream.last_request["headers"]


def test_should_inject_admin_key_while_stripping_browser_origin(client, upstream):
    client.get("/api/i/keyed/v2/models", headers={"origin": "http://localhost:5173"})
    assert upstream.last_request["headers"].get("x-admin-key") == "server-key"
    assert "origin" not in upstream.last_request["headers"]


def test_should_not_forward_upstream_set_cookie_to_browser(client):
    res = client.get("/api/i/plain/setcookie")
    assert res.status_code == 200
    assert "set-cookie" not in res.headers


def test_should_round_trip_gzipped_upstream_body_intact(client):
    # The body and its content-encoding must stay consistent end to end:
    # either raw bytes + encoding header, or decoded bytes + no header.
    res = client.get("/api/i/plain/gzip")
    assert res.status_code == 200
    assert res.text == "gzip-me"


def test_should_stream_request_body_without_buffering(client, upstream, monkeypatch):
    async def _boom(self):
        raise AssertionError("proxy must not buffer the request body in memory")

    monkeypatch.setattr("starlette.requests.Request.body", _boom)
    payload = b"x" * 4096
    res = client.post("/api/i/plain/v2/repository/models/m", content=payload)
    assert res.status_code == 200
    assert upstream.last_request["body"].encode() == payload


def test_should_time_out_unary_request_when_upstream_hangs(registry, live):
    app = build_app(registry, unary_timeout=0.5)
    start = time.monotonic()
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.get("/api/i/plain/hang")
    assert res.status_code == 502
    assert time.monotonic() - start < 2


def test_should_not_time_out_sse_stream(registry, live):
    # SSE responses are exempt from the unary read timeout.
    app = build_app(registry, unary_timeout=0.3)
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.get("/api/i/plain/sse-slow", headers={"accept": "text/event-stream"})
    assert res.status_code == 200
    assert res.text == "data: one\n\ndata: two\n\n"


def test_should_route_events_to_the_stream_client_regardless_of_accept(registry, live):
    # The SPA's /events call is SSE by contract. A user-supplied Accept header
    # (or a proxy that rewrites it) must not demote the route to the bounded
    # unary client, or a slow stream surfaces as 502/truncated output.
    app = build_app(registry, unary_timeout=0.3)
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.post("/api/i/plain/v2/models/m/events",
                     headers={"accept": "application/json"}, content=b"{}")
    assert res.status_code == 200
    assert res.text == "data: one\n\ndata: two\n\n"


def test_should_not_time_out_slow_upload_finalize(registry, live):
    # Upload routes are exempt from the unary read timeout: the instance may
    # spend minutes unpacking/committing a multi-GB artifact before responding.
    app = build_app(registry, unary_timeout=0.3)
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.post("/api/i/plain/v2/repository/models/m/versions/1/upload",
                     content=b"chunk-bytes")
    assert res.status_code == 200


def test_should_not_time_out_slow_download_pack(registry, live):
    # Download routes are exempt too: a first-time download repacks the
    # version tree before the first response byte.
    app = build_app(registry, unary_timeout=0.3)
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.get("/api/i/plain/v2/repository/models/m/versions/1/download")
    assert res.status_code == 200


def test_should_not_time_out_slow_config_patch(registry, live):
    # Config PATCH waits for a synchronous reload_model on the instance,
    # which takes minutes for large models; it must not be bounded by the
    # unary read timeout, or a successful write+reload surfaces as a 502.
    app = build_app(registry, unary_timeout=0.3)
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.patch("/api/i/plain/v2/models/m/versions/1/config",
                      content=b'{"max_batch_size": 8}',
                      headers={"content-type": "application/json"})
    assert res.status_code == 200


def test_should_still_time_out_config_get(registry, live):
    # Only the PATCH is long-running; config GET stays on the bounded unary
    # client so a stalled instance cannot pin a connection.
    app = build_app(registry, unary_timeout=0.3)
    start = time.monotonic()
    with httpx.Client(base_url=live(app).base_url, timeout=10) as c:
        res = c.get("/api/i/plain/v2/models/m/versions/1/config")
    assert res.status_code == 502
    assert time.monotonic() - start < 2


def test_should_default_config_patch_timeout_to_600_seconds():
    # Reload of a large model is minute-scale; align with worker startup
    # timeout magnitude rather than the 60s unary default.
    app = build_app(MapRegistry([]))
    assert app.state.http_long.timeout.read == 600.0


def test_should_default_stream_pool_to_500_connections():
    # SSE inference streams and file transfers each pin one upstream
    # connection for their lifetime; the default httpx pool (100) would
    # queue new streams well below expected concurrent load.
    app = build_app(MapRegistry([]))
    assert app.state.http_stream._transport._pool._max_connections == 500


def test_should_honor_stream_max_connections_override():
    app = build_app(MapRegistry([]), stream_max_connections=7)
    assert app.state.http_stream._transport._pool._max_connections == 7


def test_stream_client_timeouts_bound_idle_gaps_and_pool_queue():
    # A half-open upstream (TCP alive, zero bytes) must not pin a pool slot
    # forever, and pool saturation must surface as an error, not an
    # infinite queue.
    app = build_app(MapRegistry([]))
    timeout = app.state.http_stream.timeout
    assert timeout.connect == 10.0
    assert timeout.read == 300.0
    assert timeout.pool == 60.0


def test_should_close_upstream_when_client_disconnects_mid_stream(registry, live, monkeypatch):
    closed = threading.Event()
    original_aclose = httpx.Response.aclose

    async def _spy(self):
        closed.set()
        await original_aclose(self)

    monkeypatch.setattr(httpx.Response, "aclose", _spy)
    server = live(build_app(registry))
    with httpx.Client(base_url=server.base_url) as client:
        with client.stream("GET", "/api/i/plain/sse-slow") as res:
            for _ in res.iter_bytes():
                break  # simulate the browser going away mid-stream
    assert closed.wait(timeout=5)


def test_should_return_499_when_client_aborts_mid_upload(upstream, monkeypatch):
    from starlette.requests import ClientDisconnect

    async def _abort(self):
        raise ClientDisconnect()
        yield b""

    monkeypatch.setattr("starlette.requests.Request.stream", _abort)
    app = build_app(MapRegistry([
        InstanceConfig(id="plain", name="Plain", base_url=upstream.base_url),
    ]))

    async def _run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            return await c.post("/api/i/plain/v2/repository/models/m/versions/1/upload",
                                content=b"x" * 16)

    res = asyncio.run(_run())
    assert res.status_code == 499


def test_record_success_failure_still_closes_upstream(monkeypatch):
    """Leak guard: on a non-buffered mutation, an ownership bookkeeping
    failure (e.g. SQLite fault in record_success) must still close the
    upstream response — otherwise the connection-pool slot leaks to GC."""
    from types import SimpleNamespace

    from starlette.requests import Request

    from lite_server.webui import ownership, proxy

    class FakeUpstream:
        status_code = 200
        headers = {"content-type": "application/json"}

        def __init__(self):
            self.closed = False

        async def aiter_raw(self):
            yield b"{}"

        async def aclose(self):
            self.closed = True

    class FakeClient:
        def __init__(self, upstream):
            self.upstream = upstream

        def build_request(self, *args, **kwargs):
            return object()

        async def send(self, req, stream=False):
            return self.upstream

    upstream = FakeUpstream()
    inst = InstanceConfig(id="inst", name="Inst", base_url="http://upstream")
    app = SimpleNamespace(state=SimpleNamespace(
        registry=MapRegistry([inst]),
        user_store=object(),
        http=FakeClient(upstream),
        http_long=FakeClient(upstream),
        http_stream=FakeClient(upstream),
    ))

    # Ownership gates pass; the bookkeeping write itself fails.
    monkeypatch.setattr(ownership, "check_model_grant", lambda *a, **k: None)
    monkeypatch.setattr(ownership, "check_ownership", lambda *a, **k: None)

    def _boom(*a, **k):
        raise RuntimeError("sqlite gone")

    monkeypatch.setattr(ownership, "record_success", _boom)

    async def _receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    scope = {
        "type": "http", "method": "DELETE", "headers": [],
        "query_string": b"", "path": "/api/i/inst/v2/models/m/versions/1",
        "app": app, "state": {"user": {"username": "alice"}},
    }
    request = Request(scope, _receive)

    async def _run():
        with pytest.raises(RuntimeError, match="sqlite gone"):
            await proxy._proxy(request, "inst", "v2/models/m/versions/1")

    asyncio.run(_run())
    assert upstream.closed, "upstream response must be closed when record_success raises"


@pytest.fixture
def auth_client(tmp_path, upstream, client_factory, monkeypatch):
    """Live BFF with a user store, so the whitelist/buffered branches run."""
    monkeypatch.setattr(auth_module, "BCRYPT_COST", 4)
    store = UserStore(
        str(tmp_path / "auth.db"), {"LITE_UI_ADMIN_PASSWORD": "Admin-pass-1234"},
        legacy_auth_path=str(tmp_path / "auth.yaml"),
    )
    store.set_password("admin", "Admin-pass-1234")
    store.create({"username": "viewer1", "password": "Viewer-pass-1234", "role": "viewer"})
    store.set_password("viewer1", "Viewer-pass-1234")
    registry = MapRegistry([
        InstanceConfig(id="plain", name="Plain", base_url=upstream.base_url),
    ])
    client = client_factory(build_app(registry, user_store=store))

    def login(username: str, password: str) -> None:
        res = client.post("/api/auth/login", headers=CSRF,
                          json={"username": username, "password": password})
        assert res.status_code == 200, res.text

    return SimpleNamespace(client=client, store=store, login=login)


def test_filtered_list_response_is_decodable_and_not_gzipped(auth_client, upstream):
    """The whitelist filter buffers decoded bytes (`aread()`), so the
    response must not keep advertising the upstream's content-encoding:
    browsers would try to gunzip already-decoded JSON."""
    upstream.set_gzip()
    auth_client.store.set_model_grant("viewer1", "plain", "alpha", "viewer")
    auth_client.login("viewer1", "Viewer-pass-1234")

    res = auth_client.client.get("/api/i/plain/v2/models")

    assert res.status_code == 200
    assert "content-encoding" not in res.headers
    # Any length here must describe the decoded body, never the upstream's
    # compressed length.
    assert res.headers.get("content-length") == str(len(res.content))
    assert [m["name"] for m in res.json()["models"]] == ["alpha"]


def test_buffered_batch_delete_response_is_decodable_and_not_gzipped(auth_client, upstream):
    upstream.set_gzip()
    auth_client.login("admin", "Admin-pass-1234")

    res = auth_client.client.request(
        "DELETE", "/api/i/plain/v2/models/m/versions", headers=CSRF,
        json={"versions": ["1"]},
    )

    assert res.status_code == 200
    assert "content-encoding" not in res.headers
    assert res.headers.get("content-length") == str(len(res.content))
    assert res.json()["deleted"] == ["1"]


def test_buffered_init_response_is_decodable_and_not_gzipped(auth_client, upstream):
    upstream.set_gzip()
    auth_client.login("admin", "Admin-pass-1234")

    res = auth_client.client.post(
        "/api/i/plain/v2/repository/models/m/versions/1/upload-sessions",
        headers=CSRF, json={"files": [{"name": "w.bin", "size": 64}]},
    )

    assert res.status_code == 201
    assert "content-encoding" not in res.headers
    assert res.headers.get("content-length") == str(len(res.content))
    assert res.json()["session_id"] == "stub-session-id"


def test_buffered_model_upload_response_is_decoded_and_drops_length(auth_client, upstream):
    """The model-level upload response is buffered to read the committed
    version, so the decoded bytes must not carry the upstream length."""
    upstream.set_gzip()
    auth_client.login("admin", "Admin-pass-1234")

    res = auth_client.client.post(
        "/api/i/plain/v2/repository/models/m/upload", headers=CSRF,
        content=b"artifact-bytes",
    )

    assert res.status_code == 200
    assert res.json()["version"] == "3"
    assert "content-encoding" not in res.headers
    # The upstream length described gzip bytes; the buffered response's
    # length must describe its own (decoded) body instead.
    assert res.headers.get("content-length") == str(len(res.content))


def test_filtered_list_read_failure_returns_502(auth_client, monkeypatch):
    """A buffered list filter that dies mid-read must surface the same 502
    envelope as the send phase, not a Starlette 500."""
    auth_client.store.set_model_grant("viewer1", "plain", "alpha", "viewer")
    auth_client.login("viewer1", "Viewer-pass-1234")

    async def _boom(self):
        raise httpx.ReadError("upstream read failed")

    monkeypatch.setattr(httpx.Response, "aread", _boom)

    res = auth_client.client.get("/api/i/plain/v2/models")

    assert res.status_code == 502
    assert res.json() == {"error": "instance_unreachable", "instance": "plain"}


def test_buffered_mutation_read_failure_returns_502(auth_client, monkeypatch):
    """The buffered init/batch-delete/model-upload branches share the same
    read-failure mapping: an httpx read error is an unreachable instance."""
    auth_client.login("admin", "Admin-pass-1234")

    async def _boom(self):
        raise httpx.ReadError("upstream read failed")

    monkeypatch.setattr(httpx.Response, "aread", _boom)

    res = auth_client.client.post(
        "/api/i/plain/v2/repository/models/m/versions/1/upload-sessions",
        headers=CSRF, json={"files": [{"name": "w.bin", "size": 64}]},
    )

    assert res.status_code == 502
    assert res.json() == {"error": "instance_unreachable", "instance": "plain"}


def test_streamed_response_keeps_content_encoding(auth_client, upstream):
    """The streaming path forwards raw bytes, so the encoding stays valid."""
    upstream.set_gzip()
    auth_client.login("admin", "Admin-pass-1234")

    res = auth_client.client.get("/api/i/plain/v2/models/m/versions")

    assert res.status_code == 200
    # httpx decodes the body transparently; the header may stay because the
    # body was forwarded raw.
    assert res.json()["ok"] is True


def test_lifespan_closes_remaining_clients_when_one_raises():
    """Leak guard: a failing aclose() on one http client must not skip the
    remaining clients and the auth store during shutdown."""
    from types import SimpleNamespace

    from lite_server.webui.app import _lifespan

    closed = []

    class FakeClient:
        def __init__(self, name, exc=None):
            self.name = name
            self.exc = exc

        async def aclose(self):
            if self.exc is not None:
                raise self.exc
            closed.append(self.name)

    class FakeStore:
        def close(self):
            closed.append("store")

    app = SimpleNamespace(state=SimpleNamespace(
        http=FakeClient("http", RuntimeError("pool stuck")),
        http_long=FakeClient("http_long"),
        http_stream=FakeClient("http_stream"),
        user_store=FakeStore(),
    ))

    async def _run():
        async with _lifespan(app):
            pass

    asyncio.run(_run())
    assert sorted(closed) == ["http_long", "http_stream", "store"], (
        f"shutdown must close every resource even when one fails, got {closed}"
    )


# Every core streaming surface (SSE, WebSocket, h2 bidi) is long-lived and
# must bypass the bounded unary client even when Accept is missing or rewritten.
@pytest.mark.parametrize("tail", [
    "v2/models/m/events",
    "v2/models/m/versions/1/events",
    "v2/models/m/generate_stream",
    "v2/models/m/versions/1/generate_stream",
    "v2/models/m/decoupled",
    "v2/models/m/versions/1/decoupled",
    "v2/models/m/stream",
    "v2/models/m/versions/1/stream",
    "v2/models/m/decoupled-stream",
    "v2/models/m/versions/1/decoupled-stream",
    "v2/models/m/bidi",
    "v2/models/m/versions/1/bidi",
])
def test_stream_routes_are_classified_for_the_stream_client(tail):
    from lite_server.webui import proxy

    assert proxy._is_stream_route(tail)


@pytest.mark.parametrize("tail", [
    "v2/models/m/infer",
    "v2/models/m/versions/1/infer",
    "v2/models/m/generate",
    "v1/chat/completions",
])
def test_unary_routes_are_not_classified_as_streams(tail):
    from lite_server.webui import proxy

    assert not proxy._is_stream_route(tail)


@pytest.mark.parametrize(("method", "tail"), [
    ("POST", "v2/models/m/generate_stream"),
    ("POST", "v2/models/m/versions/1/generate_stream"),
    ("POST", "v2/models/m/decoupled"),
    ("GET", "v2/models/m/stream"),
    ("GET", "v2/models/m/versions/1/decoupled-stream"),
    ("POST", "v2/models/m/versions/1/bidi"),
])
def test_stream_routes_pick_the_stream_client_regardless_of_accept(method, tail):
    from starlette.requests import Request

    from lite_server.webui import proxy

    class FakeUpstream:
        status_code = 200
        headers = {"content-type": "text/event-stream"}

        async def aiter_raw(self):
            yield b"data: one\n\n"

        async def aclose(self):
            pass

    class FakeClient:
        def __init__(self, name):
            self.name = name
            self.used = False

        def build_request(self, *args, **kwargs):
            return object()

        async def send(self, req, stream=False):
            self.used = True
            return FakeUpstream()

    clients = {name: FakeClient(name)
               for name in ("http", "http_long", "http_stream")}
    inst = InstanceConfig(id="inst", name="Inst", base_url="http://upstream")
    app = SimpleNamespace(state=SimpleNamespace(
        registry=MapRegistry([inst]),
        user_store=None,
        http=clients["http"],
        http_long=clients["http_long"],
        http_stream=clients["http_stream"],
    ))

    async def _receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    scope = {
        "type": "http", "method": method,
        "headers": [(b"accept", b"application/json")],
        "query_string": b"", "path": f"/api/i/inst/{tail}",
        "scheme": "http", "server": ("testserver", 80), "root_path": "",
        "app": app, "state": {},
    }
    request = Request(scope, _receive)

    asyncio.run(proxy._proxy(request, "inst", tail))

    assert clients["http_stream"].used, f"{tail} must use the unbounded stream client"
    assert not clients["http"].used
    assert not clients["http_long"].used
