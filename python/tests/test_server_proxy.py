"""Tests for ServerProxy (``ctx.server``) — the loopback HTTP proxy that
@route handlers use to query the hosting server (registry + cross-model
inference)."""

import asyncio
import io
import json
import socketserver
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import lite_server.server_proxy as server_proxy
from lite_server.context import Headers, RequestMeta, current_request, request_context
from lite_server.server_proxy import ServerProxy, ServerProxyError

_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
_TRACEPARENT = f"00-{_TRACE_ID}-00f067aa0ba902b7-01"


class _Handler(BaseHTTPRequestHandler):
    models: list = []
    models_status = 200
    infer_status = 200
    infer_response: dict = {}
    metrics_text = ""
    metrics_status = 200
    requests: list = []
    request_headers: list = []
    raw_models: bytes | None = None

    @classmethod
    def reset(cls):
        cls.models = [
            {"name": "pets", "version": "1", "status": "Ready",
             "model_type": "Standard", "workers": 1},
        ]
        cls.models_status = 200
        cls.infer_status = 200
        cls.infer_response = {"output": 42}
        cls.metrics_text = (
            "# HELP lite_server_infer_requests_total Total inference requests\n"
            "# TYPE lite_server_infer_requests_total counter\n"
            'lite_server_infer_requests_total{model="pets",version="1"} 42\n'
            'lite_server_infer_requests_total{model="cats",version="1"} 7\n'
            "# TYPE lite_server_uptime_seconds gauge\n"
            "lite_server_uptime_seconds 3600.5\n"
        )
        cls.metrics_status = 200
        cls.requests = []
        cls.request_headers = []
        cls.raw_models = None

    def _json(self, code: int, payload):
        data = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        type(self).requests.append(("GET", self.path, None))
        type(self).request_headers.append(
            {k.lower(): v for k, v in self.headers.items()})
        if self.path == "/v2/models" and type(self).raw_models is not None:
            data = type(self).raw_models
            self.send_response(type(self).models_status)
            self.send_header("content-type", "text/html")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif self.path == "/v2/models":
            self._json(type(self).models_status, {"models": type(self).models})
        elif self.path == "/metrics":
            data = type(self).metrics_text.encode()
            self.send_response(type(self).metrics_status)
            self.send_header("content-type", "text/plain; charset=utf-8")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("content-length", 0))
        body = json.loads(self.rfile.read(length) or b"null")
        type(self).requests.append(("POST", self.path, body))
        type(self).request_headers.append(
            {k.lower(): v for k, v in self.headers.items()})
        if self.path.endswith("/infer"):
            self._json(type(self).infer_status, type(self).infer_response)
        else:
            self._json(404, {"error": "not found"})

    def log_message(self, *args):
        pass


@pytest.fixture
def base_url():
    _Handler.reset()
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}"
    finally:
        httpd.shutdown()
        httpd.server_close()


class _HangingHandler(socketserver.BaseRequestHandler):
    """Read one request then hold the response open until the client closes."""

    received = threading.Event()
    closed = threading.Event()

    def handle(self):
        self.request.settimeout(10)
        buf = b""
        try:
            while b"\r\n\r\n" not in buf:
                chunk = self.request.recv(65536)
                if not chunk:
                    type(self).closed.set()
                    return
                buf += chunk
            head, _, body = buf.partition(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n")[1:]:
                name, _, value = line.partition(b":")
                if name.strip().lower() == b"content-length":
                    length = int(value.strip())
            while len(body) < length:
                chunk = self.request.recv(65536)
                if not chunk:
                    type(self).closed.set()
                    return
                body += chunk
            type(self).received.set()
            # Never answer: a cancellable client must abort the socket.
            while True:
                if not self.request.recv(1024):
                    type(self).closed.set()
                    return
        except OSError:
            type(self).closed.set()


@pytest.fixture
def hanging_server():
    _HangingHandler.received.clear()
    _HangingHandler.closed.clear()
    httpd = socketserver.ThreadingTCPServer(("127.0.0.1", 0), _HangingHandler)
    httpd.daemon_threads = True
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}"
    finally:
        httpd.shutdown()
        httpd.server_close()


class TestRegistryProxy:
    def test_list_loaded_returns_models(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.registry.list_loaded() == _Handler.models
        assert ("GET", "/v2/models", None) in _Handler.requests

    def test_list_loaded_empty(self, base_url):
        _Handler.models = []
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.registry.list_loaded() == []

    def test_get_returns_first_match(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.registry.get("pets")["version"] == "1"

    def test_get_missing_returns_none(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.registry.get("nope") is None

    def test_http_error_raises(self, base_url):
        _Handler.models_status = 500
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError):
            srv.registry.list_loaded()


class TestInferenceProxy:
    @pytest.mark.asyncio
    async def test_infer_posts_to_unversioned_path(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        out = await srv.inference.infer("adder", {"input": 5})
        assert out == {"output": 42}
        assert ("POST", "/v2/models/adder/infer", {"input": 5}) in _Handler.requests

    @pytest.mark.asyncio
    async def test_infer_with_version_uses_versioned_path(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        await srv.inference.infer("adder", {"input": 5}, version="2")
        assert _Handler.requests[-1][1] == "/v2/models/adder/versions/2/infer"

    @pytest.mark.asyncio
    async def test_infer_own_model_rejected_before_http(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ValueError, match="pets"):
            await srv.inference.infer("pets", {"input": 5})
        assert _Handler.requests == []

    @pytest.mark.asyncio
    async def test_infer_own_model_same_version_rejected(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ValueError):
            await srv.inference.infer("pets", {"input": 5}, version="1")
        assert _Handler.requests == []

    @pytest.mark.asyncio
    async def test_infer_own_model_other_version_allowed(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        out = await srv.inference.infer("pets", {"input": 5}, version="2")
        assert out == {"output": 42}
        assert _Handler.requests[-1][1] == "/v2/models/pets/versions/2/infer"

    @pytest.mark.asyncio
    async def test_infer_http_error_raises(self, base_url):
        _Handler.infer_status = 404
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError):
            await srv.inference.infer("adder", {"input": 5})

    @pytest.mark.asyncio
    async def test_cancelled_inference_aborts_the_inflight_request(
        self, hanging_server,
    ):
        """Cancelling the awaiting task must tear down the loopback request
        promptly instead of leaving it pinned until the 600s inference
        timeout (which also starves the thread pool)."""
        srv = ServerProxy.for_model(hanging_server, "pets", "1")
        task = asyncio.create_task(
            srv.inference.infer("adder", {"input": 5}, timeout=120)
        )
        assert await asyncio.to_thread(_HangingHandler.received.wait, 5), (
            "the inference request never reached the loopback server"
        )

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert await asyncio.to_thread(_HangingHandler.closed.wait, 5), (
            "cancelled inference left the loopback connection open until its "
            "timeout; the worker thread stays pinned"
        )


class TestMetricsProxy:
    """``server.metrics.query`` scrapes the server's ``/metrics`` (Prometheus
    text format) and returns the first sample matching name + labels."""

    def test_query_by_name_returns_value(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.metrics.query("lite_server_uptime_seconds") == 3600.5
        assert ("GET", "/metrics", None) in _Handler.requests

    def test_query_with_labels_matches_sample(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.metrics.query(
            "lite_server_infer_requests_total", model="cats") == 7.0

    def test_query_first_match_when_unlabeled(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.metrics.query("lite_server_infer_requests_total") == 42.0

    def test_query_unknown_metric_returns_none(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.metrics.query("no_such_metric") is None

    def test_query_label_mismatch_returns_none(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.metrics.query(
            "lite_server_infer_requests_total", model="dogs") is None

    def test_query_http_error_raises(self, base_url):
        _Handler.metrics_status = 500
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError):
            srv.metrics.query("lite_server_uptime_seconds")


class TestAdminStubs:
    """Remote admin ops stay out of scope — still loud stubs."""

    def test_load_model_still_stubbed(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(NotImplementedError):
            srv.load_model("m", "1")

    def test_unload_model_still_stubbed(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(NotImplementedError):
            srv.unload_model("m")


class TestRegistryProxyAudit:
    """A 2xx non-JSON body must surface as ServerProxyError, not a raw
    JSON decode error (the documented error contract)."""

    def test_non_json_200_raises_server_proxy_error(self, base_url):
        _Handler.raw_models = b"<html>gateway error</html>"
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError):
            srv.registry.list_loaded()


class TestLoopbackIgnoresEnvironmentProxy:
    """Registry and metrics calls are loopback traffic between the worker and
    its hosting server. They must not honor ``http_proxy``/``https_proxy``:
    routing a local call through an external proxy turns it into a failed
    round trip. Cross-model inference already uses a raw ``http.client``
    connection and is unaffected, so both paths must agree."""

    _DEAD_PROXY = "http://127.0.0.1:1"

    def _configure_dead_proxy(self, monkeypatch):
        for name in ("no_proxy", "NO_PROXY", "all_proxy", "ALL_PROXY"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("http_proxy", self._DEAD_PROXY)
        monkeypatch.setenv("https_proxy", self._DEAD_PROXY)
        # ``urllib.request.urlopen`` caches the environment's proxy set in a
        # process-global opener on first use. A fresh worker builds it after
        # its environment exists, so reset it here to reproduce that state
        # instead of inheriting whatever earlier tests already cached.
        monkeypatch.setattr(
            urllib.request, "_opener",
            urllib.request.build_opener(), raising=False)

    def test_registry_and_metrics_bypass_proxy(self, base_url, monkeypatch):
        self._configure_dead_proxy(monkeypatch)
        srv = ServerProxy.for_model(base_url, "pets", "1")
        assert srv.registry.list_loaded() == _Handler.models
        assert srv.metrics.query("lite_server_uptime_seconds") == 3600.5

    def test_http_error_still_maps_to_server_proxy_error(
        self, base_url, monkeypatch,
    ):
        self._configure_dead_proxy(monkeypatch)
        _Handler.models_status = 503
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError) as exc_info:
            srv.registry.list_loaded()
        assert exc_info.value.status_code == 503


def _bound_meta(request_id: str = "req-42",
                headers: dict[str, str] | None = None) -> RequestMeta:
    return RequestMeta(
        route="/",
        headers=Headers(headers or {
            "traceparent": _TRACEPARENT,
            "tracestate": "vendor=value",
        }),
        client_ip="127.0.0.1",
        request_id=request_id,
        timestamp_ns=0,
    )


class TestPropagationHeaders:
    """Loopback calls forward the originating request's correlation identity
    without changing the public ServerProxy API."""

    def test_unbound_requests_send_no_correlation_headers(self, base_url):
        assert current_request() is None
        srv = ServerProxy.for_model(base_url, "pets", "1")
        srv.registry.list_loaded()
        headers = _Handler.request_headers[-1]
        assert "traceparent" not in headers
        assert "tracestate" not in headers
        assert "x-request-id" not in headers
        assert "x-client-request-id" not in headers

    def test_json_get_forwards_correlation_headers(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with request_context(_bound_meta()):
            srv.registry.list_loaded()
        headers = _Handler.request_headers[-1]
        assert headers["traceparent"] == _TRACEPARENT
        assert headers["tracestate"] == "vendor=value"
        assert headers["x-request-id"] == "req-42"
        # The HTTP ingress adopts x-client-request-id as the request id.
        assert headers["x-client-request-id"] == "req-42"

    def test_text_get_forwards_correlation_headers(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with request_context(_bound_meta()):
            srv.metrics.query("lite_server_uptime_seconds")
        headers = _Handler.request_headers[-1]
        assert headers["traceparent"] == _TRACEPARENT
        assert headers["x-client-request-id"] == "req-42"

    def test_empty_request_id_omits_id_headers_but_forwards_trace(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with request_context(_bound_meta(request_id="")):
            srv.registry.list_loaded()
        headers = _Handler.request_headers[-1]
        assert "x-request-id" not in headers
        assert "x-client-request-id" not in headers
        assert headers["traceparent"] == _TRACEPARENT

    @pytest.mark.asyncio
    async def test_cross_model_inference_forwards_correlation_headers(self, base_url):
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with request_context(_bound_meta()):
            await srv.inference.infer("adder", {"input": 5})
        headers = _Handler.request_headers[-1]
        assert headers["traceparent"] == _TRACEPARENT
        assert headers["x-client-request-id"] == "req-42"


class TestWorkerToken:
    """The core injects a per-worker secret into the environment; every
    loopback call must present it so ``@route`` handlers keep working when
    access-control keys are configured. The token is a secret and must never
    leak outside the dedicated header."""

    _ENV = "LITESERVER_WORKER_TOKEN"
    _HEADER = "x-lite-worker-token"
    _TOKEN = "tok-123"

    def test_registry_presents_worker_token(self, base_url, monkeypatch):
        monkeypatch.setenv(self._ENV, self._TOKEN)
        srv = ServerProxy.for_model(base_url, "pets", "1")
        srv.registry.list_loaded()
        assert _Handler.request_headers[-1][self._HEADER] == self._TOKEN

    def test_metrics_presents_worker_token(self, base_url, monkeypatch):
        monkeypatch.setenv(self._ENV, self._TOKEN)
        srv = ServerProxy.for_model(base_url, "pets", "1")
        srv.metrics.query("lite_server_uptime_seconds")
        assert _Handler.request_headers[-1][self._HEADER] == self._TOKEN

    @pytest.mark.asyncio
    async def test_cross_model_inference_presents_worker_token(
        self, base_url, monkeypatch,
    ):
        monkeypatch.setenv(self._ENV, self._TOKEN)
        srv = ServerProxy.for_model(base_url, "pets", "1")
        await srv.inference.infer("adder", {"input": 5})
        assert _Handler.request_headers[-1][self._HEADER] == self._TOKEN

    @pytest.mark.parametrize("value", [None, ""], ids=["unset", "empty"])
    def test_absent_or_empty_token_sends_no_header(
        self, base_url, monkeypatch, value,
    ):
        if value is None:
            monkeypatch.delenv(self._ENV, raising=False)
        else:
            monkeypatch.setenv(self._ENV, value)
        srv = ServerProxy.for_model(base_url, "pets", "1")
        srv.registry.list_loaded()
        srv.metrics.query("lite_server_uptime_seconds")
        assert all(self._HEADER not in h for h in _Handler.request_headers)

    @pytest.mark.asyncio
    async def test_absent_token_sends_no_header_on_inference(
        self, base_url, monkeypatch,
    ):
        monkeypatch.delenv(self._ENV, raising=False)
        srv = ServerProxy.for_model(base_url, "pets", "1")
        await srv.inference.infer("adder", {"input": 5})
        assert self._HEADER not in _Handler.request_headers[-1]

    def test_token_never_leaks_into_registry_error_text(
        self, base_url, monkeypatch,
    ):
        monkeypatch.setenv(self._ENV, self._TOKEN)
        _Handler.models_status = 500
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError) as exc_info:
            srv.registry.list_loaded()
        assert self._TOKEN not in str(exc_info.value)

    def test_token_never_leaks_into_metrics_error_text(
        self, base_url, monkeypatch,
    ):
        monkeypatch.setenv(self._ENV, self._TOKEN)
        _Handler.metrics_status = 500
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError) as exc_info:
            srv.metrics.query("lite_server_uptime_seconds")
        assert self._TOKEN not in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_token_never_leaks_into_inference_error_text(
        self, base_url, monkeypatch,
    ):
        monkeypatch.setenv(self._ENV, self._TOKEN)
        _Handler.infer_status = 500
        srv = ServerProxy.for_model(base_url, "pets", "1")
        with pytest.raises(ServerProxyError) as exc_info:
            await srv.inference.infer("adder", {"input": 5})
        assert self._TOKEN not in str(exc_info.value)


class _TrackedBody(io.BytesIO):
    """File-like error body that records whether it was closed explicitly."""

    def __init__(self, data: bytes):
        super().__init__(data)
        self.closed_by_code = False

    def close(self) -> None:
        self.closed_by_code = True
        super().close()


@pytest.mark.parametrize("call", [
    lambda: server_proxy._request_json("http://server/v2/models", timeout=1),
    lambda: server_proxy._request_text("http://server/metrics", timeout=1),
], ids=["json", "text"])
def test_http_error_body_is_closed_before_raising(monkeypatch, call):
    """The HTTPError response is a live socket; relying on GC keeps the
    connection (and its buffer) alive for the rest of the handler."""
    body = _TrackedBody(b'{"error": "boom"}')
    error = urllib.error.HTTPError(
        "http://server/", 500, "Server Error", {}, body)

    def _raise(*args, **kwargs):
        raise error

    monkeypatch.setattr(server_proxy, "_open_loopback", _raise)
    with pytest.raises(ServerProxyError) as exc_info:
        call()
    assert exc_info.value.status_code == 500
    assert body.closed_by_code, "the HTTPError response body was not closed"


class TestInferenceRouteCancellation:
    """A route request cancelled by the core must abort an in-flight loopback
    inference instead of letting it run out the 600s inference timeout."""

    @pytest.mark.asyncio
    async def test_route_cancel_signal_allows_normal_completion(self, base_url):
        from lite_server.context import RouteCancelSignal, route_cancel_scope

        srv = ServerProxy.for_model(base_url, "pets", "1")
        with route_cancel_scope(RouteCancelSignal()):
            out = await srv.inference.infer("adder", {"input": 5})
        assert out == {"output": 42}

    @pytest.mark.asyncio
    async def test_route_cancel_signal_aborts_inference(
        self, hanging_server, monkeypatch,
    ):
        from lite_server.context import RouteCancelSignal, route_cancel_scope

        aborted = []
        real_abort = server_proxy._abort_http_connection

        def _spy(conn):
            aborted.append(conn)
            real_abort(conn)

        monkeypatch.setattr(server_proxy, "_abort_http_connection", _spy)

        srv = ServerProxy.for_model(hanging_server, "pets", "1")
        signal = RouteCancelSignal()
        with route_cancel_scope(signal):
            task = asyncio.create_task(
                srv.inference.infer("adder", {"input": 5}, timeout=120)
            )
            assert await asyncio.to_thread(_HangingHandler.received.wait, 5), (
                "the inference request never reached the loopback server"
            )
            signal.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)

        assert aborted, (
            "route cancellation never aborted the in-flight connection; the "
            "executor thread stays pinned until the inference timeout"
        )
        assert await asyncio.to_thread(_HangingHandler.closed.wait, 5), (
            "route cancellation left the loopback connection open"
        )

    @pytest.mark.asyncio
    async def test_cancelled_sync_route_aborts_nested_asyncio_run(
        self, hanging_server,
    ):
        """The documented sync-handler pattern is
        ``asyncio.run(ctx.server.inference.infer(...))`` inside ``to_thread``.
        Cancelling the route task cannot cancel that nested loop directly;
        the route-cancel signal must stop the blocking HTTP call so the
        handler thread exits promptly."""
        import logging

        from lite_server import Headers, LitAPI, RequestMeta, route
        from lite_server.pipeline import Pipeline
        from lite_server.proto import liteserver_pb2 as pb
        from lite_server.worker.inference import (
            _discover_routes,
            _handle_route_call,
        )

        started = threading.Event()
        finished = threading.Event()

        class M(LitAPI):
            def setup(self, device):
                pass

            def predict(self, x):
                return x

            @route.get("/fanout")
            def fanout(self, ctx):
                started.set()
                try:
                    # Short timeout keeps the pre-fix failure bounded: without
                    # the route-cancel signal the thread would run this out.
                    asyncio.run(
                        ctx.server.inference.infer(
                            "adder", {"input": 5}, timeout=10,
                        )
                    )
                finally:
                    finished.set()
                return {"ok": True}

        inst = M(max_batch_size=1, batch_timeout=0.0, stream=False)
        _discover_routes(inst)
        inst._route_pipeline = Pipeline.for_route([])
        inst._server_proxy = ServerProxy.for_model(hanging_server, "pets", "1")

        req = pb.Request(uid="route-sync-cancel")
        req.meta.route = "/fanout"
        req.meta.method = "GET"
        req.route_call.data = b"{}"
        meta = RequestMeta(
            route="/fanout", headers=Headers(), client_ip="",
            request_id="", timestamp_ns=0, method="GET",
        )

        task = asyncio.create_task(
            _handle_route_call(
                inst, "route-sync-cancel", req, meta, None,
                logging.getLogger("test_route_cancel"),
            )
        )
        assert await asyncio.to_thread(started.wait, 5)
        assert await asyncio.to_thread(_HangingHandler.received.wait, 5)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)

        assert await asyncio.to_thread(finished.wait, 3), (
            "the sync handler thread is still stuck in asyncio.run(infer); "
            "worker shutdown would wait out INFER_TIMEOUT_S"
        )
        assert await asyncio.to_thread(_HangingHandler.closed.wait, 5)

    @pytest.mark.asyncio
    async def test_cancelled_streaming_route_aborts_sync_generator_inference(
        self, hanging_server,
    ):
        """A sync generator returned in ``StreamingResponse`` is consumed on
        the pipeline's context-copying generator thread after the handler
        returns. The route-cancel scope must cover stream consumption too, or
        ``asyncio.run(infer(...))`` inside the generator waits out its timeout
        after the route task is cancelled."""
        import logging

        from lite_server import Headers, LitAPI, RequestMeta, route
        from lite_server.pipeline import Pipeline
        from lite_server.proto import liteserver_pb2 as pb
        from lite_server.response import StreamingResponse
        from lite_server.worker.inference import (
            _discover_routes,
            _handle_route_call,
        )

        finished = threading.Event()

        class M(LitAPI):
            def setup(self, device):
                pass

            def predict(self, x):
                return x

            @route.get("/stream")
            def ticks(self, ctx):
                def gen():
                    try:
                        # Short timeout keeps the pre-fix failure bounded.
                        asyncio.run(
                            ctx.server.inference.infer(
                                "adder", {"input": 5}, timeout=10,
                            )
                        )
                        yield {"ok": True}
                    finally:
                        finished.set()

                return StreamingResponse(content=gen())

        inst = M(max_batch_size=1, batch_timeout=0.0, stream=False)
        _discover_routes(inst)
        inst._route_pipeline = Pipeline.for_route([])
        inst._server_proxy = ServerProxy.for_model(hanging_server, "pets", "1")

        class _FakeSocket:
            async def send(self, data):
                pass

        req = pb.Request(uid="route-stream-cancel")
        req.meta.route = "/stream"
        req.meta.method = "GET"
        req.route_call.data = b"{}"
        meta = RequestMeta(
            route="/stream", headers=Headers(), client_ip="",
            request_id="", timestamp_ns=0, method="GET",
        )

        task = asyncio.create_task(
            _handle_route_call(
                inst, "route-stream-cancel", req, meta, _FakeSocket(),
                logging.getLogger("test_route_stream_cancel"),
            )
        )
        assert await asyncio.to_thread(_HangingHandler.received.wait, 5), (
            "the streaming generator never reached the loopback inference"
        )

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)

        assert await asyncio.to_thread(finished.wait, 3), (
            "the sync streaming generator is still stuck in "
            "asyncio.run(infer); worker shutdown would wait out "
            "INFER_TIMEOUT_S"
        )
        assert await asyncio.to_thread(_HangingHandler.closed.wait, 5), (
            "route cancellation left the loopback connection open"
        )


class TestInferExecutorLifecycle:
    """The inference pool is process-global; teardown shuts it down once and
    recreates it lazily so in-process tests can keep using the proxy."""

    def test_shutdown_infer_executor_is_idempotent(self, monkeypatch):
        calls = []

        class _FakeExecutor:
            def shutdown(self, *, wait=True, cancel_futures=False):
                calls.append((wait, cancel_futures))

        monkeypatch.setattr(server_proxy, "_INFER_EXECUTOR", _FakeExecutor())
        server_proxy.shutdown_infer_executor()
        server_proxy.shutdown_infer_executor()
        assert calls == [(False, True)]

    def test_worker_teardown_shuts_down_infer_executor(self, monkeypatch):
        import logging

        from lite_server import LitAPI
        from lite_server.worker.inference import _run_teardown

        calls = []

        class _FakeExecutor:
            def shutdown(self, *, wait=True, cancel_futures=False):
                calls.append((wait, cancel_futures))

        monkeypatch.setattr(server_proxy, "_INFER_EXECUTOR", _FakeExecutor())
        _run_teardown(LitAPI(), logging.getLogger("test_teardown_executor"))
        assert calls == [(False, True)]
