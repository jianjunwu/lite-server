"""Regression tests for the public ``BackgroundTask`` / ``Response.background``
contract.

A background task runs only after the response bytes were actually handed to
``socket.send`` — never before serialization/send.  It covers unary responses,
early responses, unary routes and ``StreamingResponse`` routes.  Async
callables are awaited; sync callables run off the event loop.  A failed or
cancelled send must not run the background task, and background exceptions are
isolated (logged, never propagated).
"""

import asyncio
import logging
import threading

import pytest

from lite_server import LitAPI, route
from lite_server.callbacks import Callback
from lite_server.context import Headers, RequestContext, RequestMeta
from lite_server.pipeline import Pipeline
from lite_server.proto import Request, Response, SingleRequest
from lite_server.response import BackgroundTask, Response as LiteResponse, StreamingResponse
from lite_server.worker import inference

log = logging.getLogger("test_background_execution")


class RecordingSocket:
    """Async socket capturing raw frames; optional failure on a send index."""

    def __init__(self, fail_at: int | None = None, exc: Exception | None = None):
        self.frames: list[Response] = []
        self.fail_at = fail_at
        self.exc = exc
        self.send_calls = 0

    async def send(self, data: bytes):
        self.send_calls += 1
        if self.fail_at is not None and self.send_calls == self.fail_at:
            raise self.exc or ConnectionError("send failed")
        resp = Response()
        resp.ParseFromString(data)
        self.frames.append(resp)

    async def wait_for(self, predicate, timeout=5.0):
        async def _poll():
            while True:
                matches = [r for r in self.frames if predicate(r)]
                if matches:
                    return matches
                await asyncio.sleep(0.005)

        return await asyncio.wait_for(_poll(), timeout)


class EchoAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return x


def _meta() -> RequestMeta:
    return RequestMeta(
        route="/", headers=Headers(), client_ip="", request_id="r1", timestamp_ns=0,
    )


def _single_request(uid="u1") -> Request:
    return Request(uid=uid, single=SingleRequest(data=b"{}"))


def _route_request(uid="u1") -> Request:
    req = Request(uid=uid)
    req.meta.route = "/events"
    req.meta.method = "GET"
    req.route_call.data = b"{}"
    return req


def _make_route_instance(handler):
    class M(LitAPI):
        def setup(self, device):
            pass

        def predict(self, x):
            return x

    M.events = route.get("/events")(handler)
    inst = M(max_batch_size=1, batch_timeout=0.0, stream=False)
    inference._discover_routes(inst)
    inst._route_pipeline = Pipeline.for_route([])
    return inst


def _kinds(socket):
    return [
        f.stream.WhichOneof("payload")
        for f in socket.frames
        if f.HasField("stream")
    ]


# ---------------------------------------------------------------------------
# BackgroundTask contract itself
# ---------------------------------------------------------------------------


class TestBackgroundTaskCallable:
    @pytest.mark.asyncio
    async def test_async_callable_is_awaited(self):
        seen = []

        async def fn(value):
            await asyncio.sleep(0)
            seen.append(value)

        await BackgroundTask(fn, 7)()
        assert seen == [7]

    @pytest.mark.asyncio
    async def test_sync_callable_runs_off_the_event_loop(self):
        main_thread = threading.current_thread()
        seen = []

        def fn():
            seen.append(threading.current_thread() is main_thread)

        await BackgroundTask(fn)()
        assert seen == [False], "sync background work must not block the loop thread"

    @pytest.mark.asyncio
    async def test_sync_wrapper_returning_coroutine_is_awaited(self):
        seen = []

        async def inner(value):
            seen.append(value)

        def wrapper():
            return inner("wrapped")

        await BackgroundTask(wrapper)()
        assert seen == ["wrapped"]


# ---------------------------------------------------------------------------
# Unary response / early response
# ---------------------------------------------------------------------------


class TestUnaryBackgroundOrdering:
    @pytest.mark.asyncio
    async def test_unary_background_runs_after_send(self):
        observed = []
        sock = RecordingSocket()

        class M(EchoAPI):
            def encode_response(self, output):
                return LiteResponse(
                    content={"ok": True},
                    background=BackgroundTask(
                        lambda: observed.append(len(sock.frames))
                    ),
                )

        await inference._handle_request_async(M(), _single_request(), sock, log)

        assert len(sock.frames) == 1
        assert observed == [1], "background must see the already-sent response"

    @pytest.mark.asyncio
    async def test_early_response_background_runs_after_send(self):
        observed = []
        sock = RecordingSocket()

        class EarlyCB(Callback):
            def before_decode_request(self, ctx):
                return LiteResponse(
                    content={"early": True},
                    background=BackgroundTask(
                        lambda: observed.append(len(sock.frames))
                    ),
                )

        api = EchoAPI()
        api._pipeline = Pipeline.build(api, [EarlyCB()])

        await inference._handle_request_async(api, _single_request(), sock, log)

        assert len(sock.frames) == 1
        assert observed == [1]

    @pytest.mark.asyncio
    async def test_background_exception_is_isolated_and_logged(self, caplog):
        sock = RecordingSocket()

        async def boom():
            raise ValueError("background boom")

        class M(EchoAPI):
            def encode_response(self, output):
                return LiteResponse(
                    content={"ok": True},
                    background=BackgroundTask(boom),
                )

        with caplog.at_level(logging.WARNING):
            await inference._handle_request_async(M(), _single_request(), sock, log)

        assert len(sock.frames) == 1
        assert any("background" in r.getMessage().lower() for r in caplog.records)


class TestSendFailureSkipsBackground:
    @pytest.mark.asyncio
    async def test_unary_send_failure_does_not_run_background(self):
        observed = []
        sock = RecordingSocket(fail_at=1)

        class M(EchoAPI):
            def encode_response(self, output):
                return LiteResponse(
                    content={"ok": True},
                    background=BackgroundTask(lambda: observed.append(True)),
                )

        with pytest.raises(ConnectionError):
            await inference._handle_request_async(M(), _single_request(), sock, log)
        assert observed == []

    @pytest.mark.asyncio
    async def test_unary_send_cancel_does_not_run_background(self):
        observed = []
        sock = RecordingSocket(
            fail_at=1, exc=asyncio.CancelledError()
        )

        class M(EchoAPI):
            def encode_response(self, output):
                return LiteResponse(
                    content={"ok": True},
                    background=BackgroundTask(lambda: observed.append(True)),
                )

        with pytest.raises(asyncio.CancelledError):
            await inference._handle_request_async(M(), _single_request(), sock, log)
        assert observed == []


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


class TestRouteBackgroundOrdering:
    @pytest.mark.asyncio
    async def test_unary_route_background_runs_after_send(self):
        observed = []
        sock = RecordingSocket()

        inst = _make_route_instance(
            lambda self, ctx: LiteResponse(
                content={"ok": True},
                background=BackgroundTask(
                    lambda: observed.append(len(sock.frames))
                ),
            )
        )

        await inference._handle_request_async(
            inst, _route_request(), sock, log, active_streams={}
        )

        assert len(sock.frames) == 1
        assert observed == [1]

    @pytest.mark.asyncio
    async def test_streaming_route_background_runs_after_done(self):
        observed = []
        sock = RecordingSocket()

        async def gen():
            yield {"n": 1}
            yield {"n": 2}

        inst = _make_route_instance(
            lambda self, ctx: StreamingResponse(
                content=gen(),
                background=BackgroundTask(
                    lambda: observed.append(_kinds(sock))
                ),
            )
        )

        await inference._handle_request_async(
            inst, _route_request(), sock, log, active_streams={}
        )

        assert _kinds(sock) == ["start", "chunk", "chunk", "done"]
        assert observed == [["start", "chunk", "chunk", "done"]]

    @pytest.mark.asyncio
    async def test_streaming_route_done_send_failure_skips_background(self):
        observed = []
        # start + one chunk succeed; the done frame fails.
        sock = RecordingSocket(fail_at=3)

        async def gen():
            yield {"n": 1}

        inst = _make_route_instance(
            lambda self, ctx: StreamingResponse(
                content=gen(),
                background=BackgroundTask(lambda: observed.append(True)),
            )
        )

        await inference._handle_request_async(
            inst, _route_request(), sock, log, active_streams={}
        )
        # The Done frame never went out, so the background must not run and
        # no unary error reply may be appended after the stream frames.
        assert _kinds(sock) == ["start", "chunk"]
        assert observed == []

    @pytest.mark.asyncio
    async def test_streaming_route_error_does_not_run_background(self):
        observed = []
        sock = RecordingSocket()

        async def gen():
            yield {"n": 1}
            raise ValueError("boom")

        inst = _make_route_instance(
            lambda self, ctx: StreamingResponse(
                content=gen(),
                background=BackgroundTask(lambda: observed.append(True)),
            )
        )

        await inference._handle_request_async(
            inst, _route_request(), sock, log, active_streams={}
        )

        assert _kinds(sock) == ["start", "chunk", "error"]
        assert observed == []
