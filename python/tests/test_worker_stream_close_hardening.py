"""Regression tests for deterministic stream-source teardown and route-stream
cancellation registration.

The stream consumers must close every source shape deterministically on every
exit: a plain async generator (``aclose``), a custom async iterator exposing
only ``aclose()``, and an SDK ``AsyncStream`` whose ``close()`` returns a
coroutine.  Custom route ``StreamingResponse`` producers are registered in
``active_streams`` so a StreamCancel (client disconnect / server reclaim) can
terminate async and sync generators, firing ``on_stream_close`` exactly once.
"""

import asyncio
import json
import logging
import threading

import pytest

from lite_server import LitAPI, route
from lite_server.context import Headers, RequestContext, RequestMeta
from lite_server.pipeline import Pipeline
from lite_server.proto import Request, Response, StreamCancel, StreamRequest
from lite_server.response import StreamingResponse
from lite_server.worker import inference
from lite_server.worker.streaming import (
    _close_stream_source,
    _consume_stream,
    _send_route_stream,
)

log = logging.getLogger("test_stream_close_hardening")


class AsyncSocket:
    """Async fake socket capturing sent Response protos."""

    def __init__(self):
        self.sent: list[Response] = []
        self._event = asyncio.Event()

    async def send(self, data: bytes):
        resp = Response()
        resp.ParseFromString(data)
        self.sent.append(resp)
        self._event.set()

    async def wait_for(self, predicate, timeout=5.0):
        async def _poll():
            while True:
                matches = [r for r in self.sent if predicate(r)]
                if matches:
                    return matches
                self._event.clear()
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


class CustomAsyncIterator:
    """A custom async iterator: not an async generator, only ``aclose()``."""

    def __init__(self, items):
        self._items = list(items)
        self.aiter_seen = False
        self.aclose_called = False

    def __aiter__(self):
        self.aiter_seen = True
        return self

    async def __anext__(self):
        if not self._items:
            raise StopAsyncIteration
        return self._items.pop(0)

    async def aclose(self):
        self.aclose_called = True


class SdkAsyncStream:
    """SDK-shaped async stream: no ``aclose``, ``close()`` returns a coroutine."""

    def __init__(self):
        self.close_called = False
        self.closed_event = threading.Event()

    def close(self):
        async def _close():
            self.close_called = True
            self.closed_event.set()

        return _close()


class BadAsyncIterator:
    """Custom async iterator whose detached close raises."""

    async def aclose(self):
        raise RuntimeError("close boom")


# ---------------------------------------------------------------------------
# _close_stream_source source-shape coverage
# ---------------------------------------------------------------------------


class TestCloseStreamSourceShapes:
    @pytest.mark.asyncio
    async def test_custom_async_iterator_with_only_aclose_is_closed(self):
        api = EchoAPI()
        pipe = Pipeline.build(api, [])
        source = CustomAsyncIterator([1])
        _close_stream_source(source, pipe, log, "s-aclose")
        await asyncio.sleep(0)
        assert source.aclose_called

    @pytest.mark.asyncio
    async def test_sdk_stream_close_returning_coroutine_is_awaited(self):
        api = EchoAPI()
        pipe = Pipeline.build(api, [])
        source = SdkAsyncStream()
        _close_stream_source(source, pipe, log, "s-sdk")
        # The sync close runs on the lite-gen thread; any coroutine it returns
        # is scheduled back onto the loop. Wait for it instead of assuming a
        # scheduling order.
        assert await asyncio.to_thread(source.closed_event.wait, 2)
        assert source.close_called

    @pytest.mark.asyncio
    async def test_detached_close_exception_is_retrieved_and_logged(self, caplog):
        api = EchoAPI()
        pipe = Pipeline.build(api, [])
        with caplog.at_level(logging.WARNING):
            _close_stream_source(BadAsyncIterator(), pipe, log, "s-bad")
            await asyncio.sleep(0.05)
        assert any(
            "source aclose failed" in r.getMessage() and "s-bad" in r.getMessage()
            for r in caplog.records
        ), [r.getMessage() for r in caplog.records]


# ---------------------------------------------------------------------------
# _consume_stream must also drive a custom async iterator (not just async gen)
# ---------------------------------------------------------------------------


class TestConsumeCustomAsyncIterator:
    @pytest.mark.asyncio
    async def test_custom_async_iterator_streams_and_closes(self):
        source = CustomAsyncIterator([{"n": 1}, {"n": 2}])
        api = EchoAPI()
        pipe = Pipeline.build(api, [])
        ctx = RequestContext(meta=_meta(), request={}, mode="stream")
        ctx.input = {}
        sock = AsyncSocket()

        await _consume_stream(api, pipe, source, "s-custom", sock, log, ctx)

        chunks = [
            json.loads(r.stream.chunk.data)
            for r in sock.sent
            if r.HasField("stream") and r.stream.HasField("chunk")
        ]
        assert chunks == [{"n": 1}, {"n": 2}]
        assert source.aiter_seen
        # Async close is a detached task (never awaited under a potentially
        # blocked consumer); one loop tick is enough for it to run.
        await asyncio.sleep(0)
        assert source.aclose_called

    @pytest.mark.asyncio
    async def test_custom_async_iterator_aclose_on_cancel(self):
        class BlockingIterator(CustomAsyncIterator):
            async def __anext__(self):
                if self._items:
                    return self._items.pop(0)
                await asyncio.sleep(60)
                raise StopAsyncIteration

        source = BlockingIterator([{"n": 1}])
        api = EchoAPI()
        pipe = Pipeline.build(api, [])
        ctx = RequestContext(meta=_meta(), request={}, mode="stream")
        ctx.input = {}
        sock = AsyncSocket()

        task = asyncio.create_task(
            _consume_stream(api, pipe, source, "s-custom-cancel", sock, log, ctx)
        )
        await sock.wait_for(
            lambda r: r.HasField("stream") and r.stream.HasField("chunk")
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        assert source.aclose_called


# ---------------------------------------------------------------------------
# Route StreamingResponse cancellation registration
# ---------------------------------------------------------------------------


def _route_meta() -> RequestMeta:
    return RequestMeta(
        route="/events", headers=Headers(), client_ip="",
        request_id="", timestamp_ns=0, method="GET",
    )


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


def _frames(socket):
    return [r for r in socket.sent if r.HasField("stream")]


def _kinds(socket):
    return [f.stream.WhichOneof("payload") for f in _frames(socket)]


def _cancel_request(stream_id="u1") -> Request:
    return Request(
        stream=StreamRequest(stream_id=stream_id, cancel=StreamCancel())
    )


class TestRouteStreamCancellation:
    @pytest.mark.asyncio
    async def test_async_route_generator_is_registered_and_cancelled(self):
        aclosed = threading.Event()
        calls = []

        async def gen():
            try:
                yield {"n": 1}
                await asyncio.sleep(60)
                yield {"n": 2}
            finally:
                aclosed.set()

        inst = _make_route_instance(lambda self, ctx: StreamingResponse(content=gen()))

        async def recorder(ctx, reason):
            calls.append(reason)

        inst._route_pipeline._stream_hooks.append(recorder)

        sock = AsyncSocket()
        active = {}
        task = asyncio.create_task(
            inference._handle_request_async(
                inst, _route_request(), sock, log, active_streams=active
            )
        )
        await sock.wait_for(
            lambda r: r.HasField("stream") and r.stream.HasField("chunk")
        )
        assert active.get("u1") is task, "route stream must be registered"

        await inference._handle_stream_async(
            inst, _cancel_request(), sock, active, log
        )

        assert task.done()
        assert active == {}
        assert calls == ["cancel"]
        assert await asyncio.to_thread(aclosed.wait, 2)

    @pytest.mark.asyncio
    async def test_sync_route_generator_is_cancelled_and_closed(self):
        class BlockingSyncIterator:
            def __init__(self):
                self.closed = False
                self.in_next = threading.Event()
                self.release = threading.Event()
                self.closed_event = threading.Event()

            def __iter__(self):
                return self

            def __next__(self):
                if not hasattr(self, "_sent"):
                    self._sent = True
                    return {"n": 1}
                self.in_next.set()
                self.release.wait(5)
                raise StopIteration

            def close(self):
                self.closed = True
                self.closed_event.set()

        source = BlockingSyncIterator()
        calls = []
        inst = _make_route_instance(
            lambda self, ctx: StreamingResponse(content=source)
        )

        async def recorder(ctx, reason):
            calls.append(reason)

        inst._route_pipeline._stream_hooks.append(recorder)

        sock = AsyncSocket()
        active = {}
        task = asyncio.create_task(
            inference._handle_request_async(
                inst, _route_request(), sock, log, active_streams=active
            )
        )
        await sock.wait_for(
            lambda r: r.HasField("stream") and r.stream.HasField("chunk")
        )
        assert await asyncio.to_thread(source.in_next.wait, 2)
        assert active.get("u1") is task

        await inference._handle_stream_async(
            inst, _cancel_request(), sock, active, log
        )
        source.release.set()

        assert task.done()
        assert active == {}
        assert calls == ["cancel"]
        # close() is queued behind the in-flight next() on the generator
        # thread, so it runs only after the iterator returns.
        assert await asyncio.to_thread(source.closed_event.wait, 2)
        assert source.closed


_YIELD = object()


class _ReceiveOrderSocket:
    """Scripted receive loop that preserves the worker's frame order.

    Frames are returned without yielding to the event loop, so a route-call
    task created for one frame is still unscheduled when the next (cancel)
    frame is handled inline. ``_YIELD`` hands one scheduling slice to the
    loop, letting an uncancelled task run.
    """

    def __init__(self, script):
        self.script = list(script)
        self.sent: list[Response] = []

    async def recv(self):
        import zmq

        while True:
            if not self.script:
                raise zmq.ZMQError(zmq.ETERM)
            item = self.script.pop(0)
            if item is _YIELD:
                await asyncio.sleep(0.05)
                continue
            return item

    async def send(self, data: bytes):
        resp = Response()
        resp.ParseFromString(data)
        self.sent.append(resp)


def _route_call_bytes(uid: str, path: str = "/events") -> bytes:
    req = Request(uid=uid)
    req.meta.route = path
    req.meta.method = "GET"
    req.route_call.data = b"{}"
    return req.SerializeToString()


class TestRouteCallCancelRace:
    @pytest.mark.asyncio
    async def test_cancel_before_the_route_task_runs_never_invokes_handler(self):
        calls: list[str] = []

        def handler(self, ctx):
            calls.append("handler")
            return {"ok": True}

        inst = _make_route_instance(handler)
        uid = "route-race"
        sock = _ReceiveOrderSocket([
            _route_call_bytes(uid),
            _cancel_request(uid).SerializeToString(),
            _YIELD,
        ])

        await inference.run_async_loop(inst, sock, "test-model", log)

        assert calls == [], (
            "a cancel the receive loop handled before the route task ran "
            "must be delivered to that task, not dropped"
        )
        assert not any(
            r.HasField("single") and r.uid == uid for r in sock.sent
        ), "the cancelled route call must not send a unary reply"


class TestRouteStreamTerminalUniqueness:
    @pytest.mark.asyncio
    async def test_normal_route_stream_sends_one_done_and_one_done_hook(self):
        calls = []

        async def gen():
            yield {"n": 1}

        inst = _make_route_instance(lambda self, ctx: StreamingResponse(content=gen()))

        async def recorder(ctx, reason):
            calls.append(reason)

        inst._route_pipeline._stream_hooks.append(recorder)

        sock = AsyncSocket()
        active = {}
        await inference._handle_request_async(
            inst, _route_request(), sock, log, active_streams=active
        )

        assert _kinds(sock) == ["start", "chunk", "done"]
        assert calls == ["done"]
        assert active == {}

    @pytest.mark.asyncio
    async def test_sync_route_iterator_next_and_close_share_gen_thread(self):
        """Sync ``next()`` and ``close()`` must run on the same generator
        thread. Pulling ``next()`` on the default executor and ``close()`` on
        the lite-gen thread races the same generator (CPython raises
        ``generator already executing``), so consume on the pipeline's single
        generator thread. A cancel must also return without waiting for the
        blocked ``next()``.
        """
        class ThreadedIterator:
            def __init__(self):
                self.next_thread = None
                self.close_thread = None
                self.in_next = threading.Event()
                self.release = threading.Event()
                self.first = True

            def __iter__(self):
                return self

            def __next__(self):
                self.next_thread = threading.current_thread()
                if self.first:
                    self.first = False
                    return {"n": 1}
                self.in_next.set()
                self.release.wait(5)
                raise StopIteration

            def close(self):
                self.close_thread = threading.current_thread()

        source = ThreadedIterator()
        inst = _make_route_instance(
            lambda self, ctx: StreamingResponse(content=source)
        )
        ctx = RequestContext(meta=_route_meta(), request={})
        sock = AsyncSocket()
        task = asyncio.create_task(
            _send_route_stream(
                sock, "rs-thread", StreamingResponse(content=source), ctx,
                inst._route_pipeline, log, lit_api=inst,
            )
        )
        await sock.wait_for(
            lambda r: r.HasField("stream") and r.stream.HasField("chunk")
        )
        assert await asyncio.to_thread(source.in_next.wait, 2)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        source.release.set()

        for _ in range(200):
            if source.close_thread is not None:
                break
            await asyncio.sleep(0.01)

        assert source.next_thread is not None
        assert source.close_thread is source.next_thread, (
            f"next() ran on {source.next_thread.name}, close() on "
            f"{source.close_thread.name}"
        )
        assert source.next_thread.name.startswith("lite-gen")
        inst._route_pipeline.close()

    @pytest.mark.asyncio
    async def test_sync_route_generator_finally_runs_on_gen_thread(self):
        """A cancelled sync generator's ``finally`` must execute on the
        lite-gen thread, not on a default-executor thread that races close().
        """
        record = {}
        in_next = threading.Event()
        release = threading.Event()

        def content():
            try:
                yield {"n": 1}
                in_next.set()
                release.wait(5)
                yield {"n": 2}
            finally:
                record["thread"] = threading.current_thread()

        source = content()
        inst = _make_route_instance(
            lambda self, ctx: StreamingResponse(content=source)
        )
        ctx = RequestContext(meta=_route_meta(), request={})
        sock = AsyncSocket()
        task = asyncio.create_task(
            _send_route_stream(
                sock, "rs-finally", StreamingResponse(content=source), ctx,
                inst._route_pipeline, log, lit_api=inst,
            )
        )
        await sock.wait_for(
            lambda r: r.HasField("stream") and r.stream.HasField("chunk")
        )
        assert await asyncio.to_thread(in_next.wait, 2)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        release.set()

        for _ in range(200):
            if "thread" in record:
                break
            await asyncio.sleep(0.01)

        assert "thread" in record
        assert record["thread"].name.startswith("lite-gen"), (
            f"generator finally ran on {record['thread'].name}"
        )
        inst._route_pipeline.close()

    @pytest.mark.asyncio
    async def test_error_route_stream_sends_no_done_and_one_error_hook(self):
        closed = threading.Event()
        calls = []

        async def gen():
            try:
                yield {"n": 1}
                raise ValueError("boom")
            finally:
                closed.set()

        inst = _make_route_instance(lambda self, ctx: StreamingResponse(content=gen()))

        async def recorder(ctx, reason):
            calls.append(reason)

        inst._route_pipeline._stream_hooks.append(recorder)

        sock = AsyncSocket()
        active = {}
        await inference._handle_request_async(
            inst, _route_request(), sock, log, active_streams=active
        )

        assert _kinds(sock) == ["start", "chunk", "error"]
        assert calls == ["error"]
        assert active == {}
        assert await asyncio.to_thread(closed.wait, 2)


# ---------------------------------------------------------------------------
# Route requests drain the shared metric buffer on every terminal path
# ---------------------------------------------------------------------------

def _make_metrics_route_instance(handler):
    class M(LitAPI):
        def setup(self, device):
            pass

        def predict(self, x):
            return x

    M.events = route.get("/events")(handler)
    inst = M(max_batch_size=1, batch_timeout=0.0, stream=False)
    inst.gauge_id = inst.register_metric("g", "gauge")
    inference._discover_routes(inst)
    inst._route_pipeline = Pipeline.for_route([])
    return inst


def _route_request_body(uid: str, body: bytes) -> Request:
    req = Request(uid=uid)
    req.meta.route = "/events"
    req.meta.method = "GET"
    req.route_call.data = body
    return req


class TestRouteMetricDrain:
    @pytest.mark.asyncio
    async def test_route_success_carries_metrics_and_next_request_is_clean(self):
        def handler(self, ctx):
            if ctx.request.get("report"):
                self.report_metric(self.gauge_id, 7.0)
            return {"ok": True}

        inst = _make_metrics_route_instance(handler)
        sock = AsyncSocket()

        await inference._handle_request_async(
            inst, _route_request_body("r1", b'{"report": true}'),
            sock, log,
        )
        first = sock.sent[-1]
        assert len(first.metrics.gauges) == 1
        assert first.metrics.gauges[0].value == 7.0

        await inference._handle_request_async(
            inst, _route_request_body("r2", b"{}"), sock, log,
        )
        second = sock.sent[-1]
        assert list(second.metrics.gauges) == []
        assert inst._metric_values == []

    @pytest.mark.asyncio
    async def test_route_stream_done_carries_metrics(self):
        def handler(self, ctx):
            async def gen():
                self.report_metric(self.gauge_id, 3.0)
                yield {"n": 1}

            return StreamingResponse(content=gen())

        inst = _make_metrics_route_instance(handler)
        sock = AsyncSocket()
        await inference._handle_request_async(
            inst, _route_request("rs-done"), sock, log, active_streams={},
        )

        done = [
            f for f in _frames(sock) if f.stream.HasField("done")
        ][0]
        assert len(done.stream.done.metrics.gauges) == 1
        assert done.stream.done.metrics.gauges[0].value == 3.0
        assert inst._metric_values == []

    @pytest.mark.asyncio
    async def test_cancelled_route_stream_discards_metrics(self):
        def handler(self, ctx):
            async def gen():
                self.report_metric(self.gauge_id, 5.0)
                yield {"n": 1}
                await asyncio.sleep(60)
                yield {"n": 2}

            return StreamingResponse(content=gen())

        inst = _make_metrics_route_instance(handler)
        sock = AsyncSocket()
        active = {}
        task = asyncio.create_task(
            inference._handle_request_async(
                inst, _route_request("rs-cancel"), sock, log,
                active_streams=active,
            )
        )
        await sock.wait_for(
            lambda r: r.HasField("stream") and r.stream.HasField("chunk")
        )
        await inference._handle_stream_async(
            inst, _cancel_request("rs-cancel"), sock, active, log
        )
        with pytest.raises(asyncio.CancelledError):
            await task

        assert active == {}
        assert inst._metric_values == []
