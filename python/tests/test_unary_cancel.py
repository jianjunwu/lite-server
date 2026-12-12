"""Focused tests for cooperative unary/batch cancellation.

The core sends a cancel frame when the waiter is gone; the worker must stop
at the next pipeline stage boundary, answer 504/``cancelled`` for that uid,
and keep serving everything else. No real servers or fixed ports are used.
"""

import asyncio
import json
import logging

from lite_server.api import LitAPI
from lite_server.callbacks import Callback
from lite_server.chat import (
    ChatChoice,
    ChatMessage,
    ChatResponse,
    ChatUsage,
    CompletionChoice,
    CompletionRequest,
    CompletionResponse,
)
from lite_server.context import Headers, RequestMeta
from lite_server.pipeline import Pipeline
from lite_server.proto import (
    BatchItem,
    BatchRequest,
    CancelRequest,
    Request,
    Response,
    SingleRequest,
)
from lite_server.worker import dispatch, inference
from lite_server.worker.cancel import (
    CANCEL_REGISTRY,
    CANCEL_TOMBSTONE_CAPACITY,
    CANCEL_TOMBSTONE_TTL_S,
    CancellationRegistry,
)

log = logging.getLogger("test_unary_cancel")


class _AsyncSocket:
    """Minimal zmq.asyncio-shaped socket: ``inject`` feeds recv, sends capture."""

    def __init__(self):
        self.msgs = []
        self.incoming = []

    async def send(self, data):
        self.msgs.append(data)

    async def recv(self):
        while not self.incoming:
            await asyncio.sleep(0.001)
        return self.incoming.pop(0)

    def inject(self, data):
        self.incoming.append(data)


async def _wait_response(socket, uid, timeout=5.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        for raw in list(socket.msgs):
            resp = Response()
            resp.ParseFromString(raw)
            if resp.uid == uid:
                return resp
        await asyncio.sleep(0.005)
    raise AssertionError(f"no response for {uid} within {timeout}s")


def test_cancel_frame_stops_request_at_boundary_and_loop_continues():
    """A cancel that lands while predict runs is observed at the next stage
    boundary: the reply is 504/``cancelled``, and the loop keeps serving."""

    class BlockingModel(LitAPI):
        def __init__(self):
            super().__init__()
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def predict(self, x, ctx=None):
            self.started.set()
            await self.release.wait()
            return {"result": x["input"]}

    async def runner():
        model = BlockingModel()
        socket = _AsyncSocket()
        loop_task = asyncio.create_task(
            inference.run_async_loop(model, socket, "cancel-model", log)
        )
        try:
            socket.inject(
                Request(
                    uid="cu-1",
                    single=SingleRequest(data=json.dumps({"input": 7}).encode()),
                ).SerializeToString()
            )
            await asyncio.wait_for(model.started.wait(), 3)

            socket.inject(
                Request(
                    uid="cu-1",
                    cancel=CancelRequest(reason="client_cancel"),
                ).SerializeToString()
            )
            # The recv loop consumes the cancel frame; give it a turn before
            # predict returns so the boundary check sees the flag.
            await asyncio.sleep(0.05)
            model.release.set()

            first = await _wait_response(socket, "cu-1")
            assert first.single.status_code == 504
            body = json.loads(first.single.data)
            assert body["error"]["code"] == "cancelled"

            # A late frame for a uid that is no longer in flight is a no-op.
            socket.inject(
                Request(
                    uid="ghost-uid",
                    cancel=CancelRequest(reason="client_cancel"),
                ).SerializeToString()
            )
            # The loop keeps serving after a cancelled request.
            socket.inject(
                Request(
                    uid="cu-2",
                    single=SingleRequest(data=json.dumps({"input": 9}).encode()),
                ).SerializeToString()
            )
            second = await _wait_response(socket, "cu-2")
            assert second.single.status.code == "Ok"
            assert json.loads(second.single.data) == {"result": 9}
        finally:
            loop_task.cancel()
            try:
                await loop_task
            except asyncio.CancelledError:
                pass

    asyncio.run(runner())


def test_cancelling_an_unknown_uid_is_a_noop():
    assert CANCEL_REGISTRY.cancel("never-registered") is False
    assert CANCEL_REGISTRY.is_cancelled("never-registered") is False


def test_cancel_before_register_is_remembered():
    """The receive loop can dispatch a cancel frame before its request task
    runs; the registration that follows must start cancelled."""
    registry = CancellationRegistry()
    assert registry.cancel("early") is False

    event = registry.register("early")
    assert event.is_set()
    assert registry.is_cancelled("early") is True

    registry.unregister("early")
    assert registry.is_cancelled("early") is False


def test_cancel_tombstones_are_bounded_and_expire():
    now = [0.0]
    registry = CancellationRegistry(clock=lambda: now[0])

    registry.cancel("stale")
    now[0] += CANCEL_TOMBSTONE_TTL_S + 1
    assert not registry.register("stale").is_set(), "expired cancels do not apply"

    for index in range(CANCEL_TOMBSTONE_CAPACITY * 2):
        registry.cancel(f"unknown-{index}")
    assert registry.tombstone_count() <= CANCEL_TOMBSTONE_CAPACITY

    # The oldest records were evicted; the newest one still applies.
    assert not registry.register("unknown-0").is_set()
    assert registry.register(f"unknown-{CANCEL_TOMBSTONE_CAPACITY * 2 - 1}").is_set()


def test_batch_cancel_spares_siblings_and_skips_predict():
    """Cancelling one batch item fails only that item; a sibling still runs,
    and the cancelled item never reaches predict."""

    class CountingModel(LitAPI):
        def __init__(self):
            super().__init__()
            self.calls = 0

        async def predict(self, x):
            self.calls += 1
            return {"result": x["input"] * 2}

    class CancelSibling(Callback):
        def before_decode_request(self, ctx):
            # By the time the first item preprocesses, the batch wrapper has
            # registered every item uid, so this cancel is observed by the
            # second item before it invokes predict.
            if ctx.meta.request_id == "bc-1":
                CANCEL_REGISTRY.cancel("bc-2")

    async def runner():
        model = CountingModel()
        pipe = Pipeline.build(model, [CancelSibling()])
        batch = BatchRequest(
            items=[
                BatchItem(uid="bc-1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="bc-2", data=json.dumps({"input": 2}).encode()),
            ]
        )
        meta = RequestMeta(
            route="/predict",
            headers=Headers({"content-type": "application/json"}),
            client_ip="",
            request_id="bc",
            timestamp_ns=0,
        )
        resp = await dispatch._handle_batch(pipe, "bc", batch, meta, model, log)
        return resp, model

    resp, model = asyncio.run(runner())
    items = {item.uid: item for item in resp.batch.items}

    assert items["bc-1"].status.code == "Ok"
    assert json.loads(items["bc-1"].data) == {"result": 2}

    assert items["bc-2"].status_code == 504
    assert json.loads(items["bc-2"].data)["error"]["code"] == "cancelled"

    assert model.calls == 1, "the cancelled item must never invoke predict"
    assert not CANCEL_REGISTRY.is_cancelled("bc-1")
    assert not CANCEL_REGISTRY.is_cancelled("bc-2")


def _typed_meta() -> RequestMeta:
    return RequestMeta(
        route="/v1/chat/completions",
        headers=Headers({"content-type": "application/json"}),
        client_ip="",
        request_id="typed",
        timestamp_ns=0,
    )


def test_typed_chat_dispatch_binds_cooperative_cancel_check():
    """The typed OpenAI chat path builds its own RequestContext; the uid is
    already in CANCEL_REGISTRY, so the ctx must expose it through
    ``ctx.cancelled()`` exactly like the native unary path."""

    class ChatModel(LitAPI):
        def __init__(self):
            super().__init__()
            self.seen = []

        async def chat(self, request, ctx=None):
            self.seen.append(ctx.cancelled())
            return ChatResponse(
                id="chatcmpl-1",
                created=1,
                model=request.model,
                choices=[ChatChoice(
                    index=0,
                    message=ChatMessage(role="assistant", content="ok"),
                    finish_reason="stop",
                )],
                usage=ChatUsage.of(1, 1),
            )

    payload = json.dumps({
        "model": "m",
        "messages": [{"role": "user", "content": "hi"}],
    }).encode()

    async def runner(cancelled: bool):
        uid = "typed-chat-cancel"
        model = ChatModel()
        CANCEL_REGISTRY.register(uid)
        if cancelled:
            CANCEL_REGISTRY.cancel(uid)
        try:
            resp = await dispatch._handle_chat(model, uid, payload, _typed_meta())
        finally:
            CANCEL_REGISTRY.unregister(uid)
        return resp, model

    resp, model = asyncio.run(runner(True))
    assert model.seen == [True]
    assert resp.single.status.code == "Ok"

    _, model = asyncio.run(runner(False))
    assert model.seen == [False]


def test_typed_completion_dispatch_binds_cooperative_cancel_check():
    """Same contract for the typed completions/embeddings dispatcher."""

    class CompletionModel(LitAPI):
        def __init__(self):
            super().__init__()
            self.seen = []

        async def completion(self, request, ctx=None):
            self.seen.append(ctx.cancelled())
            return CompletionResponse(
                id="cmpl-1",
                created=1,
                model=request.model,
                choices=[CompletionChoice(index=0, text="ok")],
            )

    payload = json.dumps({"model": "m", "prompt": "hi"}).encode()

    async def runner(cancelled: bool):
        uid = "typed-completion-cancel"
        model = CompletionModel()
        CANCEL_REGISTRY.register(uid)
        if cancelled:
            CANCEL_REGISTRY.cancel(uid)
        try:
            resp = await dispatch._handle_openai_typed(
                model, uid, payload, _typed_meta(),
                CompletionRequest, "completion",
            )
        finally:
            CANCEL_REGISTRY.unregister(uid)
        return resp, model

    resp, model = asyncio.run(runner(True))
    assert model.seen == [True]
    assert resp.single.status.code == "Ok"

    _, model = asyncio.run(runner(False))
    assert model.seen == [False]
