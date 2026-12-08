"""Regression tests for streaming terminal-transition races on the worker.

The terminal-race and typed-close cases here failed against the pre-fix
implementation of ``lite_server.worker.streaming``:

- The decoupled ``send()`` early-return path and the bidi ``on_chunk``
  early-return path reclaimed the session only AFTER the terminal awaits
  (``_send_stream_early`` → pop → close hook), so a server cancel landing
  mid-``_send_stream_early`` double-fired ``on_stream_close``
  (``cancel`` + ``done``) and ``on_close``.
- The decoupled open path registered the session only after
  ``predict_decoupled`` returned, so a cancel arriving while the model was
  suspended inside ``predict_decoupled`` was silently dropped; the model's
  later ``send()``/``close()`` then misreported a terminal (late chunk +
  Done + a "done" hook on top of the cancel).
- The typed chat/completion stream consumers never fired
  ``on_stream_close`` at all and left the source generator to GC
  finalization instead of closing it deterministically.
"""

import asyncio
import logging

import pytest

from lite_server.api import BidiStreamHandler, LitAPI
from lite_server.callbacks import Callback
from lite_server.context import Headers, RequestContext, RequestMeta
from lite_server.pipeline import Pipeline
from lite_server.proto import (
    Request,
    RequestMeta as ProtoMeta,
    Response,
    StreamCancel,
    StreamChunk,
    StreamOpen,
    StreamRequest,
)
from lite_server.worker import inference
from lite_server.worker import streaming as st

log = logging.getLogger("test_streaming_resilience")


class AsyncSocket:
    """Async fake socket capturing sent Response protos (test_streaming.py convention)."""

    def __init__(self, on_send=None):
        self.sent: list[Response] = []
        self.on_send = on_send

    async def send(self, data: bytes):
        resp = Response()
        resp.ParseFromString(data)
        # Yield first so a scripted racing cancel is processed inline exactly
        # as the real recv loop would schedule it.
        await asyncio.sleep(0)
        if self.on_send is not None:
            await self.on_send(resp)
        self.sent.append(resp)

    def stream_responses(self, stream_id: str) -> list[Response]:
        return [
            r for r in self.sent
            if r.HasField("stream") and r.stream.stream_id == stream_id
        ]


class EchoAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return x


def _decoupled_req(stream_id: str, data: bytes = b"{}") -> StreamRequest:
    return StreamRequest(stream_id=stream_id, open=StreamOpen(data=data, decoupled=True))


def _meta() -> RequestMeta:
    return RequestMeta(route="", headers=Headers(), client_ip="",
                       request_id="", timestamp_ns=0)


class TestDecoupledSendEarlyTerminalRace:
    @pytest.mark.asyncio
    async def test_racing_cancel_during_send_early_fires_close_hook_once(self):
        """Cancel landing while send() is inside _send_stream_early must not
        produce a second terminal: exactly one on_stream_close and exactly
        one StreamDone on the wire (pre-fix: cancel + done both fired)."""
        calls: list[str] = []
        fired = {"cancel": False, "open_done": False}

        class EarlyHook(Callback):
            def after_predict(self, ctx):
                if ctx.state.get("early"):
                    return ctx.respond({"early": True})
                return None

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class DecoupledAPI(EchoAPI):
            async def predict_decoupled(self, data, sender):
                await sender.send({"chunk": 1})  # normal chunk; returns with session open

        api = DecoupledAPI()
        api._pipeline = Pipeline.build(api, [CloseHook(), EarlyHook()])
        active: dict = {}

        async def racing_cancel(_resp):
            # The session is registered before predict_decoupled runs now —
            # hold the cancel until the open call has fully returned so it
            # lands mid-early-send of the background push, not mid-open.
            if not fired["open_done"]:
                return
            if fired["cancel"]:
                return
            fired["cancel"] = True
            cancel_req = Request(stream=StreamRequest(
                stream_id="d-early", cancel=StreamCancel(reason="client-gone")))
            await inference._handle_stream_async(api, cancel_req, socket, active, log)

        socket = AsyncSocket(on_send=racing_cancel)
        await inference._handle_stream_open_async(
            api, _decoupled_req("d-early"), socket, active, log
        )
        fired["open_done"] = True
        assert isinstance(active.get("d-early"), st._DecoupledSession)

        # Background push whose postprocess turns it into an early frame; the
        # racing cancel lands inside the early frame's first socket send.
        session = active["d-early"]
        session.ctx.state["early"] = True
        await session.sender.send({"chunk": 2})

        done_frames = [r for r in socket.stream_responses("d-early")
                       if r.stream.HasField("done")]
        assert len(done_frames) == 1, (
            f"exactly one StreamDone expected, got {len(done_frames)}"
        )
        assert calls == ["done"], (
            "on_stream_close must fire exactly once for the first terminal "
            f"transition, got {calls}"
        )

    @pytest.mark.asyncio
    async def test_racing_cancel_during_close_still_single_fire(self):
        """The pre-existing close() race stays fixed: cancel during the
        terminal hook of close() must not add a second hook call."""
        calls: list[str] = []
        release = asyncio.Event()

        class BlockingCloseHook(Callback):
            async def on_stream_close(self, ctx, reason):
                calls.append(reason)
                if reason == "done":
                    await release.wait()

        class DecoupledAPI(EchoAPI):
            async def predict_decoupled(self, data, sender):
                return  # background-lifetime stream

        api = DecoupledAPI()
        api._pipeline = Pipeline.build(api, [BlockingCloseHook()])
        socket = AsyncSocket()
        active: dict = {}
        await inference._handle_stream_open_async(
            api, _decoupled_req("d-close"), socket, active, log
        )
        sender = active["d-close"].sender

        close_task = asyncio.create_task(sender.close())
        await asyncio.sleep(0.05)  # close() parks inside the "done" hook
        cancel_req = Request(stream=StreamRequest(
            stream_id="d-close", cancel=StreamCancel()))
        await inference._handle_stream_async(api, cancel_req, socket, active, log)
        release.set()
        await close_task

        assert calls == ["done"], (
            f"on_stream_close fired more than once for one stream: {calls}"
        )


class TestBidiChunkEarlyTerminalRace:
    @pytest.mark.asyncio
    async def test_racing_cancel_during_chunk_early_fires_hooks_once(self):
        """Cancel landing while on_chunk's early frame is being sent must
        not double-fire on_close / on_stream_close (pre-fix: on_close fired
        twice, on_stream_close fired cancel + done)."""
        events: list[str] = []
        fired = {"cancel": False}

        class EarlyHook(Callback):
            def after_predict(self, ctx):
                return ctx.respond({"early": True})

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                events.append(f"on_stream_close:{reason}")

        class Handler(BidiStreamHandler):
            def on_open(self, initial_data, ctx=None):
                return None

            def on_chunk(self, chunk, ctx=None):
                return {"echo": chunk}

            def on_close(self, ctx=None):
                events.append("on_close")

        class BidiAPI(EchoAPI):
            def bidi_stream(self, ctx):
                return Handler()

        api = BidiAPI()
        api._pipeline = Pipeline.build(api, [CloseHook(), EarlyHook()])
        active: dict = {}
        socket = AsyncSocket()
        await inference._handle_stream_open_async(
            api, StreamRequest(stream_id="b-early", open=StreamOpen(data=b'{"q": 1}')),
            socket, active, log
        )
        assert isinstance(active.get("b-early"), st._BidiSession)

        async def racing_cancel(_resp):
            if fired["cancel"]:
                return
            fired["cancel"] = True
            cancel_req = Request(stream=StreamRequest(
                stream_id="b-early", cancel=StreamCancel(reason="client-gone")))
            await inference._handle_stream_async(api, cancel_req, socket, active, log)

        racing_socket = AsyncSocket(on_send=racing_cancel)
        chunk_req = StreamRequest(stream_id="b-early",
                                  chunk=StreamChunk(data=b'{"c": 2}'))
        await inference._handle_stream_chunk_async(api, chunk_req, racing_socket,
                                                   active, log)

        assert events.count("on_close") == 1, (
            f"on_close must fire exactly once, got {events}"
        )
        closes = [e for e in events if e.startswith("on_stream_close")]
        assert closes == ["on_stream_close:done"], (
            "the first terminal transition (the early frame) must win and "
            f"fire the hook exactly once, got {events}"
        )
        assert "b-early" not in active


class TestDecoupledOpenCancelDuringPredict:
    @pytest.mark.asyncio
    async def test_cancel_during_predict_decoupled_reclaims_sender(self):
        """A cancel arriving while predict_decoupled is suspended must
        reclaim the stream: the hook fires once with 'cancel', later
        send()/close() from the model are no-ops, and no StreamDone is
        emitted (pre-fix: the session was registered only after
        predict_decoupled returned, so the cancel was dropped and the
        model's close() later sent Done + a 'done' hook)."""
        calls: list[str] = []
        entered = asyncio.Event()
        release = asyncio.Event()
        pushed = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class SlowAPI(EchoAPI):
            async def predict_decoupled(self, data, sender, ctx=None):
                entered.set()
                await release.wait()  # model suspended: server cancel lands here
                await sender.send({"late": 1})
                pushed.set()
                await sender.close()

        api = SlowAPI()
        api._pipeline = Pipeline.build(api, [CloseHook()])
        socket = AsyncSocket()
        active: dict = {}

        open_task = asyncio.create_task(
            inference._handle_stream_open_async(
                api, _decoupled_req("d-open"), socket, active, log
            )
        )
        await asyncio.wait_for(entered.wait(), 5)

        cancel_req = Request(stream=StreamRequest(
            stream_id="d-open", cancel=StreamCancel(reason="client-gone")))
        await inference._handle_stream_async(api, cancel_req, socket, active, log)
        assert calls == ["cancel"], (
            f"cancel during predict_decoupled must fire on_stream_close once, "
            f"got {calls}"
        )
        assert "d-open" not in active

        release.set()
        await asyncio.wait_for(open_task, 5)
        await asyncio.wait_for(pushed.wait(), 5)  # model finished its pushes

        assert calls == ["cancel"], (
            f"the cancelled stream must not report a second terminal: {calls}"
        )
        assert "d-open" not in active, "cancelled stream must stay reclaimed"
        frames = socket.stream_responses("d-open")
        assert not any(r.stream.HasField("done") for r in frames), (
            "cancel semantics: no StreamDone after a hard cancel"
        )
        assert not any(r.stream.HasField("chunk") for r in frames), (
            "send() after cancel must be a no-op (no late chunk on the wire)"
        )

    @pytest.mark.asyncio
    async def test_model_error_after_cancel_does_not_double_fire(self):
        """predict_decoupled raising after a cancel reclaimed the stream
        must not fire a second on_stream_close ('error') on top of the
        cancel — the first terminal transition wins."""
        calls: list[str] = []
        entered = asyncio.Event()
        release = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class CrankyAPI(EchoAPI):
            async def predict_decoupled(self, data, sender, ctx=None):
                entered.set()
                await release.wait()
                raise RuntimeError("model tripped over the cancelled sender")

        api = CrankyAPI()
        api._pipeline = Pipeline.build(api, [CloseHook()])
        socket = AsyncSocket()
        active: dict = {}

        open_task = asyncio.create_task(
            inference._handle_stream_open_async(
                api, _decoupled_req("d-err"), socket, active, log
            )
        )
        await asyncio.wait_for(entered.wait(), 5)
        cancel_req = Request(stream=StreamRequest(
            stream_id="d-err", cancel=StreamCancel(reason="client-gone")))
        await inference._handle_stream_async(api, cancel_req, socket, active, log)
        release.set()
        await asyncio.wait_for(open_task, 5)

        assert calls == ["cancel"], (
            f"error after cancel must not add a second terminal: {calls}"
        )
        frames = socket.stream_responses("d-err")
        assert not any(r.stream.HasField("error") for r in frames), (
            "an error frame for an already-cancelled stream would be dropped "
            "by the server as an unknown uid — it must not be sent at all"
        )

    @pytest.mark.asyncio
    async def test_preprocess_error_still_single_terminal(self):
        """Pre-registration must not double-fire when preprocess itself
        fails: exactly one on_stream_close ('error') and no session left."""
        calls: list[str] = []

        class RejectCB(Callback):
            def before_decode_request(self, ctx):
                raise RuntimeError("preprocess boom")

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class DecoupledAPI(EchoAPI):
            async def predict_decoupled(self, data, sender, ctx=None):
                raise AssertionError("must not run — preprocess failed")

        api = DecoupledAPI()
        api._pipeline = Pipeline.build(api, [RejectCB(), CloseHook()])
        socket = AsyncSocket()
        active: dict = {}
        await inference._handle_stream_open_async(
            api, _decoupled_req("d-pre"), socket, active, log
        )
        assert calls == ["error"], f"expected a single 'error' close, got {calls}"
        assert "d-pre" not in active

    @pytest.mark.asyncio
    async def test_preprocess_early_return_still_single_terminal(self):
        """Pre-registration must not double-fire on the preprocess-early
        path: one early chunk + one StreamDone + one 'done' hook, and the
        session is reclaimed."""
        calls: list[str] = []

        class CacheCB(Callback):
            def before_decode_request(self, ctx):
                ctx.respond({"cached": True})

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class DecoupledAPI(EchoAPI):
            async def predict_decoupled(self, data, sender, ctx=None):
                raise AssertionError("must not run — preprocess early-returns")

        api = DecoupledAPI()
        api._pipeline = Pipeline.build(api, [CacheCB(), CloseHook()])
        socket = AsyncSocket()
        active: dict = {}
        await inference._handle_stream_open_async(
            api, _decoupled_req("d-pre-early"), socket, active, log
        )
        frames = socket.stream_responses("d-pre-early")
        assert len(frames) == 2
        assert frames[1].stream.HasField("done")
        assert calls == ["done"], f"expected a single 'done' close, got {calls}"
        assert "d-pre-early" not in active
    @pytest.mark.asyncio
    @pytest.mark.parametrize("outcome", ["success", "early", "error"])
    async def test_cancel_during_preprocess_wins_over_later_terminal(self, outcome):
        """Cancellation during a suspending preprocess owns the terminal
        transition. A later normal return, early response, or exception must
        not invoke the model or add a second close/frame."""
        calls: list[str] = []
        entered = asyncio.Event()
        release = asyncio.Event()
        predict_called = asyncio.Event()

        class BlockingCB(Callback):
            async def before_decode_request(self, ctx):
                entered.set()
                await release.wait()
                if outcome == "early":
                    ctx.respond({"late": True})
                elif outcome == "error":
                    raise RuntimeError("late preprocess failure")

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class DecoupledAPI(EchoAPI):
            async def predict_decoupled(self, data, sender, ctx=None):
                predict_called.set()

        api = DecoupledAPI()
        api._pipeline = Pipeline.build(api, [BlockingCB(), CloseHook()])
        socket = AsyncSocket()
        active: dict = {}
        open_task = asyncio.create_task(
            inference._handle_stream_open_async(
                api, _decoupled_req("d-pre-cancel"), socket, active, log
            )
        )
        await asyncio.wait_for(entered.wait(), 5)
        cancel_req = Request(stream=StreamRequest(
            stream_id="d-pre-cancel", cancel=StreamCancel(reason="client-gone")))
        await inference._handle_stream_async(api, cancel_req, socket, active, log)
        release.set()
        await asyncio.wait_for(open_task, 5)

        assert calls == ["cancel"]
        assert not predict_called.is_set()
        assert "d-pre-cancel" not in active
        frames = socket.stream_responses("d-pre-cancel")
        assert not any(
            r.stream.HasField("chunk") or r.stream.HasField("done") or r.stream.HasField("error")
            for r in frames
        )


class _WireChunk:
    def to_wire(self):
        return {"choices": [{"delta": {"content": "x"}}]}


class TestTypedStreamCloseHooks:
    async def _run_chat(self, api, stream_id, data=b"{}"):
        return await st._consume_chat_stream(api, stream_id, data, _meta(),
                                             AsyncSocket(), log)

    @pytest.mark.asyncio
    async def test_chat_stream_done_fires_hook_once(self):
        calls: list[str] = []
        finalized = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class ChatAPI(EchoAPI):
            async def chat_stream(self, request, ctx):
                try:
                    yield _WireChunk()
                    yield _WireChunk()
                finally:
                    finalized.set()

        api = ChatAPI()
        api._pipeline = Pipeline.build(api, [CloseHook()])
        socket = AsyncSocket()
        await st._consume_chat_stream(api, "cs-done", b"{}", _meta(), socket, log)

        assert calls == ["done"], (
            f"normal chat stream end must fire on_stream_close('done') once, "
            f"got {calls}"
        )
        frames = socket.stream_responses("cs-done")
        assert len(frames) == 3  # two chunks + terminal Done
        assert frames[-1].stream.HasField("done")
        # The asyncgen source is closed deterministically, not by GC.
        await asyncio.wait_for(finalized.wait(), 5)

    @pytest.mark.asyncio
    async def test_chat_stream_error_fires_hook_once_and_closes_source(self):
        calls: list[str] = []
        finalized = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class BadChatAPI(EchoAPI):
            async def chat_stream(self, request, ctx):
                try:
                    yield _WireChunk()
                    raise RuntimeError("boom")
                finally:
                    finalized.set()

        api = BadChatAPI()
        api._pipeline = Pipeline.build(api, [CloseHook()])
        socket = AsyncSocket()
        await st._consume_chat_stream(api, "cs-err", b"{}", _meta(), socket, log)

        assert calls == ["error"], (
            f"a mid-stream failure must fire on_stream_close('error') once, "
            f"got {calls}"
        )
        frames = socket.stream_responses("cs-err")
        assert any(r.stream.HasField("error") for r in frames)
        assert sum(1 for r in frames if r.stream.HasField("done")) == 1
        await asyncio.wait_for(finalized.wait(), 5)

    @pytest.mark.asyncio
    async def test_chat_stream_cancel_fires_hook_once_and_acloses_source(self):
        calls: list[str] = []
        finalized = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class SlowChatAPI(EchoAPI):
            async def chat_stream(self, request, ctx):
                try:
                    for _ in range(100):
                        yield _WireChunk()
                        await asyncio.sleep(0.01)
                finally:
                    finalized.set()

        api = SlowChatAPI()
        api._pipeline = Pipeline.build(api, [CloseHook()])
        socket = AsyncSocket()
        task = asyncio.create_task(
            st._consume_chat_stream(api, "cs-cancel", b"{}", _meta(), socket, log)
        )
        await asyncio.sleep(0.05)  # let chunks flow
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert calls == ["cancel"], (
            f"cancel must fire on_stream_close('cancel') once and keep "
            f"propagating CancelledError, got {calls}"
        )
        await asyncio.wait_for(finalized.wait(), 5), (
            "cancelled chat stream must close its source generator "
            "deterministically (observable finally/aclose)"
        )

    @pytest.mark.asyncio
    async def test_completion_stream_done_and_cancel_hooks(self):
        calls: list[str] = []
        finalized = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        close_hook = CloseHook()

        class CompAPI(EchoAPI):
            async def completion_stream(self, request, ctx):
                try:
                    yield _WireChunk()
                    yield _WireChunk()
                finally:
                    finalized.set()

        class SlowCompAPI(EchoAPI):
            async def completion_stream(self, request, ctx):
                try:
                    for _ in range(100):
                        yield _WireChunk()
                        await asyncio.sleep(0.01)
                finally:
                    finalized.set()

        api = CompAPI()
        api._pipeline = Pipeline.build(api, [close_hook])
        done_socket = AsyncSocket()
        await st._consume_completion_stream(api, "cp-done", b"{}", _meta(),
                                            done_socket, log)
        assert calls == ["done"], f"completion done hook: {calls}"
        assert any(r.stream.HasField("done") for r in done_socket.stream_responses("cp-done"))

        calls.clear()
        slow_api = SlowCompAPI()
        slow_api._pipeline = Pipeline.build(slow_api, [close_hook])
        cancel_socket = AsyncSocket()
        task = asyncio.create_task(
            st._consume_completion_stream(slow_api, "cp-cancel", b"{}", _meta(),
                                          cancel_socket, log)
        )
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert calls == ["cancel"], (
            f"completion cancel must fire the hook once and keep "
            f"propagating CancelledError, got {calls}"
        )
        await asyncio.wait_for(finalized.wait(), 5)

    @pytest.mark.asyncio
    async def test_cancel_via_open_path_task_entry(self):
        """End-to-end through _handle_stream_open_async: the typed consumer
        runs as a registered task; a server cancel must fire the hook once
        with 'cancel'."""
        calls: list[str] = []
        finalized = asyncio.Event()

        class CloseHook(Callback):
            def on_stream_close(self, ctx, reason):
                calls.append(reason)

        class SlowChatAPI(EchoAPI):
            async def chat_stream(self, request, ctx):
                try:
                    for _ in range(100):
                        yield _WireChunk()
                        await asyncio.sleep(0.01)
                finally:
                    finalized.set()

        api = SlowChatAPI()
        api._pipeline = Pipeline.build(api, [CloseHook()])
        socket = AsyncSocket()
        active: dict = {}
        open_req = StreamRequest(
            stream_id="cs-open",
            open=StreamOpen(data=b"{}", meta=ProtoMeta(operation="chat")),
        )
        await inference._handle_stream_open_async(api, open_req, socket, active, log)
        assert isinstance(active.get("cs-open"), asyncio.Task)
        await asyncio.sleep(0.05)  # let the consumer task start producing chunks

        cancel_req = Request(stream=StreamRequest(
            stream_id="cs-open", cancel=StreamCancel(reason="client-gone")))
        await inference._handle_stream_async(api, cancel_req, socket, active, log)

        assert calls == ["cancel"], f"open-path cancel hook: {calls}"
        assert "cs-open" not in active
        await asyncio.wait_for(finalized.wait(), 5)
