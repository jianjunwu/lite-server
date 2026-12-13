"""CB loop lifecycle and real-socket concurrency regressions.

These tests pin the threading contract of ``CBLoop``:

* the step thread has an explicit stop/join lifecycle; ``run()`` does not
  return (and the owning teardown does not start) while ``prefill``/``step``
  is still executing;
* the asyncio loop is closed by the step thread itself after it stops, never
  from the recv thread while the loop is still running;
* the ZeroMQ socket is owned by a single thread — step-thread responses go
  through an outbound queue instead of calling ``send`` on the recv thread's
  socket;
* exception paths still stop and join the step thread.

One test drives a real inproc ZeroMQ PAIR socket end-to-end: the mock-only
tests cannot catch a concurrent send/recv on the same socket, which is
undefined behaviour in ZeroMQ.
"""

import collections
import json
import logging
import queue
import threading
import time

import pytest
import zmq

from lite_server.api import LitAPI
from lite_server.proto import BatchItem, BatchRequest, Request, Response
from lite_server.worker.cb_loop import CBLoop

log = logging.getLogger("test_cb_loop_lifecycle")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _add_request(uid, payload=None):
    req = Request()
    req.uid = uid
    req.single.data = json.dumps(payload or {"input": uid}).encode()
    return req


def _stop_request():
    req = Request(uid="stop")
    req.stop.SetInParent()
    return req


class _MsgSocket:
    """Condition-backed socket double implementing poll/recv/send.

    ``poll`` is required by the loop's single-owner I/O path; a bare blocking
    ``recv`` double would hide the outbound-queue design.
    """

    def __init__(self):
        self._msgs = []
        self._incoming = []
        self._cv = threading.Condition()

    def inject(self, data):
        with self._cv:
            self._incoming.append(data)
            self._cv.notify_all()

    def poll(self, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout / 1000.0
        with self._cv:
            while not self._incoming:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return 0
                self._cv.wait(remaining)
            return zmq.POLLIN

    def recv(self, flags=0):
        with self._cv:
            while not self._incoming:
                self._cv.wait(0.05)
            return self._incoming.pop(0)

    def send(self, data, flags=0):
        with self._cv:
            self._msgs.append(data)
            self._cv.notify_all()

    def wait_for(self, uid, timeout=5.0):
        deadline = time.monotonic() + timeout
        with self._cv:
            while time.monotonic() < deadline:
                for raw in self._msgs:
                    resp = Response()
                    resp.ParseFromString(raw)
                    if resp.uid == uid:
                        return resp
                self._cv.wait(0.01)
        raise AssertionError(f"no response for {uid}")


class _EchoModel(LitAPI):
    def __init__(self):
        super().__init__()
        self.prefill_calls = 0
        self.step_calls = 0

    def decode_request(self, req):
        return req.get("input", "")

    def prefill(self, uid, decoded_input):
        self.prefill_calls += 1

    def step(self, active_sequences):
        self.step_calls += 1
        return [f"tok:{s.input}" for s in active_sequences]

    def has_finished(self, uid, token, generated_sequence):
        return True

    def encode_response(self, output):
        return {"out": output}


def _start(cb):
    t = threading.Thread(target=cb.run, daemon=True)
    t.start()
    return t


def _join(t, timeout=3.0):
    t.join(timeout)
    assert not t.is_alive(), "CBLoop.run() did not return"


# ---------------------------------------------------------------------------
# Stop / join lifecycle
# ---------------------------------------------------------------------------

class TestCBStopLifecycle:
    def test_stop_waits_for_inflight_step_and_closes_loop_afterwards(self):
        started = threading.Event()
        finished = threading.Event()

        model = _EchoModel()
        real_step = model.step

        def slow_step(active_sequences):
            started.set()
            time.sleep(0.15)
            result = real_step(active_sequences)
            finished.set()
            return result

        model.step = slow_step
        sock = _MsgSocket()
        cb = CBLoop(model, sock, log)

        runner = _start(cb)
        sock.inject(_add_request("slow-1").SerializeToString())
        assert started.wait(2), "step never started"

        sock.inject(_stop_request().SerializeToString())
        _join(runner, 3.0)

        assert finished.is_set(), "run() returned before the in-flight step finished"
        assert cb._step_thread is not None
        assert not cb._step_thread.is_alive(), "step thread still alive after run() returned"
        assert cb.loop.is_closed(), "event loop was not closed"
        # The response produced by the finishing step is drained before run()
        # returns, so a graceful stop does not lose an already-generated reply.
        resp = sock.wait_for("slow-1", timeout=2.0)
        assert resp.single.status.code == "Ok"

    def test_stop_does_not_return_while_step_is_executing(self):
        started = threading.Event()
        release = threading.Event()
        state = {"running": False, "teardown_saw_running": None}

        class Model(_EchoModel):
            def step(self, active_sequences):
                state["running"] = True
                started.set()
                release.wait(2)
                state["running"] = False
                return [f"tok:{s.input}" for s in active_sequences]

            def teardown(self):
                state["teardown_saw_running"] = state["running"]

        sock = _MsgSocket()
        cb = CBLoop(Model(), sock, log)
        runner = _start(cb)

        sock.inject(_add_request("inflight-1").SerializeToString())
        assert started.wait(2), "step never started"
        sock.inject(_stop_request().SerializeToString())

        # The stop handshake must not return while user code is running: it
        # has to wait for the step to finish so caller-side teardown cannot
        # race model state.
        time.sleep(0.1)
        assert runner.is_alive(), "run() returned while step() was still executing"

        release.set()
        _join(runner, 3.0)
        assert state["running"] is False

        # Mirror inference.py: worker_main runs _run_teardown after
        # run_cb_loop returns. It must never observe a live model call.
        from lite_server.worker.inference import _run_teardown

        _run_teardown(cb.lit_api, log)
        assert state["teardown_saw_running"] is False

    def test_stop_waits_for_inflight_prefill(self):
        started = threading.Event()
        finished = threading.Event()

        class Model(_EchoModel):
            def prefill(self, uid, decoded_input):
                started.set()
                time.sleep(0.15)
                finished.set()

        sock = _MsgSocket()
        cb = CBLoop(Model(), sock, log)
        runner = _start(cb)

        sock.inject(_add_request("prefill-1").SerializeToString())
        assert started.wait(2), "prefill never started"
        sock.inject(_stop_request().SerializeToString())
        _join(runner, 3.0)

        assert finished.is_set(), "run() returned before the in-flight prefill finished"
        assert cb._step_thread is not None and not cb._step_thread.is_alive()
        assert cb.loop.is_closed()

    def test_full_outbound_queue_does_not_deadlock_stop(self):
        """A peer that never drains responses must not block the step thread:
        overflow is dropped, and the stop/join handshake still completes."""

        def always_again(data, flags=0):
            raise zmq.Again()

        sock = _MsgSocket()
        sock.send = always_again
        cb = CBLoop(_EchoModel(), sock, log)
        cb._outbound = queue.Queue(maxsize=1)
        # Drive the backpressure state directly instead of waiting for model
        # output: with a peer that always returns zmq.Again, the I/O thread
        # parks one frame in _pending_send, and a second frame fills the
        # one-slot queue. This keeps the deadlock check independent of how
        # fast the model happens to generate under CI load.
        cb._queue_frame(b"pending-frame")
        runner = _start(cb)

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and not cb._pending_send:
            time.sleep(0.005)
        assert cb._pending_send, "the I/O thread never attempted the parked frame"

        cb._queue_frame(b"queued-frame")
        assert cb._outbound.full(), "outbound backpressure was never exercised"

        sock.inject(_stop_request().SerializeToString())
        _join(runner, 3.0)
        assert cb._step_thread is not None and not cb._step_thread.is_alive()
        assert cb.loop.is_closed()

    def test_stop_exits_promptly_with_no_active_sequences(self):
        sock = _MsgSocket()
        cb = CBLoop(_EchoModel(), sock, log)
        runner = _start(cb)
        time.sleep(0.05)
        sock.inject(_stop_request().SerializeToString())
        _join(runner, 2.0)
        assert cb._step_thread is not None and not cb._step_thread.is_alive()
        assert cb.loop.is_closed()


# ---------------------------------------------------------------------------
# Exception paths
# ---------------------------------------------------------------------------

class TestCBExceptionCleanup:
    def test_step_exception_is_contained_and_stop_still_joins(self):
        class Model(_EchoModel):
            def step(self, active_sequences):
                raise RuntimeError("step boom")

        sock = _MsgSocket()
        cb = CBLoop(Model(), sock, log)
        runner = _start(cb)

        sock.inject(_add_request("boom-1").SerializeToString())
        resp = sock.wait_for("boom-1", timeout=3.0)
        assert resp.single.status.code == "Error"

        sock.inject(_stop_request().SerializeToString())
        _join(runner, 3.0)
        assert cb._step_thread is not None and not cb._step_thread.is_alive()
        assert cb.loop.is_closed()

    def test_prefill_exception_is_contained_and_stop_still_joins(self):
        class Model(_EchoModel):
            def prefill(self, uid, decoded_input):
                raise RuntimeError("prefill boom")

        sock = _MsgSocket()
        cb = CBLoop(Model(), sock, log)
        runner = _start(cb)

        sock.inject(_add_request("pboom-1").SerializeToString())
        resp = sock.wait_for("pboom-1", timeout=3.0)
        assert resp.single.status.code == "Error"

        sock.inject(_stop_request().SerializeToString())
        _join(runner, 3.0)
        assert cb._step_thread is not None and not cb._step_thread.is_alive()
        assert cb.loop.is_closed()


# ---------------------------------------------------------------------------
# Batch request defense
# ---------------------------------------------------------------------------

def _bare_cb_loop():
    """Build a CBLoop without starting its threads.

    ``_dispatch_request`` only touches the outbound queue and the stop event
    for non-batch branches, so a bare instance is enough to drive the frame it
    produces without a socket, model, or event loop.
    """
    cb = object.__new__(CBLoop)
    cb.log = log
    cb._stop = threading.Event()
    cb._outbound = queue.Queue()
    cb._pending_send = collections.deque()
    cb._wakeup_send = None
    return cb


class TestCBBatchRequestDefense:
    def test_batch_request_gets_one_501_item_per_uid(self):
        """A CB worker cannot consume the protocol Batch shape, so a batch it
        receives must fail fast per item instead of leaving every waiter to
        time out. The items carry "internal" origin so the core does not score
        this as a sick worker and eject it."""
        cb = _bare_cb_loop()
        request = Request(
            uid="batch-1",
            batch=BatchRequest(items=[BatchItem(uid="a"), BatchItem(uid="b")]),
        )

        cb._dispatch_request(request.SerializeToString())

        raw = cb._outbound.get_nowait()
        resp = Response()
        resp.ParseFromString(raw)
        assert resp.uid == "batch-1"
        assert resp.HasField("batch")
        assert [item.uid for item in resp.batch.items] == ["a", "b"]
        for item in resp.batch.items:
            assert item.data == b""
            assert item.status_code == 501
            assert item.status.code == "Error"
            assert item.status.message
            assert item.error_origin == "internal"


# ---------------------------------------------------------------------------
# Real ZeroMQ socket concurrency
# ---------------------------------------------------------------------------

class TestCBRealSocket:
    def test_real_inproc_socket_handles_concurrent_adds_then_stop(self):
        """Drive a real inproc PAIR socket: the step thread's outbound
        responses and the recv thread's socket reads must never touch the
        same zmq.Socket concurrently."""
        ctx = zmq.Context()
        endpoint = f"inproc://cb-lifecycle-{id(ctx)}"
        peer = ctx.socket(zmq.PAIR)
        peer.setsockopt(zmq.LINGER, 0)
        peer.bind(endpoint)
        sock = ctx.socket(zmq.PAIR)
        sock.setsockopt(zmq.LINGER, 0)
        sock.connect(endpoint)

        cb = CBLoop(_EchoModel(), sock, log)
        runner = _start(cb)
        try:
            # The real-socket path must use the inproc wakeup/Poller, not the
            # mock fallback: that is the code under test here.
            deadline = time.monotonic() + 2.0
            while cb._poller is None and time.monotonic() < deadline:
                time.sleep(0.001)
            assert cb._poller is not None, "real socket did not install the wakeup poller"

            expected = 25
            for i in range(expected):
                peer.send(_add_request(f"real-{i}").SerializeToString())

            seen = {}
            deadline = time.monotonic() + 5.0
            while len(seen) < expected and time.monotonic() < deadline:
                if peer.poll(100):
                    resp = Response()
                    resp.ParseFromString(peer.recv())
                    if resp.uid:
                        seen[resp.uid] = resp

            assert len(seen) == expected, (
                f"got {len(seen)}/{expected} responses through the real socket"
            )
            for uid, resp in seen.items():
                assert resp.single.status.code == "Ok", uid
                assert json.loads(resp.single.data) == {"out": [f"tok:{uid}"]}

            peer.send(_stop_request().SerializeToString())
            _join(runner, 3.0)
            assert cb._step_thread is not None
            assert not cb._step_thread.is_alive()
            assert cb.loop.is_closed()
        finally:
            sock.close(0)
            peer.close(0)
            ctx.term()

    def test_real_inproc_socket_stop_with_no_traffic(self):
        ctx = zmq.Context()
        endpoint = f"inproc://cb-idle-{id(ctx)}"
        peer = ctx.socket(zmq.PAIR)
        peer.setsockopt(zmq.LINGER, 0)
        peer.bind(endpoint)
        sock = ctx.socket(zmq.PAIR)
        sock.setsockopt(zmq.LINGER, 0)
        sock.connect(endpoint)

        cb = CBLoop(_EchoModel(), sock, log)
        runner = _start(cb)
        try:
            time.sleep(0.05)
            peer.send(_stop_request().SerializeToString())
            _join(runner, 2.0)
            assert cb._step_thread is not None and not cb._step_thread.is_alive()
            assert cb.loop.is_closed()
        finally:
            sock.close(0)
            peer.close(0)
            ctx.term()
