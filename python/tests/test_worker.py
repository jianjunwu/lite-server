"""Tests for lite_server.worker.inference — unified async worker loop.

All models run on the single asyncio loop; sync methods are adapted by the
Pipeline.  Loop-level tests use mock sockets; pipeline-level tests call
``Pipeline.run_single`` directly.  Models must subclass ``LitAPI`` (the
loader and pipeline rely on the base methods existing).
"""

import asyncio
import json
import logging
import os
import subprocess
import sys
import textwrap
import threading
import time

import pytest
import zmq

from lite_server.api import BidiStreamHandler, LitAPI
from lite_server.callbacks import Callback
from lite_server.context import (
    Headers,
    RequestContext,
    RequestMeta,
    current_request,
    request_context,
)
from lite_server.pipeline import Pipeline
from lite_server.response import Response as LiteResponse
from lite_server.proto import (
    BatchItem,
    BatchRequest,
    FileChangedRequest,
    Request,
    RequestMeta as ProtoRequestMeta,
    Response,
    SingleRequest,
    StreamCancel,
    StreamChunk,
    StreamClose,
    StreamOpen,
    StreamRequest,
)
from lite_server.worker import inference

log = logging.getLogger("test_worker")


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

class AsyncMockSocket:
    """Mock zmq.asyncio socket: inject() feeds recv, _msgs captures send."""

    def __init__(self):
        self._msgs = []
        self._incoming = []

    async def send(self, data):
        self._msgs.append(data)

    async def recv(self):
        while not self._incoming:
            await asyncio.sleep(0.001)
        return self._incoming.pop(0)

    def inject(self, data):
        self._incoming.append(data)


class SyncMockSocket:
    """Mock sync zmq socket for the CB loop.

    Mirrors the subset of ``zmq.Socket`` the loop's single-owner I/O path
    needs: ``poll`` (so outbound frames are drained without a blocking
    ``recv``) plus the ``flags`` argument on send/recv.
    """

    def __init__(self):
        self._msgs = []
        self._incoming = []
        self._cv = threading.Condition()

    def send(self, data, flags=0):
        with self._cv:
            self._msgs.append(data)
            self._cv.notify_all()

    def recv(self, flags=0):
        with self._cv:
            while not self._incoming:
                self._cv.wait(0.05)
            return self._incoming.pop(0)

    def poll(self, timeout=None):
        # zmq.poll's timeout is milliseconds; None blocks.
        deadline = None if timeout is None else time.monotonic() + timeout / 1000.0
        with self._cv:
            while not self._incoming:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return 0
                self._cv.wait(remaining)
            return zmq.POLLIN

    def inject(self, data):
        with self._cv:
            self._incoming.append(data)
            self._cv.notify_all()


def drive_loop(model, socket, delay=0.05, timeout=5.0):
    """Run run_async_loop briefly: start → drain injected messages → cancel.

    Waits until the socket's injected queue is consumed (deadline-bounded)
    before the final settle delay, instead of relying on a fixed wall-clock
    sleep alone — a bare fixed delay races under xdist CPU contention and
    flakes (loop cancelled before all messages were processed).
    """

    async def runner():
        task = asyncio.create_task(inference.run_async_loop(model, socket, "test", log))
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while socket._incoming and loop.time() < deadline:
            await asyncio.sleep(0.001)
        # Settle: let in-flight handler tasks (created per request) finish.
        await asyncio.sleep(delay)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(runner())


def start_cb_loop(model, socket):
    """Start run_cb_loop on a daemon thread."""
    t = threading.Thread(
        target=inference.run_cb_loop, args=(model, socket, "test_model", log), daemon=True
    )
    t.start()
    return t


def wait_for_response(socket, uid, timeout=5.0) -> Response:
    deadline = time.time() + timeout
    while time.time() < deadline:
        for msg in list(socket._msgs):
            resp = Response()
            resp.ParseFromString(msg)
            if resp.uid == uid:
                return resp
        time.sleep(0.01)
    raise AssertionError(f"No response for {uid} within {timeout}s")


def run_single(model, data=None, meta=None, callbacks=()):
    """Drive Pipeline.run_single synchronously for one request."""
    if data is None:
        data = json.dumps({"input": 5}).encode()
    if meta is None:
        meta = RequestMeta(
            route="/predict", headers=Headers(), client_ip="",
            request_id="", timestamp_ns=0,
        )
    pipe = Pipeline.build(model, list(callbacks))
    return asyncio.run(pipe.run_single(data, meta))


class TestInferenceModule:
    def test_has_parse_args(self):
        assert hasattr(inference, "parse_args")

    def test_has_worker_main(self):
        assert hasattr(inference, "worker_main")

    def test_has_unified_loops(self):
        assert hasattr(inference, "run_async_loop")
        assert hasattr(inference, "run_cb_loop")
        # The old sync standard loop is gone (0.7.0: unified async).
        assert not hasattr(inference, "run_standard_loop")


class TestSigtermHandler:
    """_install_sigterm_handler routes SIGTERM into the teardown path."""

    def test_installs_one_handler_that_raises_keyboard_interrupt(self, monkeypatch):
        calls = []

        def fake_signal(signum, handler):
            calls.append((signum, handler))

        monkeypatch.setattr(inference.signal, "signal", fake_signal)

        assert inference._install_sigterm_handler() is True
        assert len(calls) == 1, "exactly one SIGTERM handler must be installed"
        signum, handler = calls[0]
        assert signum == inference.signal.SIGTERM
        with pytest.raises(KeyboardInterrupt):
            handler(signum, None)

    def test_no_install_off_the_main_thread(self, monkeypatch):
        calls = []
        monkeypatch.setattr(
            inference.signal, "signal", lambda signum, handler: calls.append(signum)
        )
        installed = []

        def target():
            installed.append(inference._install_sigterm_handler())

        thread = threading.Thread(target=target)
        thread.start()
        thread.join()
        assert installed == [False]
        assert calls == [], "signal.signal must not be called off the main thread"

    def test_no_install_without_sigterm(self, monkeypatch):
        calls = []
        monkeypatch.setattr(
            inference.signal, "signal", lambda signum, handler: calls.append(signum)
        )
        monkeypatch.delattr(inference.signal, "SIGTERM", raising=False)
        assert inference._install_sigterm_handler() is False
        assert calls == []

    def test_signal_while_loading_is_latched_not_raised(self):
        ready = threading.Event()
        pending = threading.Event()

        inference._handle_sigterm(ready, pending)

        assert pending.is_set(), "a mid-load SIGTERM must be recorded"
        assert not ready.is_set()

    def test_signal_after_ready_raises(self):
        ready = threading.Event()
        ready.set()
        pending = threading.Event()

        with pytest.raises(KeyboardInterrupt):
            inference._handle_sigterm(ready, pending)

        assert not pending.is_set()

    def test_pending_signal_after_load_tears_down_and_exits(self, tmp_path):
        marker = tmp_path / "torn_down"

        class _Model:
            def teardown(self):
                marker.write_text("ok")

        ready = threading.Event()
        pending = threading.Event()
        pending.set()

        with pytest.raises(SystemExit) as excinfo:
            inference._honor_pending_sigterm(
                ready, pending, _Model(), logging.getLogger("test"))

        assert excinfo.value.code == 0
        assert ready.is_set()
        assert marker.read_text() == "ok"

    def test_no_pending_signal_after_load_enters_serve_loop(self, tmp_path):
        marker = tmp_path / "torn_down"

        class _Model:
            def teardown(self):
                marker.write_text("unexpected")

        ready = threading.Event()
        pending = threading.Event()

        inference._honor_pending_sigterm(
            ready, pending, _Model(), logging.getLogger("test"))

        assert ready.is_set()
        assert not marker.exists()


class TestWorkerMetadata:
    """inference.worker_metadata — handshake tensor declaration normalization."""

    class _Model(LitAPI):
        def predict(self, x):
            return x

    def _model_with(self, declaration):
        model = self._Model()
        model.metadata = lambda: declaration
        return model

    def test_default_litapi_declaration_is_empty(self):
        assert inference.worker_metadata(self._Model()) == {"inputs": [], "outputs": []}

    def test_valid_declaration_passes_through(self):
        declared = {
            "inputs": [{"name": "input", "datatype": "FP32", "shape": [-1, 4]}],
            "outputs": [{"name": "output", "datatype": "INT64", "shape": [1]}],
        }
        assert inference.worker_metadata(self._model_with(declared)) == declared

    def test_missing_sections_default_to_empty(self):
        model = self._model_with({"inputs": [{"name": "x", "datatype": "FP32", "shape": []}]})
        result = inference.worker_metadata(model)
        assert result["outputs"] == []
        assert result["inputs"][0]["name"] == "x"

    def test_non_dict_declaration_rejected(self):
        with pytest.raises(TypeError, match="must return a dict"):
            inference.worker_metadata(self._model_with(["not", "a", "dict"]))

    def test_unknown_top_level_key_rejected(self):
        with pytest.raises(ValueError, match="unknown keys"):
            inference.worker_metadata(self._model_with({"tensors": []}))

    def test_unknown_tensor_key_rejected(self):
        declared = {"inputs": [{"name": "x", "datatype": "FP32", "shape": [], "dtype": "FP32"}]}
        with pytest.raises(ValueError, match="unknown keys"):
            inference.worker_metadata(self._model_with(declared))

    def test_non_int_shape_rejected(self):
        declared = {"inputs": [{"name": "x", "datatype": "FP32", "shape": ["-1"]}]}
        with pytest.raises(TypeError, match="shape"):
            inference.worker_metadata(self._model_with(declared))


class TestLoadModelConfig:
    def test_loads_valid_yaml(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        cfg.write_text("max_batch_size: 4\nstream: true\n")
        assert inference.load_model_config(str(cfg)) == {"max_batch_size": 4, "stream": True}

    def test_missing_file_returns_empty(self, tmp_path):
        assert inference.load_model_config(str(tmp_path / "nope.yaml")) == {}


class TestLoadLitAPI:
    def test_loads_class_with_predict(self, tmp_path):
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent('''
            from lite_server import LitAPI

            class MyModel(LitAPI):
                def predict(self, x):
                    return {"output": x * 2}
        '''))
        api = inference.load_litapi(str(model_py), {})
        assert hasattr(api, "predict")
        assert api.predict(5) == {"output": 10}
        # The pipeline is built and attached at load time
        assert isinstance(api._pipeline, Pipeline)

    def test_calls_setup_with_device(self, tmp_path):
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent('''
            from lite_server import LitAPI

            class MyModel(LitAPI):
                def setup(self, device):
                    self.dev = device
                def predict(self, x):
                    return x
        '''))
        api = inference.load_litapi(str(model_py), {}, device="cpu:0")
        assert api.dev == "cpu:0"

    def test_raises_when_no_predict(self, tmp_path):
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent('''
            class MyModel:
                pass
        '''))
        with pytest.raises(RuntimeError, match="No LitAPI subclass"):
            inference.load_litapi(str(model_py), {})

    def test_raises_when_not_litapi_subclass(self, tmp_path):
        """Plain classes with predict are rejected — the pipeline relies on
        the LitAPI base methods existing."""
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent('''
            class MyModel:
                def __init__(self, **kwargs):
                    pass
                def predict(self, x):
                    return x
        '''))
        with pytest.raises(RuntimeError, match="No LitAPI subclass"):
            inference.load_litapi(str(model_py), {})

    def test_loads_with_local_sibling_import(self, tmp_path):
        """model.py that imports a sibling module (e.g. utils) should load successfully."""
        utils_py = tmp_path / "utils.py"
        utils_py.write_text(textwrap.dedent('''
            def add(x):
                return x + 1
        '''))
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent('''
            from lite_server import LitAPI
            from utils import add

            class MyModel(LitAPI):
                def predict(self, x):
                    return {"result": add(x)}
        '''))
        api = inference.load_litapi(str(model_py), {})
        assert api.predict(5) == {"result": 6}

    def test_sys_path_cleaned_after_load(self, tmp_path):
        """model_dir should not remain in sys.path after load_litapi returns."""
        saved_utils = sys.modules.pop("utils", None)
        try:
            utils_py = tmp_path / "utils.py"
            utils_py.write_text("def noop(): pass\n")
            model_py = tmp_path / "model.py"
            model_py.write_text(textwrap.dedent('''
                from lite_server import LitAPI
                from utils import noop

                class MyModel(LitAPI):
                    def predict(self, x):
                        return x
            '''))
            model_dir = str(tmp_path)
            assert model_dir not in sys.path
            inference.load_litapi(str(model_py), {})
            assert model_dir not in sys.path
        finally:
            sys.modules.pop("utils", None)
            if saved_utils is not None:
                sys.modules["utils"] = saved_utils

    def test_loads_callbacks_from_model_dir(self, tmp_path):
        """Callbacks defined in the model directory should be loaded."""
        saved = sys.modules.pop("callbacks", None)
        try:
            callbacks_py = tmp_path / "callbacks.py"
            callbacks_py.write_text(textwrap.dedent('''
                from lite_server.callbacks import Callback

                class Tracker(Callback):
                    def before_decode_request(self, ctx):
                        ctx.request["_hooked"] = True
            '''))

            model_py = tmp_path / "model.py"
            model_py.write_text(textwrap.dedent('''
                from lite_server import LitAPI

                class MyModel(LitAPI):
                    def predict(self, x):
                        return x
            '''))

            config = {"callbacks": ["callbacks.Tracker"]}
            api = inference.load_litapi(str(model_py), config)
            assert hasattr(api, "predict")
            callbacks = api._pipeline.callbacks
            assert len(callbacks) == 1
            assert type(callbacks[0]).__name__ == "Tracker"
        finally:
            sys.modules.pop("callbacks", None)
            if saved is not None:
                sys.modules["callbacks"] = saved

    def test_after_predict_callback_ok_when_no_route_handlers(self, tmp_path):
        """A model with after_predict callbacks but NO @route handlers should load:
        after_predict is valid for the model pipeline (decode→predict→encode).
        Regression test for Pipeline.for_route rejecting valid model callbacks."""
        saved = sys.modules.pop("callbacks", None)
        try:
            callbacks_py = tmp_path / "callbacks.py"
            callbacks_py.write_text(textwrap.dedent('''
                from lite_server.callbacks import Callback

                class AuditLogger(Callback):
                    def before_decode_request(self, ctx):
                        pass

                    def after_predict(self, ctx):
                        pass
            '''))
            model_py = tmp_path / "model.py"
            model_py.write_text(textwrap.dedent('''
                from lite_server import LitAPI

                class MyModel(LitAPI):
                    def decode_request(self, request, ctx=None):
                        return request.get("input")

                    def predict(self, x):
                        return x

                    def encode_response(self, output, ctx=None):
                        return {"output": output}
            '''))
            config = {"callbacks": ["callbacks.AuditLogger"]}
            api = inference.load_litapi(str(model_py), config)
            assert hasattr(api, "_pipeline")
            # after_predict should be registered on the model pipeline
            assert len(api._pipeline._chains.get("after_predict", [])) == 1
            # No @route handlers → _route_pipeline must NOT be built
            assert not hasattr(api, "_route_pipeline")
        finally:
            sys.modules.pop("callbacks", None)
            if saved is not None:
                sys.modules["callbacks"] = saved

    def test_after_predict_callback_rejected_when_route_handlers_present(self, tmp_path):
        """When a model has @route handlers AND after_predict callbacks, it must
        still be rejected — routes have no encode stage."""
        saved = sys.modules.pop("callbacks", None)
        try:
            callbacks_py = tmp_path / "callbacks.py"
            callbacks_py.write_text(textwrap.dedent('''
                from lite_server.callbacks import Callback

                class AuditLogger(Callback):
                    def before_decode_request(self, ctx):
                        pass

                    def after_predict(self, ctx):
                        pass
            '''))
            model_py = tmp_path / "model.py"
            model_py.write_text(textwrap.dedent('''
                from lite_server import LitAPI, route

                class MyModel(LitAPI):
                    def predict(self, x):
                        return x

                    @route.get("/custom")
                    async def my_route(self, ctx):
                        return {"ok": True}
            '''))
            config = {"callbacks": ["callbacks.AuditLogger"]}
            with pytest.raises(RuntimeError, match="after_predict"):
                inference.load_litapi(str(model_py), config)
        finally:
            sys.modules.pop("callbacks", None)
            if saved is not None:
                sys.modules["callbacks"] = saved

    def test_old_signature_callback_fails_loudly(self, tmp_path):
        """Pre-0.7 (value, meta) callbacks are rejected at load time."""
        saved = sys.modules.pop("callbacks", None)
        try:
            callbacks_py = tmp_path / "callbacks.py"
            callbacks_py.write_text(textwrap.dedent('''
                from lite_server.callbacks import Callback

                class Old(Callback):
                    def on_before_decode(self, request, meta):
                        return request
            '''))
            model_py = tmp_path / "model.py"
            model_py.write_text(textwrap.dedent('''
                from lite_server import LitAPI

                class MyModel(LitAPI):
                    def predict(self, x):
                        return x
            '''))
            with pytest.raises(RuntimeError, match="on_before_decode"):
                inference.load_litapi(str(model_py), {"callbacks": ["callbacks.Old"]})
        finally:
            sys.modules.pop("callbacks", None)
            if saved is not None:
                sys.modules["callbacks"] = saved

    def test_teardown_runs_when_after_setup_raises(self, tmp_path, monkeypatch):
        """``setup()`` completed, so a later load failure (after_setup here)
        must still invoke ``teardown()`` — otherwise model-held resources
        leak on every failed startup."""
        marker = tmp_path / "torn-down"
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent(f'''
            from lite_server import LitAPI

            class MyModel(LitAPI):
                def setup(self, device):
                    pass

                def teardown(self):
                    with open({str(marker)!r}, "w") as f:
                        f.write("yes")

                def predict(self, x):
                    return x
        '''))

        class BoomPipeline:
            def __init__(self, api):
                self.api = api

            def trigger_lifecycle(self, name, *args):
                if name == "after_setup":
                    raise RuntimeError("after_setup boom")

            def close(self):
                pass

        monkeypatch.setattr(
            inference.Pipeline, "build",
            lambda api, callbacks: BoomPipeline(api),
        )

        with pytest.raises(RuntimeError, match="after_setup boom"):
            inference.load_litapi(str(model_py), {})

        assert marker.exists(), (
            "teardown must run after a post-setup load failure"
        )


# ---------------------------------------------------------------------------
# Pipeline-level single-request tests
# ---------------------------------------------------------------------------

class TestRunSingle:
    def test_basic_predict(self):
        class MockAPI(LitAPI):
            def predict(self, x):
                return {"output": x.get("input", 0) * 2}

        resp_bytes, status, metrics, _ = run_single(MockAPI())
        assert json.loads(resp_bytes) == {"output": 10}
        assert status.code == "Ok"

    def test_before_decode_request_hook_can_modify(self):
        class HookCB(Callback):
            def before_decode_request(self, ctx):
                ctx.request["input"] = ctx.request["input"] + 1
                return ctx.request

        class HookAPI(LitAPI):
            def predict(self, x):
                return {"output": x["input"] * 2}

        resp_bytes, status, metrics, _ = run_single(HookAPI(), callbacks=[HookCB()])
        assert json.loads(resp_bytes) == {"output": 12}

    def test_before_decode_request_hook_can_reject(self):
        class RejectCB(Callback):
            def before_decode_request(self, ctx):
                raise ValueError("rejected")

        class RejectAPI(LitAPI):
            def predict(self, x):
                return x

        with pytest.raises(ValueError, match="rejected"):
            run_single(RejectAPI(), callbacks=[RejectCB()])

    def test_skips_hooks_when_not_implemented(self):
        class PlainAPI(LitAPI):
            def predict(self, x):
                return {"output": x.get("input", 0) * 2}

        resp_bytes, status, metrics, _ = run_single(PlainAPI())
        assert json.loads(resp_bytes) == {"output": 10}

    def test_after_encode_response_with_headers_returns_headers_in_tuple(self):
        class HeaderCB(Callback):
            def after_encode_response(self, ctx):
                return ctx.respond(
                    ctx.response,
                    headers={"X-Custom": "hello", "X-Other": "world"},
                )

        class HeaderAPI(LitAPI):
            def predict(self, x):
                return {"output": x.get("input", 0) * 2}

        resp_bytes, status, metrics, headers = run_single(HeaderAPI(), callbacks=[HeaderCB()])
        assert json.loads(resp_bytes) == {"output": 10}
        assert status.code == "Ok"
        assert headers == {"X-Custom": "hello", "X-Other": "world"}

    def test_async_after_encode_response_with_headers(self):
        class AsyncHeaderCB(Callback):
            async def after_encode_response(self, ctx):
                return ctx.respond(
                    ctx.response, headers={"X-Async": "true"},
                )

        class AsyncHeaderAPI(LitAPI):
            async def predict(self, x):
                return {"output": x.get("input", 0) * 2}

        resp_bytes, status, metrics, headers = run_single(
            AsyncHeaderAPI(), callbacks=[AsyncHeaderCB()]
        )
        assert json.loads(resp_bytes) == {"output": 10}
        assert headers == {"X-Async": "true"}

    def test_async_predict(self):
        class SimpleAsyncAPI(LitAPI):
            async def predict(self, x):
                return {"output": x["input"] * 3}

        resp_bytes, status, metrics, _ = run_single(SimpleAsyncAPI())
        assert json.loads(resp_bytes) == {"output": 15}
        assert status.code == "Ok"

    def test_mixed_sync_async_hooks(self):
        class MixedCB(Callback):
            async def before_decode_request(self, ctx):
                ctx.request["hooked"] = True
                return ctx.request

            def after_encode_response(self, ctx):
                ctx.response["sync_hook"] = True
                return ctx.response

        class MixedAPI(LitAPI):
            async def predict(self, x):
                return x

        resp_bytes, status, metrics, _ = run_single(
            MixedAPI(), callbacks=[MixedCB()], data=json.dumps({"input": 1}).encode()
        )
        assert json.loads(resp_bytes) == {"input": 1, "hooked": True, "sync_hook": True}

    def test_after_encode_response_wraps_response(self):
        class WrapCB(Callback):
            def after_encode_response(self, ctx):
                return {"wrapped": ctx.response}

        class PlainAPI(LitAPI):
            def predict(self, x):
                return {"output": x.get("input", 0) * 2}

        resp_bytes, status, metrics, headers = run_single(PlainAPI(), callbacks=[WrapCB()])
        assert json.loads(resp_bytes) == {"wrapped": {"output": 10}}
        assert headers is None

    def test_no_hooks_still_returns_none_headers(self):
        class NoHookAPI(LitAPI):
            def predict(self, x):
                return {"output": x.get("input", 0) + 1}

        resp_bytes, status, metrics, headers = run_single(NoHookAPI())
        assert json.loads(resp_bytes) == {"output": 6}
        assert headers is None

    def test_async_predict_pipeline(self):
        class AsyncCB(Callback):
            async def before_decode_request(self, ctx):
                ctx.request["before_decode_request"] = True
                return ctx.request

            async def after_encode_response(self, ctx):
                ctx.response["after_encode_response"] = True
                return ctx.response

        class AsyncAPI(LitAPI):
            async def decode_request(self, req):
                return {"decoded": req["input"]}

            async def predict(self, x):
                return {"output": x["decoded"] * 2}

            async def encode_response(self, out):
                return {"encoded": out["output"]}

        resp_bytes, status, metrics, _ = run_single(AsyncAPI(), callbacks=[AsyncCB()])
        assert json.loads(resp_bytes) == {"encoded": 10, "after_encode_response": True}
        assert status.code == "Ok"


class TestOuterHandlerErrorTraceback:
    """The outer request handler emits exactly one single-line ERROR record
    per failure — visible at the default INFO level so failures can be
    located in the user's model.py — while the client still receives a
    structured 500 (no WORKER_CRASHED regression)."""

    def test_async_loop_logs_traceback_once_at_error(self, caplog):
        class BoomModel(LitAPI):
            def predict(self, x):
                return {"output": 1 / 0}  # ZeroDivisionError, like the user's 1/0

        socket = AsyncMockSocket()
        req = Request(uid="err-async", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())

        with caplog.at_level(logging.ERROR):
            drive_loop(BoomModel(), socket)

        tb_records = [r for r in caplog.records
                      if r.levelno >= logging.ERROR
                      and "ZeroDivisionError" in r.getMessage()
                      and "predict" in r.getMessage()]
        assert len(tb_records) == 1, (
            "expected exactly one ERROR record for the failure (no explosion), got "
            f"{len(tb_records)}: {[r.getMessage() for r in caplog.records]}"
        )
        msg = tb_records[0].getMessage()
        assert "\n" not in msg, "must stay a single line (Rust forwarder splits on newlines)"
        assert "test_worker.py" in msg, f"location frame missing from: {msg}"

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "err-async"
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "500"
        assert json.loads(resp.single.data)["error"]["type"] == "server_error"

    def test_cb_loop_logs_step_failure_as_one_error_line(self, caplog):
        """Continuous-batching step() failure must also be one ERROR line."""

        class BoomCBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", 0)

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                # Raise directly: a listcomp gets its own frame on Python < 3.12,
                # which would make the deepest-frame assertion version-dependent.
                raise ZeroDivisionError("division by zero")

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-err-1"
        req.single.data = json.dumps({"input": 1}).encode()
        socket.inject(req.SerializeToString())

        with caplog.at_level(logging.ERROR):
            start_cb_loop(BoomCBModel(), socket)
            deadline = time.time() + 5
            while time.time() < deadline and not socket._msgs:
                time.sleep(0.01)
            time.sleep(0.3)  # let the ERROR log record settle

        tb_records = [r for r in caplog.records
                      if r.levelno >= logging.ERROR
                      and "ZeroDivisionError" in r.getMessage()
                      and "cb step error" in r.getMessage()]
        assert len(tb_records) == 1, (
            "expected exactly one ERROR record for the cb step failure, got "
            f"{len(tb_records)}: {[r.getMessage() for r in caplog.records]}"
        )
        msg = tb_records[0].getMessage()
        assert "\n" not in msg, "must stay a single line (Rust forwarder splits on newlines)"
        assert "in step" in msg, f"location frame missing from: {msg}"

        assert socket._msgs, "no error response sent for the failed sequence"
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "cb-err-1"
        assert resp.single.status.code == "Error"
        assert resp.single.error_origin == "internal"


class TestWorkerErrorOrigin:
    """Every error frame carries where the failure originated, so the core can
    retry and score workers without punishing a model bug."""

    def test_value_error_is_internal_and_logs_an_escaped_traceback(self, caplog):
        class BoomModel(LitAPI):
            def predict(self, x):
                raise ValueError("deterministic bug")

        socket = AsyncMockSocket()
        req = Request(
            uid="origin-internal",
            single=SingleRequest(data=json.dumps({"input": 1}).encode()),
        )
        socket.inject(req.SerializeToString())

        with caplog.at_level(logging.ERROR):
            drive_loop(BoomModel(), socket)

        # A deterministic model failure is answered once: no internal retry.
        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.message == "500"
        assert resp.single.error_origin == "internal"

        records = [
            r for r in caplog.records
            if r.levelno >= logging.ERROR and "ValueError" in r.getMessage()
        ]
        assert len(records) == 1, [r.getMessage() for r in caplog.records]
        message = records[0].getMessage()
        assert "traceback=" in message
        assert "\n" not in message, "the traceback must stay one log event"
        assert "\\n" in message, "the traceback newlines must be escaped"

    def test_http_exception_is_model_origin(self):
        from lite_server.exceptions import HTTPException

        class RejectModel(LitAPI):
            def predict(self, x):
                raise HTTPException(422, "input too long")

        socket = AsyncMockSocket()
        req = Request(
            uid="origin-model",
            single=SingleRequest(data=json.dumps({"input": 1}).encode()),
        )
        socket.inject(req.SerializeToString())
        drive_loop(RejectModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.message == "422"
        assert resp.single.error_origin == "model"

    def test_request_cancelled_is_cancel_origin(self):
        from lite_server.exceptions import RequestCancelled

        class CancelledModel(LitAPI):
            def predict(self, x):
                raise RequestCancelled()

        socket = AsyncMockSocket()
        req = Request(
            uid="origin-cancel",
            single=SingleRequest(data=json.dumps({"input": 1}).encode()),
        )
        socket.inject(req.SerializeToString())
        drive_loop(CancelledModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.message == "504"
        assert resp.single.error_origin == "cancel"

    def test_batch_item_origins_follow_the_exception_kind(self):
        from lite_server.exceptions import HTTPException, RequestCancelled

        class MixedModel(LitAPI):
            def predict(self, x):
                kind = x["kind"]
                if kind == "model":
                    raise HTTPException(422, "bad input")
                if kind == "cancel":
                    raise RequestCancelled()
                raise ValueError("bug")

        socket = AsyncMockSocket()
        req = Request(
            uid="origin-batch",
            batch=BatchRequest(items=[
                BatchItem(uid="model", data=json.dumps({"kind": "model"}).encode()),
                BatchItem(uid="internal", data=json.dumps({"kind": "internal"}).encode()),
                BatchItem(uid="cancel", data=json.dumps({"kind": "cancel"}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(MixedModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        origins = {item.uid: item.error_origin for item in resp.batch.items}
        assert origins == {
            "model": "model",
            "internal": "internal",
            "cancel": "cancel",
        }


class TestCBLoopRemove:
    """Client-disconnect cancellation for continuous-batching sequences."""

    def test_deadline_cb_sequence_expiring_mid_generation_stops_stepping(self):
        """A CB sequence whose deadline passes mid-generation must stop.

        The add-entry check only covers already-expired requests; the step
        loop must re-check per round (mirroring streaming's cooperative
        ``_deadline_passed`` between chunks) so a sequence that outlives its
        deadline is dropped instead of generating until ``has_finished``.
        """
        steps = []

        class GenModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                steps.append(len(active_sequences))
                return [1 for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return False  # never finishes

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        add = Request()
        add.uid = "cb-mid-dead-1"
        add.single.data = json.dumps({"input": 1}).encode()
        add.meta.deadline_unix_ns = time.time_ns() + 200_000_000  # +200ms
        socket.inject(add.SerializeToString())

        start_cb_loop(GenModel(), socket)
        deadline = time.time() + 5
        while time.time() < deadline and not steps:
            time.sleep(0.01)
        assert steps, "generation never started"

        time.sleep(0.5)  # well past the +200ms deadline
        steps_at_deadline = len(steps)
        time.sleep(0.3)
        assert len(steps) == steps_at_deadline, (
            "CB sequence kept stepping past its deadline: "
            f"{steps_at_deadline} -> {len(steps)} steps"
        )

    def test_controlflow_cb_remove_ignored_keeps_stepping(self):
        """A cb_remove control message must stop the sequence's generation.

        The proto contract (CBRemoveRequest) exists and the stream paths
        cancel the worker on client disconnect — but the CB recv loop only
        matches ``stop`` and ``single``, so a ``cb_remove`` is silently
        dropped and the sequence keeps stepping to completion, burning
        compute on a response nobody will read.
        """
        steps = []

        class GenModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                steps.append(len(active_sequences))
                return [1 for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return False  # never finishes: generation runs until removed

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        add = Request()
        add.uid = "cb-rm-1"
        add.single.data = json.dumps({"input": 1}).encode()
        socket.inject(add.SerializeToString())

        start_cb_loop(GenModel(), socket)
        deadline = time.time() + 5
        while time.time() < deadline and not steps:
            time.sleep(0.01)
        assert steps, "generation never started"

        steps_at_remove = len(steps)

        rm = Request()
        rm.uid = "cb-rm-1"
        rm.cb_remove.uid = "cb-rm-1"
        socket.inject(rm.SerializeToString())

        time.sleep(0.3)  # let any in-flight step drain after the removal
        settled = len(steps)
        time.sleep(0.3)  # plenty of step-loop cycles to observe continued stepping
        assert len(steps) == settled, (
            "cb_remove did not stop generation: steps kept increasing after "
            f"removal settled ({steps_at_remove} -> {settled} -> {len(steps)}). "
            "At most the one step already in flight may complete after "
            "removal; the sequence must then never step again."
        )

    def test_controlflow_stream_open_to_cb_worker_swallowed_no_response(self):
        """A stream-open routed to a CB worker must not be silently dropped.

        ``continuous_batching`` is a per-model config the server never
        checks, and the CB recv loop ignores ``stream`` payloads entirely —
        the client hangs until its deadline instead of receiving an error
        (the docs pair ``stream: true`` with ``continuous_batching: true``).
        """
        class CBStreamModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return [1 for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        open_req = Request()
        open_req.uid = "cb-stream-1"
        open_req.stream.stream_id = "cb-stream-1"
        open_req.stream.open.data = json.dumps({"input": 1}).encode()
        socket.inject(open_req.SerializeToString())

        start_cb_loop(CBStreamModel(), socket)
        time.sleep(0.5)
        assert socket._msgs, (
            "stream-open to a CB worker was swallowed: no error frame, no start "
            "frame — the client hangs until its own deadline"
        )

    def test_controlflow_file_changed_to_cb_worker_swallowed_forces_restart(self):
        """FILE_CHANGED to a CB worker must get a reply (handled=true/false).

        The server waits ``file_changed_timeout`` (default 60s) for each
        worker's reply and restarts the whole version when any worker fails
        to answer — the CB recv loop ignores ``file_changed``, so a CB
        model's hot reload always stalls 60s and then force-restarts,
        killing in-flight requests.
        """
        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return [1 for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        fc = Request()
        fc.uid = "cb-fc-1"
        fc.file_changed.paths.append("config.yaml")
        socket.inject(fc.SerializeToString())

        start_cb_loop(CBModel(), socket)
        time.sleep(0.5)
        assert socket._msgs, (
            "FILE_CHANGED to a CB worker was swallowed: the server times out "
            "after file_changed_timeout and force-restarts the version"
        )

    def test_deadline_cb_sequence_expired_deadline_still_prefills(self):
        """A CB sequence whose deadline already passed must not start work.

        ``deadline_unix_ns`` flows in request meta (x-lite-timeout) and the
        streaming path stops via ``_deadline_passed`` — the CB loop never
        checks it, so a request that already exceeded its deadline still
        runs a full prefill + generation, wasting compute the server-side
        timeout has already given up on.
        """
        steps = []

        class GenModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                steps.append(len(active_sequences))
                return [1 for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return False

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        add = Request()
        add.uid = "cb-dead-1"
        add.single.data = json.dumps({"input": 1}).encode()
        add.meta.deadline_unix_ns = time.time_ns() - 10_000_000_000  # already expired
        socket.inject(add.SerializeToString())

        start_cb_loop(GenModel(), socket)
        time.sleep(0.5)
        assert not steps, (
            "expired-deadline CB sequence still ran: "
            f"{len(steps)} steps of wasted generation"
        )


class TestHealthProbeMarker:
    """Health probes are identified by an explicit ``x-lite-probe``
    marker, not inferred from an empty body — an empty-body real request
    (e.g. gRPC Infer with no data) must run the pipeline instead of being
    short-circuited into a fabricated 200."""

    def test_probe_marker_short_circuits_predict(self):
        calls = []

        class RecModel(LitAPI):
            def decode_request(self, req):
                return req

            def predict(self, x):
                calls.append(x)
                return {"ok": True}

        socket = AsyncMockSocket()
        req = Request(uid="health-m-1-0")
        req.meta.headers["x-lite-probe"] = "health-check"
        req.single.data = b""  # empty body — same shape the Rust checker sends
        socket.inject(req.SerializeToString())
        drive_loop(RecModel(), socket)

        assert calls == [], f"probe must not run the model, predict calls: {calls}"
        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Ok"
        assert resp.single.data == b"{}"

    def test_empty_body_without_marker_runs_pipeline(self):
        calls = []

        class RecModel(LitAPI):
            def decode_request(self, req):
                return req

            def predict(self, x):
                calls.append(x)
                return {"ok": True}

        socket = AsyncMockSocket()
        req = Request(uid="real-empty-1")  # empty data, NO marker
        req.single.data = b""
        socket.inject(req.SerializeToString())
        drive_loop(RecModel(), socket)

        assert calls == [{}], (
            "empty-body real request must run the pipeline (empty JSON {}), "
            f"not be mistaken for a health probe; predict calls: {calls}"
        )

    def test_cb_worker_probe_replies_without_prefill(self):
        prefills = []

        class CBProbeModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                prefills.append(uid)

            def step(self, active_sequences):
                return [1 for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return output

        socket = SyncMockSocket()
        req = Request(uid="health-m-1-0")
        req.meta.headers["x-lite-probe"] = "health-check"
        req.single.data = b""
        socket.inject(req.SerializeToString())
        start_cb_loop(CBProbeModel(), socket)

        deadline = time.time() + 5
        while time.time() < deadline and not socket._msgs:
            time.sleep(0.01)
        assert socket._msgs, "probe to a CB worker got no reply"
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Ok"
        assert not prefills, (
            "probe must not prefill a fake CB sequence (today every health "
            f"probe burns a full generation); prefills: {prefills}"
        )


class TestMakeErrorResponse:
    def test_error_response_structure(self):
        resp = inference._make_error_response("uid-1", "something broke")
        assert resp.uid == "uid-1"
        assert resp.single.status.code == "Error"
        # Default (no explicit status_code) is a structured 500 server_error
        # so the client sees the real error instead of a sanitized WORKER_CRASHED.
        assert resp.single.status.message == "500"
        body = json.loads(resp.single.data)
        assert body["error"]["type"] == "server_error"
        assert body["error"]["message"] == "something broke"

    def test_error_response_carries_numeric_status_code_field(self):
        """The numeric status code must land in ``SingleResponse.status_code``
        (field 4), not only in ``Status.message``: the Rust classifier keys on
        the field to forward a 4xx verbatim (no retry, not a worker error)."""
        resp = inference._make_error_response("uid-1", "bad input", status_code=400)
        assert resp.single.status_code == 400, (
            "unary error frame dropped the numeric status code; the Rust side "
            f"then retries a deterministic 4xx (got status_code={resp.single.status_code})"
        )
        # Default (unexpected worker failure) still reports 500.
        assert inference._make_error_response("uid-2", "boom").single.status_code == 500

    def test_error_response_with_code_and_param(self):
        resp = inference._make_error_response(
            "uid-1", "bad input", status_code=400,
            error_type="invalid_request_error",
            code="invalid_input", param="temperature")
        body = json.loads(resp.single.data)
        assert body["error"]["code"] == "invalid_input"
        assert body["error"]["param"] == "temperature"

    def test_error_response_code_param_always_present(self):
        # Four-field error body contract: code/param are always present,
        # null when not set — same shape as the Rust HTTP error responses.
        resp = inference._make_error_response("uid-1", "boom")
        body = json.loads(resp.single.data)
        assert body["error"]["code"] is None
        assert body["error"]["param"] is None


class TestMakeStreamError:
    def test_stream_error_with_code_and_param(self):
        resp = inference._make_stream_error(
            "sid-1", "bad input", error_type="invalid_request_error",
            code="invalid_input", param="temperature")
        body = json.loads(resp.stream.error.message)
        assert body["error"]["type"] == "invalid_request_error"
        assert body["error"]["code"] == "invalid_input"
        assert body["error"]["param"] == "temperature"

    def test_stream_error_code_param_always_present(self):
        resp = inference._make_stream_error("sid-1", "boom", error_type="server_error")
        body = json.loads(resp.stream.error.message)
        assert body["error"]["code"] is None
        assert body["error"]["param"] is None


class TestMetaFromProto:
    def test_decodes_meta(self):
        from lite_server.proto import RequestMeta as ProtoMeta

        meta_pb = ProtoMeta(
            route="/predict",
            headers={"x-auth": "token"},
            client_ip="127.0.0.1",
            request_id="req-1",
            timestamp_ns=123456789,
        )
        meta = inference._meta_from_proto(meta_pb)
        assert meta.route == "/predict"
        assert meta.headers.get("x-auth") == "token"
        assert meta.client_ip == "127.0.0.1"
        assert meta.request_id == "req-1"
        assert meta.timestamp_ns == 123456789
        assert not hasattr(meta, "payload")

    def test_empty_meta(self):
        from lite_server.proto import RequestMeta as ProtoMeta

        meta_pb = ProtoMeta(route="/", headers={}, client_ip="", request_id="", timestamp_ns=0)
        meta = inference._meta_from_proto(meta_pb)
        assert meta.route == "/"
        assert meta.request_id == ""

    def test_reads_deadline_when_present(self):
        """deadline_unix_ns is carried from the proto when set."""
        from lite_server.proto import RequestMeta as ProtoMeta

        meta_pb = ProtoMeta(
            route="/predict", headers={}, client_ip="", request_id="r", timestamp_ns=0,
            deadline_unix_ns=1_700_000_000_000_000_000,
        )
        meta = inference._meta_from_proto(meta_pb)
        assert meta.deadline_unix_ns == 1_700_000_000_000_000_000

    def test_deadline_none_when_absent(self):
        """An unset deadline deserializes to None (unbounded)."""
        from lite_server.proto import RequestMeta as ProtoMeta

        meta_pb = ProtoMeta(route="/predict", headers={}, client_ip="", request_id="r", timestamp_ns=0)
        meta = inference._meta_from_proto(meta_pb)
        assert meta.deadline_unix_ns is None

    def test_sequence_fields_map_by_presence(self):
        """Typed sequence id and lifecycle markers ride the meta when present;
        an explicit sequence_start=False is a real value, not absent."""
        from lite_server.proto import RequestMeta as ProtoMeta

        meta_pb = ProtoMeta(
            route="/predict", headers={}, client_ip="", request_id="r", timestamp_ns=0,
            sequence_id="seq-typed",
            sequence_start=False,
            sequence_end=True,
        )
        meta = inference._meta_from_proto(meta_pb)
        assert meta.sequence_id == "seq-typed"
        assert meta.sequence_start is False, "explicit False must survive"
        assert meta.sequence_end is True

    def test_sequence_fields_default_to_none_when_absent(self):
        from lite_server.proto import RequestMeta as ProtoMeta

        meta_pb = ProtoMeta(route="/predict", headers={}, client_ip="", request_id="r", timestamp_ns=0)
        meta = inference._meta_from_proto(meta_pb)
        assert meta.sequence_id is None
        assert meta.sequence_start is None
        assert meta.sequence_end is None


class TestStdoutProtection:
    """C-level writes to fd 1 during model loading must not pollute the handshake."""

    def test_ready_signal_clean_after_os_write_to_fd1(self, tmp_path):
        """Simulate CANN/ONNX Runtime init writing to fd 1 during setup()."""
        model_py = tmp_path / "model.py"
        model_py.write_text(textwrap.dedent("""\
            import os as _os
            from lite_server import LitAPI

            class MyModel(LitAPI):
                def setup(self, device):
                    _os.write(1, b"[CANN] Initializing NPU...\\n")
                    _os.write(1, b"[CANN] Driver: 8.0.rc1\\n")
                def predict(self, x):
                    return {"output": x * 2}
        """))
        (tmp_path / "config.yaml").write_text("")

        this_dir = os.path.dirname(os.path.abspath(__file__))
        python_dir = os.path.dirname(this_dir)  # python/tests -> python/

        script = textwrap.dedent(f"""\
            import sys, json
            sys.path.insert(0, {repr(python_dir)})
            from lite_server.worker import inference
            api = inference.load_litapi({repr(str(model_py))}, {{}}, device="npu:0")
            print(json.dumps({{"status": "ready", "worker_id": 0}}), flush=True)
        """)

        env = os.environ.copy()
        env["PYTHONPATH"] = python_dir

        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True, text=True, timeout=30,
            cwd=str(tmp_path), env=env,
        )

        stdout_lines = [l for l in result.stdout.strip().split("\n") if l]
        assert len(stdout_lines) == 1, (
            f"Expected exactly 1 line on stdout (the ready signal), "
            f"got {len(stdout_lines)}: {stdout_lines}"
        )
        parsed = json.loads(stdout_lines[0])
        assert parsed["status"] == "ready"
        assert parsed["worker_id"] == 0


# ---------------------------------------------------------------------------
# run_async_loop integration tests
# ---------------------------------------------------------------------------

class TestAsyncLoop:
    def test_async_single_request(self):
        class AsyncModel(LitAPI):
            async def predict(self, x):
                return {"result": x["input"] * 2}

        socket = AsyncMockSocket()
        req = Request(uid="req-1", single=SingleRequest(data=json.dumps({"input": 5}).encode()))
        socket.inject(req.SerializeToString())
        drive_loop(AsyncModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "req-1"
        assert json.loads(resp.single.data) == {"result": 10}
        assert resp.single.status.code == "Ok"

    def test_typed_chat_request_dispatches_to_chat_api(self):
        from lite_server.chat import ChatAPI, ChatChoice, ChatMessage, ChatResponse, ChatUsage

        class ChatModel(ChatAPI, LitAPI):
            async def chat(self, request, ctx=None):
                assert request.messages[0].content == "hi"
                return ChatResponse(
                    id="chatcmpl-1",
                    created=1,
                    model=request.model,
                    choices=[ChatChoice(
                        index=0,
                        message=ChatMessage(role="assistant", content="ok"),
                        finish_reason="stop",
                    )],
                    usage=ChatUsage.of(1, 2),
                )

        socket = AsyncMockSocket()
        req = Request(
            uid="chat-1",
            single=SingleRequest(data=json.dumps({
                "model": "echo",
                "messages": [{"role": "user", "content": "hi"}],
            }).encode()),
        )
        req.meta.operation = "chat"
        socket.inject(req.SerializeToString())
        drive_loop(ChatModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        body = json.loads(resp.single.data)
        assert resp.single.status.code == "Ok"
        assert body["object"] == "chat.completion"
        assert body["choices"][0]["message"]["content"] == "ok"
        assert body["usage"]["total_tokens"] == 3

    def test_typed_chat_usage_is_reported_on_the_response_metrics(self):
        from lite_server.chat import (
            ChatAPI,
            ChatChoice,
            ChatMessage,
            ChatResponse,
            ChatUsage,
        )

        class ChatModel(ChatAPI, LitAPI):
            async def chat(self, request, ctx=None):
                return ChatResponse(
                    id="chatcmpl-2",
                    created=1,
                    model=request.model,
                    choices=[ChatChoice(
                        index=0,
                        message=ChatMessage(role="assistant", content="ok"),
                        finish_reason="stop",
                    )],
                    usage=ChatUsage.of(5, 7),
                )

        socket = AsyncMockSocket()
        req = Request(
            uid="chat-usage",
            single=SingleRequest(data=json.dumps({
                "model": "echo",
                "messages": [{"role": "user", "content": "hi"}],
            }).encode()),
        )
        req.meta.operation = "chat"
        socket.inject(req.SerializeToString())
        drive_loop(ChatModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.HasField("metrics")
        assert resp.metrics.HasField("input_tokens")
        assert resp.metrics.input_tokens == 5
        assert resp.metrics.HasField("output_tokens")
        assert resp.metrics.output_tokens == 7

    def test_typed_completion_and_embedding_dispatch(self):
        from lite_server.chat import (
            CompletionAPI,
            CompletionChoice,
            CompletionResponse,
            ChatUsage,
            EmbeddingAPI,
            EmbeddingObject,
            EmbeddingResponse,
            EmbeddingUsage,
        )

        class FullModel(CompletionAPI, EmbeddingAPI, LitAPI):
            async def completion(self, request, ctx=None):
                return CompletionResponse(
                    id="cmpl-1",
                    created=1,
                    model=request.model,
                    choices=[CompletionChoice(
                        index=0, text=request.prompt, finish_reason="stop"
                    )],
                    usage=ChatUsage.of(1, 1),
                )

            async def embeddings(self, request, ctx=None):
                return EmbeddingResponse(
                    model=request.model,
                    data=[EmbeddingObject(index=0, embedding=[1.0])],
                    usage=EmbeddingUsage(prompt_tokens=1, total_tokens=1),
                )

        socket = AsyncMockSocket()
        completion = Request(
            uid="cmpl",
            single=SingleRequest(data=json.dumps({
                "model": "echo", "prompt": "hi",
            }).encode()),
        )
        completion.meta.operation = "completions"
        socket.inject(completion.SerializeToString())

        embedding = Request(
            uid="emb",
            single=SingleRequest(data=json.dumps({
                "model": "echo", "input": ["a"],
            }).encode()),
        )
        embedding.meta.operation = "embeddings"
        socket.inject(embedding.SerializeToString())

        drive_loop(FullModel(), socket)

        bodies = {}
        for raw in socket._msgs:
            resp = Response()
            resp.ParseFromString(raw)
            bodies[resp.uid] = json.loads(resp.single.data)
        assert bodies["cmpl"]["object"] == "text_completion"
        assert bodies["cmpl"]["choices"][0]["text"] == "hi"
        assert bodies["emb"]["object"] == "list"
        assert bodies["emb"]["data"][0]["embedding"] == [1.0]

    def test_sync_model_on_unified_loop(self):
        """Fully-sync models run on the same asyncio loop (fast path)."""

        class SyncModel(LitAPI):
            def predict(self, x):
                return {"result": x["input"] * 3}

        socket = AsyncMockSocket()
        req = Request(uid="req-sync", single=SingleRequest(data=json.dumps({"input": 4}).encode()))
        socket.inject(req.SerializeToString())
        drive_loop(SyncModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert json.loads(resp.single.data) == {"result": 12}
        assert resp.single.status.code == "Ok"

    def test_async_health_check(self):
        class AsyncModel(LitAPI):
            async def predict(self, x):
                raise RuntimeError("should not be called")

        socket = AsyncMockSocket()
        req = Request(uid="health-1", single=SingleRequest(data=b""))
        # Probes are identified by the explicit marker, not the empty body.
        req.meta.headers["x-lite-probe"] = "health-check"
        socket.inject(req.SerializeToString())
        drive_loop(AsyncModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "health-1"
        assert resp.single.data == b"{}"
        assert resp.single.status.code == "Ok"

    def test_async_batch_request(self):
        class AsyncModel(LitAPI):
            async def predict(self, x):
                return {"result": x["input"] + 1}

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-1",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(AsyncModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-1"
        assert len(resp.batch.items) == 2
        assert json.loads(resp.batch.items[0].data) == {"result": 2}
        assert json.loads(resp.batch.items[1].data) == {"result": 3}

    def test_async_batch_item_error_loses_http_status_code(self):
        """A failed batch item must carry the numeric HTTP status code.

        The unary error path encodes the status code into
        ``Status.message`` (common._make_error_response) and the Rust side
        restores it via ``msg.parse::<u16>()`` — the batch failure path
        (dispatch.py) sets ``Status.message`` to the exception text instead,
        so the Rust side falls into the sanitized-500 branch and the
        client's structured 4xx error becomes a generic 500.
        """
        from lite_server.exceptions import HTTPException

        class BatchRejectModel(LitAPI):
            async def predict(self, x):
                raise HTTPException(400, "bad parameter")

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-err",
            batch=BatchRequest(items=[
                BatchItem(uid="ok", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="bad", data=json.dumps({"input": 2}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(BatchRejectModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        failed = next(i for i in resp.batch.items if i.uid == "bad")
        assert failed.status_code == 400, (
            f"failed batch item lost its HTTP status code (got "
            f"status_code={failed.status_code}); Rust side then maps the "
            "non-numeric Status.message to a sanitized 500"
        )
        assert failed.status.message == "400", (
            "failed batch item Status.message must carry the numeric status "
            "code (unary parity); got " + repr(failed.status.message)
        )

    def test_async_error_in_predict(self):
        class BrokenModel(LitAPI):
            async def predict(self, x):
                raise ValueError("boom")

        socket = AsyncMockSocket()
        req = Request(uid="err-1", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())
        drive_loop(BrokenModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "err-1"
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "500"
        body = json.loads(resp.single.data)
        assert body["error"]["type"] == "server_error"
        assert "boom" in body["error"]["message"]

    def test_async_http_exception_carries_response_headers(self):
        """HTTPException headers (e.g. Retry-After) reach the unary error
        response instead of being silently dropped."""
        from lite_server.exceptions import HTTPException

        class RateLimitedModel(LitAPI):
            async def predict(self, x):
                raise HTTPException(
                    503, "slow down", headers={"Retry-After": "5"}
                )

        socket = AsyncMockSocket()
        req = Request(uid="rl-1", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())
        drive_loop(RateLimitedModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "503"
        assert resp.single.headers["Retry-After"] == "5"

    def test_unary_error_carries_ctx_response_headers(self):
        """Ctx.response_headers set by a callback reach the unary error
        response via the run_single _response_headers channel."""
        from lite_server.exceptions import HTTPException

        class HeaderCB(Callback):
            def before_decode_request(self, ctx):
                ctx.response_headers["x-uni"] = "1"

        class FailModel(LitAPI):
            async def predict(self, x):
                raise HTTPException(503, "no")

        model = FailModel()
        model._pipeline = Pipeline.build(model, [HeaderCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="u", single=SingleRequest(data=json.dumps({"input": 1}).encode()),
        ).SerializeToString())
        drive_loop(model, socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.headers["x-uni"] == "1"

    def test_unary_plain_exception_carries_on_error_headers(self):
        """Plain exceptions (RuntimeError etc.) carry headers set by on_error
        callback via ctx.response_headers — not just HTTPException."""
        class OnErrorHeaderCB(Callback):
            def on_error(self, ctx, exc):
                ctx.response_headers["X-On-Error"] = "caught"
                ctx.response_headers["X-Exc-Type"] = type(exc).__name__

        class CrashModel(LitAPI):
            async def predict(self, x):
                return 1 / 0  # ZeroDivisionError, not HTTPException

        model = CrashModel()
        model._pipeline = Pipeline.build(model, [OnErrorHeaderCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="u", single=SingleRequest(data=json.dumps({"input": 1}).encode()),
        ).SerializeToString())
        drive_loop(model, socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "500"
        assert resp.single.headers["X-On-Error"] == "caught"
        assert resp.single.headers["X-Exc-Type"] == "ZeroDivisionError"

    def test_route_plain_exception_carries_on_error_headers(self):
        """Route path end-to-end: run_route threads ctx.response_headers onto
        the exception and the worker's generic except merges them into the
        error response — parity with the unary single path."""
        from lite_server import route

        class OnErrorHeaderCB(Callback):
            def on_error(self, ctx, exc):
                ctx.response_headers["X-On-Error"] = "caught"
                ctx.response_headers["X-Exc-Type"] = type(exc).__name__

        class RouteModel(LitAPI):
            async def predict(self, x):
                return x

            @route.get("/boom")
            def boom(self, ctx):
                raise ValueError("route crash")

        model = RouteModel()
        inference._discover_routes(model)
        model._route_pipeline = Pipeline.for_route([OnErrorHeaderCB()])
        socket = AsyncMockSocket()
        req = Request(uid="u")
        req.meta.route = "/boom"
        req.meta.method = "GET"
        req.route_call.data = b"{}"
        socket.inject(req.SerializeToString())
        drive_loop(model, socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "500"
        assert resp.single.headers["X-On-Error"] == "caught"
        assert resp.single.headers["X-Exc-Type"] == "ValueError"

    def test_unary_invalid_json_returns_400_and_drives_on_error(self):
        """Invalid JSON on the unary path yields a 400 (not 500) and
        drives on_error instead of escaping before the pipeline try."""
        from lite_server.exceptions import HTTPException

        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class EchoModel(LitAPI):
            async def predict(self, x):
                return x

        model = EchoModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="bad", single=SingleRequest(data=b"{not json"),
        ).SerializeToString())
        drive_loop(model, socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "400"
        assert len(seen) == 1
        assert isinstance(seen[0], HTTPException)

    def test_async_stream_with_async_generator(self):
        class AsyncStreamModel(LitAPI):
            async def predict(self, x):
                return x

            async def stream_predict(self, x):
                for i in range(3):
                    await asyncio.sleep(0.001)
                    yield {"token": i, "input": x.get("input")}

        socket = AsyncMockSocket()
        req = Request(
            uid="stream-1",
            stream=StreamRequest(stream_id="s1", open=StreamOpen(data=json.dumps({"input": 42}).encode())),
        )
        socket.inject(req.SerializeToString())
        drive_loop(AsyncStreamModel(), socket)

        # Expect: 3 chunks + 1 done = 4 messages
        assert len(socket._msgs) == 4, f"Expected 4 messages, got {len(socket._msgs)}"
        for i in range(3):
            resp = Response()
            resp.ParseFromString(socket._msgs[i])
            assert resp.stream.stream_id == "s1"
            assert resp.stream.chunk.is_final is False
            data = json.loads(resp.stream.chunk.data)
            assert data["token"] == i
            assert data["input"] == 42
        done_resp = Response()
        done_resp.ParseFromString(socket._msgs[3])
        assert done_resp.stream.HasField("done")

    def test_typed_chat_stream_dispatches_to_chat_api(self):
        from lite_server.chat import (
            ChatAPI,
            ChatChunk,
            ChatChunkChoice,
            ChatDelta,
        )

        class ChatStreamModel(ChatAPI, LitAPI):
            async def chat_stream(self, request, ctx=None):
                assert request.messages[0].content == "hi"
                yield ChatChunk(
                    id="backend",
                    created=1,
                    model=request.model,
                    choices=[ChatChunkChoice(
                        index=0, delta=ChatDelta(content="a")
                    )],
                )
                yield ChatChunk(
                    id="backend",
                    created=1,
                    model=request.model,
                    choices=[ChatChunkChoice(
                        index=0, delta=ChatDelta(content="b"),
                        finish_reason="stop",
                    )],
                )

        socket = AsyncMockSocket()
        req = Request(
            uid="chat-stream",
            stream=StreamRequest(stream_id="cs", open=StreamOpen(data=json.dumps({
                "model": "echo",
                "stream": True,
                "messages": [{"role": "user", "content": "hi"}],
            }).encode())),
        )
        req.stream.open.meta.operation = "chat"
        socket.inject(req.SerializeToString())
        drive_loop(ChatStreamModel(), socket)

        assert len(socket._msgs) == 3, f"Expected 2 chunks + done, got {len(socket._msgs)}"
        contents = []
        for i in range(2):
            resp = Response()
            resp.ParseFromString(socket._msgs[i])
            assert resp.stream.stream_id == "cs"
            data = json.loads(resp.stream.chunk.data)
            assert data["object"] == "chat.completion.chunk"
            contents.append(data["choices"][0]["delta"].get("content"))
        assert contents == ["a", "b"]
        done = Response()
        done.ParseFromString(socket._msgs[2])
        assert done.stream.HasField("done")

    def test_typed_chat_stream_usage_lands_on_done_metrics(self):
        from lite_server.chat import (
            ChatAPI,
            ChatChunk,
            ChatChunkChoice,
            ChatDelta,
            ChatUsage,
        )

        class ChatStreamModel(ChatAPI, LitAPI):
            async def chat_stream(self, request, ctx=None):
                yield ChatChunk(
                    id="backend",
                    created=1,
                    model=request.model,
                    choices=[ChatChunkChoice(
                        index=0, delta=ChatDelta(content="a")
                    )],
                )
                # OpenAI-style usage-only terminal chunk.
                yield ChatChunk(
                    id="backend",
                    created=1,
                    model=request.model,
                    usage=ChatUsage.of(4, 6),
                )

        socket = AsyncMockSocket()
        req = Request(
            uid="chat-stream-usage",
            stream=StreamRequest(stream_id="csu", open=StreamOpen(data=json.dumps({
                "model": "echo",
                "stream": True,
                "messages": [{"role": "user", "content": "hi"}],
            }).encode())),
        )
        req.stream.open.meta.operation = "chat"
        socket.inject(req.SerializeToString())
        drive_loop(ChatStreamModel(), socket)

        assert len(socket._msgs) == 3
        done = Response()
        done.ParseFromString(socket._msgs[2])
        assert done.stream.HasField("done")
        metrics = done.stream.done.metrics
        assert metrics.HasField("input_tokens")
        assert metrics.input_tokens == 4
        assert metrics.HasField("output_tokens")
        assert metrics.output_tokens == 6

    def test_async_stream_with_sync_generator(self):
        class SyncStreamModel(LitAPI):
            def predict(self, x):
                return x

            def stream_predict(self, x):
                for i in range(3):
                    yield {"token": i, "input": x.get("input")}

        socket = AsyncMockSocket()
        req = Request(
            uid="stream-2",
            stream=StreamRequest(stream_id="s2", open=StreamOpen(data=json.dumps({"input": 99}).encode())),
        )
        socket.inject(req.SerializeToString())
        drive_loop(SyncStreamModel(), socket)

        assert len(socket._msgs) == 4, f"Expected 4 messages, got {len(socket._msgs)}"
        for i in range(3):
            resp = Response()
            resp.ParseFromString(socket._msgs[i])
            data = json.loads(resp.stream.chunk.data)
            assert data["token"] == i
            assert data["input"] == 99

    def test_async_stream_fallback_no_stream_predict(self):
        class NoStreamModel(LitAPI):
            async def predict(self, x):
                return {"fallback": True, "input": x.get("input")}

        socket = AsyncMockSocket()
        req = Request(
            uid="stream-3",
            stream=StreamRequest(stream_id="s3", open=StreamOpen(data=json.dumps({"input": 7}).encode())),
        )
        socket.inject(req.SerializeToString())
        drive_loop(NoStreamModel(), socket)

        # Expect: 1 final chunk + 1 done = 2 messages
        assert len(socket._msgs) == 2, f"Expected 2 messages, got {len(socket._msgs)}"
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.stream.stream_id == "s3"
        assert resp.stream.chunk.is_final is True
        data = json.loads(resp.stream.chunk.data)
        assert data["fallback"] is True
        assert data["input"] == 7

    def test_async_stream_error_in_stream_predict(self):
        class BrokenStreamModel(LitAPI):
            async def stream_predict(self, x):
                yield {"token": 0}
                raise ValueError("stream broke")

        socket = AsyncMockSocket()
        req = Request(
            uid="stream-4",
            stream=StreamRequest(stream_id="s4", open=StreamOpen(data=b"{}")),
        )
        socket.inject(req.SerializeToString())
        drive_loop(BrokenStreamModel(), socket)

        # Expect: 1 chunk + 1 error = 2 messages
        assert len(socket._msgs) == 2, f"Expected 2 messages, got {len(socket._msgs)}"
        resp = Response()
        resp.ParseFromString(socket._msgs[1])
        assert resp.stream.stream_id == "s4"
        assert resp.stream.HasField("error")
        assert "stream broke" in resp.stream.error.message

    def test_stream_predict_open_failure_drives_on_error(self):
        """stream_predict failing at open drives on_error; the stream
        error frame is still sent unchanged."""
        from lite_server.exceptions import HTTPException

        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class FailStreamModel(LitAPI):
            def stream_predict(self, x):
                raise HTTPException(400, "stream rejected")

        model = FailStreamModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="sf", stream=StreamRequest(stream_id="sf", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        drive_loop(model, socket)

        assert len(seen) == 1
        assert isinstance(seen[0], HTTPException)
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.stream.HasField("error")
        assert "stream rejected" in resp.stream.error.message

    def test_stream_open_invalid_json_drives_on_error(self):
        """Invalid JSON at stream open drives on_error and sends a stream
        error frame instead of escaping."""
        from lite_server.exceptions import HTTPException

        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class StreamModel(LitAPI):
            async def stream_predict(self, x):
                yield {"t": 1}

        model = StreamModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="so", stream=StreamRequest(stream_id="so", open=StreamOpen(data=b"{bad")),
        ).SerializeToString())
        drive_loop(model, socket)

        assert len(seen) == 1
        assert isinstance(seen[0], HTTPException)
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.stream.HasField("error")

    def test_async_stream_cancel(self):
        class SlowStreamModel(LitAPI):
            async def stream_predict(self, x):
                for i in range(100):
                    await asyncio.sleep(0.01)
                    yield {"token": i}

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="stream-open-5",
            stream=StreamRequest(stream_id="s5", open=StreamOpen(data=b"{}")),
        ).SerializeToString())

        async def delayed_cancel():
            await asyncio.sleep(0.03)
            socket.inject(Request(
                uid="stream-cancel-5",
                stream=StreamRequest(stream_id="s5", cancel=StreamCancel()),
            ).SerializeToString())

        async def runner():
            task = asyncio.create_task(
                inference.run_async_loop(SlowStreamModel(), socket, "test", log)
            )
            asyncio.create_task(delayed_cancel())
            await asyncio.sleep(0.1)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        asyncio.run(runner())
        # Some chunks arrived before cancel; the stream task was cancelled
        assert len(socket._msgs) >= 1

    def test_async_loop_stop_message_exits_cleanly(self):
        """A stop control message breaks the recv loop → loop returns normally.

        The graceful-exit cleanup (cancel pending tasks, close bidi sessions)
        must run — the same path that was only reachable via SIGINT before.
        """

        class EchoAPI(LitAPI):
            def predict(self, x):
                return x

        socket = AsyncMockSocket()
        stop = Request(uid="stop-1")
        stop.stop.SetInParent()
        socket.inject(stop.SerializeToString())

        async def runner():
            # Must return normally — not raise, not need cancellation.
            await inference.run_async_loop(EchoAPI(), socket, "test", log)

        asyncio.run(runner())

    def test_async_concurrent_requests(self):
        class SlowModel(LitAPI):
            def __init__(self):
                super().__init__()
                self.order = []

            async def predict(self, x):
                await asyncio.sleep(0.01)
                self.order.append(x["input"])
                return {"result": x["input"] * 2}

        socket = AsyncMockSocket()
        model = SlowModel()
        socket.inject(Request(uid="c1", single=SingleRequest(data=json.dumps({"input": 1}).encode())).SerializeToString())
        socket.inject(Request(uid="c2", single=SingleRequest(data=json.dumps({"input": 2}).encode())).SerializeToString())
        drive_loop(model, socket)

        assert len(socket._msgs) == 2
        resp_uids = []
        for m in socket._msgs:
            r = Response()
            r.ParseFromString(m)
            resp_uids.append(r.uid)
        assert sorted(resp_uids) == ["c1", "c2"]

    def test_async_protobuf_parse_error(self):
        class AsyncModel(LitAPI):
            async def predict(self, x):
                return x

        socket = AsyncMockSocket()
        socket.inject(b"invalid protobuf bytes")
        drive_loop(AsyncModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "500"
        body = json.loads(resp.single.data)
        assert body["error"]["type"] == "server_error"
        assert "Protobuf parse" in body["error"]["message"]

    def test_async_batch_partial_failure(self):
        class PartialFailModel(LitAPI):
            async def predict(self, x):
                if x["input"] == 2:
                    raise ValueError("item 2 fails")
                return {"result": x["input"] * 2}

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-partial",
            batch=BatchRequest(items=[
                BatchItem(uid="ok", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="fail", data=json.dumps({"input": 2}).encode()),
                BatchItem(uid="ok2", data=json.dumps({"input": 3}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(PartialFailModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-partial"
        assert len(resp.batch.items) == 3
        assert json.loads(resp.batch.items[0].data) == {"result": 2}
        assert resp.batch.items[0].status.code == "Ok"
        assert resp.batch.items[1].status.code == "Error"
        # Failed items carry the numeric status code in Status.message
        # (unary parity); the exception text lives in the structured body.
        assert resp.batch.items[1].status.message == "500"
        assert resp.batch.items[1].status_code == 500
        err_body = json.loads(resp.batch.items[1].data)
        assert "item 2 fails" in err_body["error"]["message"]
        assert err_body["error"]["type"] == "server_error"
        assert json.loads(resp.batch.items[2].data) == {"result": 6}
        assert resp.batch.items[2].status.code == "Ok"


class TestTaskTracking:
    """run_async_loop reaps completed handler tasks via their done callback — not by scanning the whole pending map on every
    received message (O(in-flight) per message, and a completed task used to
    linger until the NEXT message arrived)."""

    def test_track_task_reaps_on_completion(self):
        async def runner():
            pending, active = {}, {}

            async def noop():
                return None

            t = asyncio.create_task(noop())
            inference._track_task(pending, active, "uid-1", t, log)
            assert "uid-1" in pending
            await asyncio.sleep(0.02)  # let the loop run the done callback
            assert pending == {}, "done callback must reap the entry without a new message"
            assert t.exception() is None  # retrieved, not lost

        asyncio.run(runner())

    def test_track_task_retrieves_exception(self, caplog):
        async def runner():
            pending, active = {}, {}

            async def boom():
                raise RuntimeError("kaboom")

            t = asyncio.create_task(boom())
            inference._track_task(pending, active, "uid-err", t, log)
            with caplog.at_level(logging.ERROR):
                await asyncio.sleep(0.02)
            assert pending == {}
            assert any("kaboom" in r.getMessage() and "uid-err" in r.getMessage()
                       for r in caplog.records), \
                "task exception must be retrieved and logged by the done callback"

        asyncio.run(runner())

    def test_track_task_cancelled_does_not_raise(self, caplog):
        async def runner():
            pending, active = {}, {}

            async def wait_forever():
                await asyncio.sleep(60)

            t = asyncio.create_task(wait_forever())
            inference._track_task(pending, active, "uid-cancel", t, log)
            t.cancel()
            with caplog.at_level(logging.ERROR):
                await asyncio.sleep(0.02)
            assert pending == {}
            # t.exception() raises CancelledError on a cancelled task — the
            # callback must skip retrieval, not blow up the loop.
            assert not caplog.records, f"callback errored: {caplog.records}"

        asyncio.run(runner())

    def test_track_task_cleans_stream_alias(self):
        """A uni-stream consume task is aliased in both pending_tasks (keyed
        stream-consume-<sid>) and active_streams (keyed sid); completing it
        must clean both."""
        async def runner():
            pending, active = {}, {}

            async def noop():
                return None

            t = asyncio.create_task(noop())
            active["sid-1"] = t
            inference._track_task(pending, active, "stream-consume-sid-1", t, log)
            await asyncio.sleep(0.02)
            assert pending == {}
            assert active == {}, "stream alias must be reaped with the pending entry"

        asyncio.run(runner())

    def test_loop_reaps_completed_task_without_next_message(self):
        """Integration: with no follow-up message arriving, the completed
        handler task must still disappear from the loop's pending map (old
        per-message scan only reaped on the NEXT received message)."""

        class AsyncModel(LitAPI):
            async def predict(self, x):
                return {"ok": True}

        pending: dict = {}
        socket = AsyncMockSocket()
        req = Request(uid="req-reap", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())

        async def runner():
            task = asyncio.create_task(
                inference.run_async_loop(AsyncModel(), socket, "test", log, _pending=pending)
            )
            try:
                # Wait for the handler response.
                deadline = asyncio.get_running_loop().time() + 5
                while not socket._msgs and asyncio.get_running_loop().time() < deadline:
                    await asyncio.sleep(0.001)
                assert socket._msgs, "no response"
                # Yield to the loop WITHOUT injecting another message: the
                # done callback (not a next-message scan) must reap the task.
                for _ in range(30):
                    if not pending:
                        break
                    await asyncio.sleep(0.001)
                assert pending == {}, "completed task lingered without a follow-up message"
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        asyncio.run(runner())


class TestAsyncLoopEdgeCases:
    def test_async_loop_cancels_pending_on_shutdown(self):
        class SlowModel(LitAPI):
            async def predict(self, x):
                await asyncio.sleep(10)
                return x

        socket = AsyncMockSocket()
        req = Request(uid="slow-1", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())

        async def runner():
            task = asyncio.create_task(
                inference.run_async_loop(SlowModel(), socket, "test", log)
            )
            await asyncio.sleep(0.02)  # let task start but not finish
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        asyncio.run(runner())
        # The slow task was cancelled on shutdown, no response sent
        assert len(socket._msgs) == 0

    def test_shutdown_cleanup_survives_pending_task_exception(self):
        """A pending task whose cancellation surfaces a non-Cancelled error
        (model cleanup raising through the cancel — e.g. a native lib fault,
        which escapes every `except Exception` in the dispatch path) must not
        abort the shutdown sweep: the remaining pending tasks are still
        cancelled and the loop still exits with CancelledError."""

        class CleanupBoom(BaseException):
            pass

        class FragileModel(LitAPI):
            async def predict(self, x):
                try:
                    await asyncio.sleep(10)
                except asyncio.CancelledError:
                    if x.get("input") == 1:
                        raise CleanupBoom("cleanup exploded")
                    raise
                return x

        socket = AsyncMockSocket()
        for i in (1, 2):
            req = Request(
                uid=f"fragile-{i}",
                single=SingleRequest(data=json.dumps({"input": i}).encode()),
            )
            socket.inject(req.SerializeToString())

        async def runner():
            second_cancelled = asyncio.Event()

            class WatchingModel(FragileModel):
                async def predict(self, x):
                    try:
                        return await super().predict(x)
                    except asyncio.CancelledError:
                        if x.get("input") == 2:
                            second_cancelled.set()
                        raise

            pending: dict = {}
            task = asyncio.create_task(
                inference.run_async_loop(WatchingModel(), socket, "test", log, _pending=pending)
            )
            deadline = asyncio.get_running_loop().time() + 5
            while len(pending) < 2 and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.001)
            assert len(pending) == 2, "both handler tasks must be in flight"

            task.cancel()
            # The loop must absorb the task's CleanupBoom and still re-raise
            # its own CancelledError — not propagate the task's exception.
            try:
                await task
            except asyncio.CancelledError:
                pass
            except BaseException as e:
                raise AssertionError(f"shutdown propagated a task exception: {e!r}")
            assert second_cancelled.is_set(), "the second pending task was never cancelled"

        asyncio.run(runner())


# ---------------------------------------------------------------------------
# Batch predict (batch → predict → unbatch)
# ---------------------------------------------------------------------------

class TestBatchPredict:
    def test_batch_predict_full_path(self):
        class BatchModel(LitAPI):
            def batch(self, inputs):
                return {"values": [x["input"] for x in inputs], "batch_size": len(inputs)}

            def predict(self, batched):
                return [{"result": v * 2, "batch_size": batched["batch_size"]} for v in batched["values"]]

            def unbatch(self, output):
                return output

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-1",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(BatchModel(), socket)

        assert len(socket._msgs) == 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-1"
        assert len(resp.batch.items) == 2
        assert json.loads(resp.batch.items[0].data)["result"] == 2
        assert json.loads(resp.batch.items[1].data)["result"] == 4

    def test_batch_predict_ctx_list_aligned_to_items(self):
        """batch/unbatch/predict may declare ctx; in batch mode they receive
        a list[RequestContext] aligned positionally with the batch items,
        end-to-end through the worker loop."""
        seen: dict = {}

        class CtxBatchModel(LitAPI):
            def batch(self, inputs, ctx):
                seen["batch_len"] = len(ctx)
                seen["batch_ctx_requests"] = [c.request for c in ctx]
                return inputs

            def predict(self, batched, ctx):
                seen["predict_len"] = len(ctx)
                # Use ctx (aligned with items) to produce per-item output.
                return [{"result": c.request["input"] * 2} for c in ctx]

            def unbatch(self, output, ctx):
                seen["unbatch_len"] = len(ctx)
                return list(output)

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-ctx",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(CtxBatchModel(), socket)

        # ctx[i] aligns with inputs[i] / item i.
        assert seen["batch_len"] == 2
        assert seen["batch_ctx_requests"] == [{"input": 1}, {"input": 2}]
        assert seen["predict_len"] == 2
        assert seen["unbatch_len"] == 2

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-ctx"
        # Results written back to the correct items (no misalignment).
        assert json.loads(resp.batch.items[0].data)["result"] == 2
        assert json.loads(resp.batch.items[1].data)["result"] == 4

    def test_batch_predict_fallback_no_batch_methods(self):
        class SimpleModel(LitAPI):
            def predict(self, x):
                return {"result": x["input"] + 1}

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-2",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(SimpleModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-2"
        assert len(resp.batch.items) == 2
        assert json.loads(resp.batch.items[0].data)["result"] == 2
        assert json.loads(resp.batch.items[1].data)["result"] == 3

    def test_batch_predict_whole_batch_fails(self):
        class BrokenBatchModel(LitAPI):
            def batch(self, inputs):
                return inputs

            def predict(self, batched):
                raise ValueError("batch predict boom")

            def unbatch(self, output):
                return output

        socket = AsyncMockSocket()
        req = Request(
            uid="batch-3",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(BrokenBatchModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-3"
        assert len(resp.batch.items) == 2
        for item in resp.batch.items:
            assert item.status.code == "Error"
            # Numeric code in Status.message; exception text in the body.
            assert item.status.message == "500"
            assert "batch predict boom" in json.loads(item.data)["error"]["message"]

    def test_whole_batch_predict_failure_drives_on_error_per_item(self):
        """When batched predict fails, every item's on_error must fire."""
        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class BrokenBatchModel(LitAPI):
            def batch(self, inputs):
                return inputs

            def predict(self, batched):
                raise ValueError("batch predict boom")

            def unbatch(self, output):
                return output

        pipe = Pipeline.build(BrokenBatchModel(), [ErrCB()])
        batch = BatchRequest(items=[
            BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
            BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
        ])
        meta = RequestMeta(
            route="/predict", headers=Headers(), client_ip="",
            request_id="b1", timestamp_ns=0,
        )
        resp = asyncio.run(
            inference._handle_batch(pipe, "b1", batch, meta, BrokenBatchModel(), log)
        )
        assert len(seen) == 2  # one on_error per item
        assert all(isinstance(e, ValueError) for e in seen)
        for item in resp.batch.items:
            assert item.status.code == "Error"

    def test_per_item_predict_failure_drives_on_error_only_for_failed(self):
        """In the per-item fallback, a single failed item drives on_error
        exactly once; successful items are unaffected."""
        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(ctx.request)

        class SimpleModel(LitAPI):
            def predict(self, x):
                if x["input"] == 2:
                    raise ValueError("per-item boom")
                return {"result": x["input"]}

        pipe = Pipeline.build(SimpleModel(), [ErrCB()])
        batch = BatchRequest(items=[
            BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
            BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
        ])
        meta = RequestMeta(
            route="/predict", headers=Headers(), client_ip="",
            request_id="b2", timestamp_ns=0,
        )
        resp = asyncio.run(
            inference._handle_batch(pipe, "b2", batch, meta, SimpleModel(), log)
        )
        assert len(seen) == 1
        assert seen[0] == {"input": 2}
        codes = {item.uid: item.status.code for item in resp.batch.items}
        assert codes == {"i1": "Ok", "i2": "Error"}

    def test_batch_error_item_carries_response_headers(self):
        """Ctx.response_headers set by a callback reach the failed item."""
        class HeaderCB(Callback):
            def before_decode_request(self, ctx):
                ctx.response_headers["x-batch"] = "1"

        class BrokenBatchModel(LitAPI):
            def batch(self, inputs):
                return inputs

            def predict(self, batched):
                raise ValueError("boom")

            def unbatch(self, output):
                return output

        pipe = Pipeline.build(BrokenBatchModel(), [HeaderCB()])
        batch = BatchRequest(items=[
            BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
        ])
        meta = RequestMeta(
            route="/predict", headers=Headers(), client_ip="",
            request_id="bh", timestamp_ns=0,
        )
        resp = asyncio.run(
            inference._handle_batch(pipe, "bh", batch, meta, BrokenBatchModel(), log)
        )
        item = resp.batch.items[0]
        assert item.status.code == "Error"
        assert item.headers["x-batch"] == "1"

    def test_batch_invalid_json_item_drives_on_error(self):
        """Invalid JSON in a batch item drives on_error and yields an
        error item instead of crashing the batch."""
        from lite_server.exceptions import HTTPException

        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class EchoModel(LitAPI):
            def predict(self, x):
                return x

        pipe = Pipeline.build(EchoModel(), [ErrCB()])
        batch = BatchRequest(items=[BatchItem(uid="i1", data=b"{not json")])
        meta = RequestMeta(
            route="/predict", headers=Headers(), client_ip="",
            request_id="bj", timestamp_ns=0,
        )
        resp = asyncio.run(
            inference._handle_batch(pipe, "bj", batch, meta, EchoModel(), log)
        )
        item = resp.batch.items[0]
        assert item.status.code == "Error"
        assert len(seen) == 1
        assert isinstance(seen[0], HTTPException)

    def test_batch_str_and_bytes_bodies_pass_through_verbatim(self):
        """Parity: batch items serialize like Pipeline.finalize — str/bytes
        bodies go out verbatim; JSON quoting is only for structured data."""
        class RawModel(LitAPI):
            def predict(self, x):
                if x.get("as_bytes"):
                    return b"\x00\x01raw bytes"
                return "hello world"

        pipe = Pipeline.build(RawModel(), [])
        batch = BatchRequest(items=[
            BatchItem(uid="i1", data=json.dumps({"as_bytes": False}).encode()),
            BatchItem(uid="i2", data=json.dumps({"as_bytes": True}).encode()),
        ])
        meta = RequestMeta(
            route="/predict", headers=Headers(), client_ip="",
            request_id="bp", timestamp_ns=0,
        )
        resp = asyncio.run(
            inference._handle_batch(pipe, "bp", batch, meta, RawModel(), log)
        )
        data_by_uid = {item.uid: item.data for item in resp.batch.items}
        assert data_by_uid["i1"] == b"hello world", (
            "str body must pass through verbatim, not JSON-quoted"
        )
        assert data_by_uid["i2"] == b"\x00\x01raw bytes", (
            "bytes body must pass through verbatim"
        )

    def test_batch_items_with_distinct_sequence_meta_get_their_own_ctx(self):
        """Each batch item carrying its own wire meta gets a ctx built from
        that meta — one item's sequence data never leaks into a batchmate's
        view; an item without meta falls back to the outer batch meta; the
        item uid always wins as the ctx request id (Rust handle_batch
        parity), so no two items share the outer request id."""
        class MetaEchoModel(LitAPI):
            def predict(self, x, ctx=None):
                return {
                    "request_id": ctx.meta.request_id,
                    "sequence_id": ctx.meta.sequence_id,
                    "sequence_start": ctx.meta.sequence_start,
                    "sequence_end": ctx.meta.sequence_end,
                }

        pipe = Pipeline.build(MetaEchoModel(), [])
        outer = ProtoRequestMeta(
            route="/predict", request_id="outer", sequence_id="outer-seq",
        )
        batch = BatchRequest(items=[
            BatchItem(
                uid="i1",
                data=json.dumps({"input": 1}).encode(),
                meta=ProtoRequestMeta(
                    route="/predict", request_id="logical-1",
                    sequence_id="seq-i1", sequence_start=True,
                ),
            ),
            # Item meta present but carrying only an end marker: the absent
            # fields stay None even though the outer meta names a sequence.
            BatchItem(
                uid="i2",
                data=json.dumps({"input": 2}).encode(),
                meta=ProtoRequestMeta(
                    route="/predict", request_id="logical-2", sequence_end=True,
                ),
            ),
            # No item meta at all: the outer batch meta applies, except the
            # request id — the uid wins here too.
            BatchItem(uid="i3", data=json.dumps({"input": 3}).encode()),
        ])
        meta = inference._meta_from_proto(outer)
        resp = asyncio.run(
            inference._handle_batch(pipe, "bm", batch, meta, MetaEchoModel(), log)
        )
        bodies = {item.uid: json.loads(item.data) for item in resp.batch.items}
        # The wire metas name logical requests ("logical-1"/"logical-2") and
        # the outer id ("outer") is shared by every meta-less item — the item
        # uid must win for ctx attribution on every item.
        assert bodies["i1"]["request_id"] == "i1", "item uid wins over its own meta"
        assert bodies["i1"]["sequence_id"] == "seq-i1"
        assert bodies["i1"]["sequence_start"] is True
        assert bodies["i1"]["sequence_end"] is None
        assert bodies["i2"] == {
            "request_id": "i2", "sequence_id": None,
            "sequence_start": None, "sequence_end": True,
        }
        assert bodies["i3"] == {
            "request_id": "i3", "sequence_id": "outer-seq",
            "sequence_start": None, "sequence_end": None,
        }
        assert len({b["request_id"] for b in bodies.values()}) == 3, (
            "every item ctx must carry its own uid as the request id"
        )

    def test_batch_item_meta_without_sequence_fields_stays_unsequenced(self):
        """An item meta that merely exists must not inherit the outer
        sequence: presence of item meta switches the ctx to the item's own
        view, and its absent sequence fields decode as None."""

        class SeqEchoModel(LitAPI):
            def predict(self, x, ctx=None):
                return {"sequence_id": ctx.meta.sequence_id}

        pipe = Pipeline.build(SeqEchoModel(), [])
        batch = BatchRequest(items=[
            BatchItem(
                uid="i1",
                data=json.dumps({"input": 1}).encode(),
                meta=ProtoRequestMeta(route="/predict", request_id="r1"),
            ),
        ])
        meta = inference._meta_from_proto(
            ProtoRequestMeta(
                route="/predict", request_id="outer", sequence_id="outer-seq",
            )
        )
        resp = asyncio.run(
            inference._handle_batch(pipe, "bs", batch, meta, SeqEchoModel(), log)
        )
        body = json.loads(resp.batch.items[0].data)
        assert body["sequence_id"] is None, (
            "the item's own meta wins; the outer sequence must not leak in"
        )

    def test_async_batch_predict_full_path(self):
        class AsyncBatchModel(LitAPI):
            async def batch(self, inputs):
                return {"values": [x["input"] for x in inputs], "batch_size": len(inputs)}

            async def predict(self, batched):
                return [{"result": v * 2, "batch_size": batched["batch_size"]} for v in batched["values"]]

            async def unbatch(self, output):
                return output

        socket = AsyncMockSocket()
        req = Request(
            uid="async-batch-1",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 3}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(AsyncBatchModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "async-batch-1"
        assert len(resp.batch.items) == 2
        assert json.loads(resp.batch.items[0].data)["result"] == 2
        assert json.loads(resp.batch.items[1].data)["result"] == 6

    def test_async_batch_predict_fallback_concurrent(self):
        class AsyncSimpleModel(LitAPI):
            async def predict(self, x):
                await asyncio.sleep(0.01)
                return {"result": x["input"] + 1}

        socket = AsyncMockSocket()
        req = Request(
            uid="async-batch-2",
            batch=BatchRequest(items=[
                BatchItem(uid="i1", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="i2", data=json.dumps({"input": 2}).encode()),
                BatchItem(uid="i3", data=json.dumps({"input": 3}).encode()),
            ]),
        )
        socket.inject(req.SerializeToString())
        drive_loop(AsyncSimpleModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "async-batch-2"
        assert len(resp.batch.items) == 3
        for i, item in enumerate(resp.batch.items):
            assert json.loads(item.data)["result"] == i + 2

    def test_batch_per_item_status_code_and_headers(self):
        """Each batch item must carry its own status_code, media_type,
        and headers.  BatchResponse.headers must be empty (no cross-item
        leakage, no _sc/_mt internal keys)."""
        from lite_server.response import Response as LiteResponse

        class BatchModel(LitAPI):
            def batch(self, inputs):
                return inputs

            def predict(self, batched):
                return batched

            def unbatch(self, output):
                return output

            def encode_response(self, output):
                uid = output.get("uid")
                if uid == "i1":
                    # early 400 + custom header
                    return LiteResponse(
                        content={"error": "bad"}, status_code=400,
                        headers={"X-Item": "1"},
                    )
                if uid == "i2":
                    # non-JSON media type
                    return LiteResponse(
                        content="<p>ok</p>", media_type="text/html",
                    )
                if uid == "i3":
                    # custom headers via Response
                    return LiteResponse(
                        content={"result": "z"}, headers={"X-Custom": "v3"},
                    )
                return output

        socket = AsyncMockSocket()
        items = [
            BatchItem(uid="i1", data=json.dumps({"uid": "i1", "value": "x"}).encode()),
            BatchItem(uid="i2", data=json.dumps({"uid": "i2", "value": "y"}).encode()),
            BatchItem(uid="i3", data=json.dumps({"uid": "i3", "value": "z"}).encode()),
        ]
        req = Request(uid="batch-hdr", batch=BatchRequest(items=items))
        socket.inject(req.SerializeToString())
        drive_loop(BatchModel(), socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "batch-hdr"
        assert len(resp.batch.items) == 3

        # Item 1 (uid=i1): early 400, custom header
        i1 = resp.batch.items[0]
        assert i1.uid == "i1"
        assert i1.status_code == 400
        assert json.loads(i1.data) == {"error": "bad"}
        assert dict(i1.headers) == {"X-Item": "1"}

        # Item 2 (uid=i2): text/html media type — str body verbatim
        # (parity with Pipeline.finalize; was JSON-quoted before 0.7.8)
        i2 = resp.batch.items[1]
        assert i2.uid == "i2"
        assert i2.status_code == 0  # not set → default
        assert i2.media_type == "text/html"
        assert i2.data == b'<p>ok</p>'

        # Item 3 (uid=i3): custom headers via Response
        i3 = resp.batch.items[2]
        assert i3.uid == "i3"
        assert dict(i3.headers) == {"X-Custom": "v3"}

        # Batch-level headers must be empty (no cross-contamination)
        assert dict(resp.batch.headers) == {}, (
            f"batch-level headers must be empty, got {dict(resp.batch.headers)}"
        )

    def test_single_before_decode_request_hook(self):
        class InjectCB(Callback):
            def before_decode_request(self, ctx):
                ctx.request["injected"] = True
                return ctx.request

        class ModelWithHook(LitAPI):
            def decode_request(self, request):
                assert request.get("injected") is True
                return {"decoded": request}

            def predict(self, x):
                return {"has_injected": x["decoded"].get("injected", False)}

        model = ModelWithHook()
        model._pipeline = Pipeline.build(model, [InjectCB()])
        socket = AsyncMockSocket()
        req = Request(uid="hook-1", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())
        drive_loop(model, socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "hook-1"
        assert json.loads(resp.single.data)["has_injected"] is True

    def test_async_single_before_decode_request_hook(self):
        class AsyncInjectCB(Callback):
            async def before_decode_request(self, ctx):
                ctx.request["async_injected"] = True
                return ctx.request

        class AsyncModelWithHook(LitAPI):
            async def decode_request(self, request):
                assert request.get("async_injected") is True
                return {"decoded": request}

            async def predict(self, x):
                return {"has_injected": x["decoded"].get("async_injected", False)}

        model = AsyncModelWithHook()
        model._pipeline = Pipeline.build(model, [AsyncInjectCB()])
        socket = AsyncMockSocket()
        req = Request(uid="async-hook-1", single=SingleRequest(data=json.dumps({"input": 1}).encode()))
        socket.inject(req.SerializeToString())
        drive_loop(model, socket)

        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.uid == "async-hook-1"
        assert json.loads(resp.single.data)["has_injected"] is True


# ---------------------------------------------------------------------------
# Continuous batching loop
# ---------------------------------------------------------------------------

class TestCBLoop:
    def test_cb_loop_handles_single_request(self):
        """A standard SingleRequest should be processed through the CB pipeline."""

        class EchoCBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input):
                pass  # side-effect only

            def step(self, active_sequences):
                # Echo the input for each active sequence
                return [f"cb_echo: {s.input}" for s in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True  # one and done

            def encode_response(self, output):
                return {"output": output}

        socket = SyncMockSocket()
        req = Request()
        req.uid = "req-001"
        req.single.data = json.dumps({"input": "hello"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(EchoCBModel(), socket)

        response = wait_for_response(socket, "req-001")
        data = json.loads(response.single.data)
        # CB encode_response receives accumulated token list
        assert data == {"output": ["cb_echo: hello"]}, f"Unexpected output: {data}"

    def test_cb_loop_stop_message_exits_cleanly(self):
        """A stop control message breaks the CB recv loop → run() returns."""

        class EchoCBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return ["done"]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return {"output": output}

        socket = SyncMockSocket()
        stop = Request(uid="stop-1")
        stop.stop.SetInParent()
        socket.inject(stop.SerializeToString())
        t = start_cb_loop(EchoCBModel(), socket)

        t.join(timeout=5)
        assert not t.is_alive(), "CB loop did not exit on stop message"

    def test_cb_loop_single_request_with_multiple_sequences(self):
        """Multiple concurrent SingleRequests should batch in CB pipeline."""

        class MultiCBModel(LitAPI):
            def decode_request(self, req):
                return req.get("text", "")

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return [f"token({s.input})" for s in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True  # one step then done

            def encode_response(self, output):
                return {"result": output}

        socket = SyncMockSocket()
        for i, uid in enumerate(["req-a", "req-b"]):
            req = Request()
            req.uid = uid
            req.single.data = json.dumps({"text": f"msg-{i}"}).encode()
            socket.inject(req.SerializeToString())
        start_cb_loop(MultiCBModel(), socket)

        responses = {}
        deadline = time.time() + 5
        while time.time() < deadline and len(responses) < 2:
            for msg in list(socket._msgs):
                resp = Response()
                resp.ParseFromString(msg)
                if resp.uid in ("req-a", "req-b") and resp.uid not in responses:
                    responses[resp.uid] = json.loads(resp.single.data)
            time.sleep(0.01)

        assert len(responses) == 2, f"Expected 2 responses, got {len(responses)}"
        assert responses["req-a"] == {"result": ["token(msg-0)"]}
        assert responses["req-b"] == {"result": ["token(msg-1)"]}

    def test_cb_loop_with_async_prefill_and_step(self):
        """Async prefill/step/has_finished are driven on the CB event loop."""

        class AsyncCBModel(LitAPI):
            def __init__(self):
                super().__init__()
                self._states = {}

            async def decode_request(self, req):
                return req

            async def prefill(self, uid, decoded_input):
                self._states[uid] = {"tokens": [decoded_input["start"]]}

            async def step(self, active_sequences):
                return [{"token": s.input["start"] + len(s.output)} for s in active_sequences]

            async def has_finished(self, uid, token, generated_sequence):
                return len(generated_sequence) >= 2

            async def encode_response(self, output):
                return {"tokens": output}

        model = AsyncCBModel()
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-async-1"
        req.single.data = json.dumps({"start": 10}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-async-1")
        data = json.loads(response.single.data)
        assert data == {"tokens": [{"token": 10}, {"token": 11}]}
        assert model._states == {"cb-async-1": {"tokens": [10]}}

    def test_cb_loop_runs_callback_hooks(self):
        """CB mode gets the same hook coverage as every other mode (0.7.0)."""
        calls = []

        class CBTracker(Callback):
            def before_decode_request(self, ctx):
                calls.append("before_decode_request")

            def after_decode_request(self, ctx):
                calls.append("after_decode_request")

            def after_predict(self, ctx):
                calls.append("after_predict")

            def after_encode_response(self, ctx):
                calls.append("after_encode_response")

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return [f"tok:{s.input}" for s in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return {"out": output}

        model = CBModel()
        model._pipeline = Pipeline.build(model, [CBTracker()])
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-hooks"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-hooks")
        assert json.loads(response.single.data) == {"out": ["tok:x"]}
        assert calls == ["before_decode_request", "after_decode_request", "after_predict", "after_encode_response"]

    def test_cb_loop_early_return_skips_prefill(self):
        """Early return from a hook responds immediately — no prefill/step."""

        class CacheCB(Callback):
            def before_decode_request(self, ctx):
                ctx.respond({"cached": True})

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                raise AssertionError("prefill must not run on early return")

            def step(self, active_sequences):
                raise AssertionError("step must not run on early return")

            def has_finished(self, uid, token, generated_sequence):
                return True

        model = CBModel()
        model._pipeline = Pipeline.build(model, [CacheCB()])
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-early"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-early")
        assert json.loads(response.single.data) == {"cached": True}
        assert response.single.status.code == "Ok"

    def test_cb_loop_hook_rejection_returns_structured_error(self):
        """HTTPException from a CB-path hook maps to a structured error."""
        from lite_server.exceptions import BadRequestError

        class RejectCB(Callback):
            def before_decode_request(self, ctx):
                raise BadRequestError("cb rejected")

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return []

            def has_finished(self, uid, token, generated_sequence):
                return True

        model = CBModel()
        model._pipeline = Pipeline.build(model, [RejectCB()])
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-reject"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-reject")
        assert response.single.status.code == "Error"
        assert response.single.status.message == "400"
        body = json.loads(response.single.data)
        assert "cb rejected" in body["error"]["message"]

    def test_cb_error_carries_response_headers(self):
        """Ctx.response_headers set on the CB path reach the error response."""
        from lite_server.exceptions import BadRequestError

        class HeaderCB(Callback):
            def before_decode_request(self, ctx):
                ctx.response_headers["x-cb"] = "yes"
                raise BadRequestError("cb rejected")

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return []

            def has_finished(self, uid, token, generated_sequence):
                return True

        model = CBModel()
        model._pipeline = Pipeline.build(model, [HeaderCB()])
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-hdr"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-hdr")
        assert response.single.status.code == "Error"
        assert response.single.headers["x-cb"] == "yes"

    def test_cb_has_finished_failure_does_not_kill_step_thread(self):
        """has_finished raising must not escape and kill the step thread —
        the offending sequence gets an error response (and on_error) instead of
        hanging every subsequent CB request."""
        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return ["tok" for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                raise RuntimeError("has_finished broke")

            def encode_response(self, output):
                return {"out": output}

        model = CBModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-hf"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-hf")
        assert response.single.status.code == "Error"
        assert "has_finished" in json.loads(response.single.data)["error"]["message"]
        assert len(seen) == 1
        assert isinstance(seen[0], RuntimeError)

    def test_cb_add_invalid_json_returns_400_and_drives_on_error(self):
        """Invalid JSON on a CB add yields a 400 error frame and drives
        on_error instead of crashing the add handler."""
        from lite_server.exceptions import HTTPException

        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return []

            def has_finished(self, uid, token, generated_sequence):
                return True

        model = CBModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-bad"
        req.single.data = b"{not json"
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-bad")
        assert response.single.status.code == "Error"
        assert response.single.status.message == "400"
        assert len(seen) == 1
        assert isinstance(seen[0], HTTPException)

    def test_step_loop_never_sleeps_while_holding_lock(self, monkeypatch):
        """Regression: the step loop's 1ms idle tick must run OUTSIDE the
        dispatch lock — a lock-held nap made every add wait out the step
        thread's sleep cycle (threading.Lock is not fair, so the main
        thread could miss several cycles per message)."""
        from lite_server.worker import cb_loop as cb_module

        class IdleCBModel(LitAPI):
            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return []

            def has_finished(self, uid, token, generated_sequence):
                return True

        cb = cb_module.CBLoop(IdleCBModel(), SyncMockSocket(), log)
        held = []
        real_sleep = time.sleep

        def spy_sleep(dt):
            held.append(cb.lock.locked())
            real_sleep(dt)

        # NOTE: patches the shared time module's sleep (cb_loop references it
        # as time.sleep); the spy delegates to the real sleep so timing is
        # unchanged. xdist isolates tests per process.
        monkeypatch.setattr("lite_server.worker.cb_loop.time.sleep", spy_sleep)
        t = threading.Thread(target=cb._step_loop, daemon=True)
        t.start()
        deadline = time.time() + 2
        while len(held) < 10 and time.time() < deadline:
            time.sleep(0.001)

        assert held, "step loop never called time.sleep"
        assert not any(held), "time.sleep called while holding the CB dispatch lock"


# ---------------------------------------------------------------------------
# CB ctx injection (0.7.0 context unification)
# ---------------------------------------------------------------------------


class TestCBCtxInjection:
    """prefill / has_finished support ctx injection; step receives CBSequence."""

    def test_cb_prefill_ctx_injection(self):
        captured_ctx = []
        captured_state = []

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input, ctx):
                captured_ctx.append(ctx)
                ctx.state["prefill_seen"] = True

            def step(self, active_sequences):
                captured_state.append(active_sequences[0].state.get("prefill_seen"))
                return [f"ok({s.input})" for s in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return {"out": output}

        model = CBModel()
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-ctx-1"
        req.single.data = json.dumps({"input": "hello"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-ctx-1")
        assert len(captured_ctx) == 1
        assert captured_ctx[0].meta is not None
        assert captured_state == [True]

    def test_cb_has_finished_ctx_injection(self):
        captured = []

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return [f"t({s.input})" for s in active_sequences]

            def has_finished(self, uid, token, generated_sequence, ctx):
                captured.append((uid, ctx.meta.request_id))
                return True

            def encode_response(self, output):
                return {"out": output}

        model = CBModel()
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-hf-1"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-hf-1")
        assert len(captured) == 1
        assert captured[0][0] == "cb-hf-1"

    def test_cb_step_receives_cbsequence(self):
        """step() elements are CBSequence objects with attribute access,
        NOT dicts — fixes the docstring/impl mismatch."""
        captured_type = []
        captured_attrs = []

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                s = active_sequences[0]
                captured_type.append(type(s).__name__)
                captured_attrs.append(
                    (hasattr(s, "uid"), hasattr(s, "input"),
                     hasattr(s, "output"), hasattr(s, "state"),
                     hasattr(s, "meta"), hasattr(s, "ctx"))
                )
                return [f"r({s.input['val']})"]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return {"out": output}

        model = CBModel()
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-seq-1"
        req.single.data = json.dumps({"val": 42}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-seq-1")
        assert captured_type == ["CBSequence"]
        assert captured_attrs == [(True, True, True, True, True, True)]

    def test_cb_methods_run_without_pipeline_executor(self):
        """CB prefill/step/has_finished run inline on the cb_loop (executor=None)
        — never on the Pipeline's ThreadPoolExecutor.  This is the concurrency
        model invariant: step and prefill must never run concurrently with
        each other or with model state access."""

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input):
                pass

            def step(self, active_sequences):
                return ["tok" for _ in active_sequences]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return output

        model = CBModel()
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-exec-1"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-exec-1")
        assert response.single.status.code == "Ok"

    def test_cb_sequence_state_is_ctx_state(self):
        """CBSequence.state is the same dict as ctx.state — mutations
        made in prefill (via ctx) are visible in step (via seq.state)."""
        step_seen = []

        class CBModel(LitAPI):
            def decode_request(self, req):
                return req.get("input", "")

            def prefill(self, uid, decoded_input, ctx):
                ctx.state["marker"] = f"set-by-{uid}"

            def step(self, active_sequences):
                step_seen.append(active_sequences[0].state["marker"])
                return ["ok"]

            def has_finished(self, uid, token, generated_sequence):
                return True

            def encode_response(self, output):
                return output

        model = CBModel()
        socket = SyncMockSocket()
        req = Request()
        req.uid = "cb-state-1"
        req.single.data = json.dumps({"input": "x"}).encode()
        socket.inject(req.SerializeToString())
        start_cb_loop(model, socket)

        response = wait_for_response(socket, "cb-state-1")
        assert step_seen == ["set-by-cb-state-1"]


class TestTeardownHelper:
    def test_teardown_called_and_exceptions_caught(self):
        from lite_server.worker.inference import _run_teardown

        called = []
        errors = []

        class Model(LitAPI):
            def teardown(self):
                called.append(True)
                raise RuntimeError("teardown boom")

        test_log = logging.getLogger("test_teardown")
        original_error = test_log.error

        def capture_error(msg, *args):
            errors.append(msg % args)

        test_log.error = capture_error
        try:
            _run_teardown(Model(), test_log)
        finally:
            test_log.error = original_error

        assert called == [True]
        assert any("teardown boom" in e for e in errors)

    def test_teardown_skipped_when_missing(self):
        from lite_server.worker.inference import _run_teardown

        test_log = logging.getLogger("test_teardown_none")
        # Base-class teardown is a no-op — must not raise
        _run_teardown(LitAPI(), test_log)

    def test_callback_before_teardown_fires(self):
        from lite_server.worker.inference import _run_teardown

        calls = []

        class TeardownCB(Callback):
            def before_teardown(self, lit_api):
                calls.append("before_teardown")

        model = LitAPI()
        model._pipeline = Pipeline.build(model, [TeardownCB()])
        _run_teardown(model, log)
        assert calls == ["before_teardown"]

    def test_callback_after_teardown_fires_on_success(self):
        from lite_server.worker.inference import _run_teardown

        calls = []

        class TeardownCB(Callback):
            def before_teardown(self, lit_api):
                calls.append("before_teardown")

            def after_teardown(self, lit_api):
                calls.append("after_teardown")

        model = LitAPI()
        model._pipeline = Pipeline.build(model, [TeardownCB()])
        _run_teardown(model, log)
        assert calls == ["before_teardown", "after_teardown"]

    def test_callback_after_teardown_skipped_on_teardown_error(self):
        from lite_server.worker.inference import _run_teardown

        calls = []

        class Model(LitAPI):
            def teardown(self):
                raise RuntimeError("boom")

        class TeardownCB(Callback):
            def after_teardown(self, lit_api):
                calls.append("after_teardown")

        model = Model()
        model._pipeline = Pipeline.build(model, [TeardownCB()])
        test_log = logging.getLogger("test_teardown_after_error")
        _run_teardown(model, test_log)
        assert calls == []  # after_teardown mirrors after_setup: success only


# ---------------------------------------------------------------------------
# Streaming metrics
# ---------------------------------------------------------------------------

class TestAsyncStreamingMetrics:
    def test_streaming_metrics_accumulate_until_done(self):
        class MetricStreamModel(LitAPI):
            async def stream_predict(self, x):
                for i in range(3):
                    self.report_metric(self.token_counter, 1.0)
                    yield {"token": i}

        model = MetricStreamModel()
        model.token_counter = model.register_metric("tokens", "counter")

        socket = AsyncMockSocket()
        req = Request(
            uid="stream-m1",
            stream=StreamRequest(stream_id="sm1", open=StreamOpen(data=b"{}")),
        )
        socket.inject(req.SerializeToString())
        drive_loop(model, socket)

        # 3 chunks + 1 done
        assert len(socket._msgs) == 4
        done_resp = Response()
        done_resp.ParseFromString(socket._msgs[3])
        assert done_resp.stream.HasField("done")
        assert done_resp.stream.done.metrics is not None
        assert len(done_resp.stream.done.metrics.counters) == 3
        assert sum(c.value for c in done_resp.stream.done.metrics.counters) == 3.0

    def test_flush_metrics_clears_buffer(self):
        api = LitAPI()
        g = api.register_metric("x", "gauge")
        api.report_metric(g, 10.0)
        api.report_metric(g, 20.0)

        assert len(api._metric_values) == 2

        m = api.flush_metrics()
        assert m is not None
        assert len(m.gauges) == 2
        assert api._metric_values == []

        # Second flush returns None
        assert api.flush_metrics() is None

    def test_streaming_metrics_cleared_after_done(self):
        class MetricStreamModel(LitAPI):
            async def stream_predict(self, x):
                self.report_metric(self.counter_id, 1.0)
                yield {"token": 0}

        model = MetricStreamModel()
        model.counter_id = model.register_metric("cnt", "counter")

        socket = AsyncMockSocket()
        req = Request(
            uid="stream-m2",
            stream=StreamRequest(stream_id="sm2", open=StreamOpen(data=b"{}")),
        )
        socket.inject(req.SerializeToString())
        drive_loop(model, socket)

        # Buffer should be cleared after stream_done
        assert model._metric_values == []


# ---------------------------------------------------------------------------
# Unary / route / typed error exits drain the metric buffer
# ---------------------------------------------------------------------------

class TestUnaryErrorMetricDrain:
    """Error responses built at the dispatch boundary carry no metrics
    carrier, so a failed request must still drain the shared per-worker
    metric buffer: values reported before the failure cannot pile up
    unboundedly across consecutive failures, and must not leak into the
    next successful response."""

    @staticmethod
    async def _dispatch(model, request, socket):
        await inference._handle_request_async(model, request, socket, log)

    @pytest.mark.asyncio
    async def test_failed_single_requests_do_not_grow_metric_buffer(self):
        class FailingMetricModel(LitAPI):
            def predict(self, x):
                self.report_metric(self.gauge_id, 1.0)
                raise RuntimeError("boom")

        model = FailingMetricModel()
        model.gauge_id = model.register_metric("g", "gauge")
        socket = AsyncMockSocket()

        for i in range(3):
            await self._dispatch(
                model,
                Request(
                    uid=f"fail-{i}",
                    single=SingleRequest(data=json.dumps({"input": i}).encode()),
                ),
                socket,
            )

        assert model._metric_values == []
        assert len(socket._msgs) == 3
        for msg in socket._msgs:
            resp = Response()
            resp.ParseFromString(msg)
            assert resp.single.status.code == "Error"

    @pytest.mark.asyncio
    async def test_failed_single_metrics_do_not_leak_into_next_success(self):
        class FlakyModel(LitAPI):
            def predict(self, x):
                if x.get("fail"):
                    self.report_metric(self.gauge_id, 1.0)
                    raise RuntimeError("boom")
                self.report_metric(self.gauge_id, 2.0)
                return x

        model = FlakyModel()
        model.gauge_id = model.register_metric("g", "gauge")
        socket = AsyncMockSocket()
        await self._dispatch(
            model,
            Request(uid="bad",
                    single=SingleRequest(data=json.dumps({"fail": True}).encode())),
            socket,
        )
        await self._dispatch(
            model,
            Request(uid="ok",
                    single=SingleRequest(data=json.dumps({"input": 1}).encode())),
            socket,
        )

        assert model._metric_values == []
        ok = Response()
        ok.ParseFromString(socket._msgs[1])
        assert ok.single.status.code == "Ok"
        assert ok.HasField("metrics")
        assert len(ok.metrics.gauges) == 1
        assert ok.metrics.gauges[0].value == 2.0

    @pytest.mark.asyncio
    async def test_failed_route_call_drains_metric_buffer(self):
        from lite_server import route

        class RouteModel(LitAPI):
            def predict(self, x):
                return x

            @route.get("/boom")
            def boom(self, ctx):
                self.report_metric(self.gauge_id, 1.0)
                raise RuntimeError("route boom")

        model = RouteModel()
        model.gauge_id = model.register_metric("g", "gauge")
        inference._discover_routes(model)
        model._route_pipeline = Pipeline.for_route([])

        request = Request(uid="r1")
        request.meta.route = "/boom"
        request.meta.method = "GET"
        request.route_call.data = b"{}"
        socket = AsyncMockSocket()
        await self._dispatch(model, request, socket)

        assert model._metric_values == []
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"

    @pytest.mark.asyncio
    async def test_failed_typed_chat_request_drains_metric_buffer(self):
        class ChatModel(LitAPI):
            async def chat(self, request, ctx):
                self.report_metric(self.gauge_id, 1.0)
                raise RuntimeError("chat boom")

        model = ChatModel()
        model.gauge_id = model.register_metric("g", "gauge")
        request = Request(
            uid="c1",
            single=SingleRequest(data=json.dumps({
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}],
            }).encode()),
        )
        request.meta.operation = "chat"
        socket = AsyncMockSocket()
        await self._dispatch(model, request, socket)

        assert model._metric_values == []
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"

    @pytest.mark.asyncio
    async def test_custom_on_error_response_still_carries_metrics(self):
        """No regression: when on_error returns a Response, run_single takes
        the finalize path — reported values still ride the response and the
        buffer is cleared."""

        class RecoverCB(Callback):
            def on_error(self, ctx, exc):
                return LiteResponse(content={"recovered": True})

        class FailingMetricModel(LitAPI):
            def predict(self, x):
                self.report_metric(self.gauge_id, 1.0)
                raise RuntimeError("boom")

        model = FailingMetricModel()
        model.gauge_id = model.register_metric("g", "gauge")
        model._pipeline = Pipeline.build(model, [RecoverCB()])
        socket = AsyncMockSocket()
        await self._dispatch(
            model,
            Request(uid="m1",
                    single=SingleRequest(data=json.dumps({"input": 1}).encode())),
            socket,
        )

        assert model._metric_values == []
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Ok"
        assert resp.HasField("metrics")
        assert len(resp.metrics.gauges) == 1
        assert resp.metrics.gauges[0].value == 1.0


# ---------------------------------------------------------------------------
# Request/stream metric scope isolation
# ---------------------------------------------------------------------------

class TestMetricScopeIsolation:
    """Usage/custom-metric buffers are request-scoped, not a per-worker
    channel: concurrent requests must never drain each other's reports."""

    @pytest.mark.asyncio
    async def test_concurrent_unary_requests_keep_token_usage_isolated(self):
        """Two overlapping unary requests report distinct output tokens while
        both are in flight; each response must carry only its own counts."""

        class ConcurrentUsageModel(LitAPI):
            def __init__(self):
                super().__init__()
                self._arrived = 0
                self._both_reported = asyncio.Event()

            async def predict(self, x):
                n = int(x["n"])
                self.report_token_usage(input_tokens=n * 10, output_tokens=n)
                self._arrived += 1
                if self._arrived == 2:
                    self._both_reported.set()
                # Hold both requests in flight after reporting. A shared
                # per-worker buffer is drained by whichever response is
                # finalized first, so the other one would see it empty.
                await self._both_reported.wait()
                return {"n": n}

        model = ConcurrentUsageModel()
        socket = AsyncMockSocket()
        requests = [
            Request(uid="iso-a",
                    single=SingleRequest(data=json.dumps({"n": 3}).encode())),
            Request(uid="iso-b",
                    single=SingleRequest(data=json.dumps({"n": 7}).encode())),
        ]
        await asyncio.gather(
            *(inference._handle_request_async(model, req, socket, log)
              for req in requests)
        )

        responses = {}
        for raw in socket._msgs:
            resp = Response()
            resp.ParseFromString(raw)
            responses[resp.uid] = resp.metrics

        a = responses["iso-a"]
        b = responses["iso-b"]
        assert a.HasField("input_tokens") and a.input_tokens == 30
        assert a.HasField("output_tokens") and a.output_tokens == 3
        assert b.HasField("input_tokens") and b.input_tokens == 70
        assert b.HasField("output_tokens") and b.output_tokens == 7

    @pytest.mark.asyncio
    async def test_cancelled_chat_stream_tokens_do_not_leak_into_next_request(self):
        """A cancelled typed chat stream's buffered usage must die with that
        stream, not be drained into the next request's response."""
        from lite_server.chat import (
            ChatAPI,
            ChatChunk,
            ChatChunkChoice,
            ChatDelta,
        )

        class ChatUsageModel(ChatAPI, LitAPI):
            def __init__(self):
                super().__init__()
                self.reported = asyncio.Event()

            async def chat_stream(self, request, ctx=None):
                self.report_token_usage(output_tokens=5)
                self.reported.set()
                yield ChatChunk(
                    id="backend", created=1, model="m",
                    choices=[ChatChunkChoice(index=0, delta=ChatDelta(content="a"))],
                )
                await asyncio.sleep(60)

            def predict(self, x):
                self.report_token_usage(output_tokens=9)
                return x

        model = ChatUsageModel()
        socket = AsyncMockSocket()
        active: dict = {}
        open_req = StreamRequest(
            stream_id="leak-chat",
            open=StreamOpen(data=b"{}", meta=ProtoRequestMeta(operation="chat")),
        )
        await inference._handle_stream_open_async(model, open_req, socket, active, log)
        task = active["leak-chat"]
        await asyncio.wait_for(model.reported.wait(), 5)

        cancel_req = Request(stream=StreamRequest(
            stream_id="leak-chat", cancel=StreamCancel(reason="client-gone"),
        ))
        await inference._handle_stream_async(model, cancel_req, socket, active, log)
        assert task.done()
        assert "leak-chat" not in active
        assert model._reported_output_tokens is None

        await inference._handle_request_async(
            model,
            Request(uid="after-cancel", single=SingleRequest(data=b"{}")),
            socket,
            log,
        )
        next_resp = None
        for raw in socket._msgs:
            resp = Response()
            resp.ParseFromString(raw)
            if resp.uid == "after-cancel":
                next_resp = resp
        assert next_resp is not None
        assert next_resp.HasField("metrics")
        assert next_resp.metrics.HasField("output_tokens")
        assert next_resp.metrics.output_tokens == 9

    @pytest.mark.asyncio
    async def test_cancelled_decoupled_stream_usage_does_not_leak_into_next_request(self):
        """A cancelled decoupled stream's usage lives in the session's metric
        scope, which dies with the session; it must not surface on the next
        request's response."""
        class DecoupledUsageModel(LitAPI):
            def __init__(self):
                super().__init__()
                self.reported = asyncio.Event()

            async def predict_decoupled(self, data, sender):
                # Usage reported while the session's scope is active. The
                # session stays open (sender not closed) after this returns.
                self.report_token_usage(input_tokens=11, output_tokens=5)
                self.reported.set()

            def predict(self, x):
                self.report_token_usage(input_tokens=2, output_tokens=9)
                return x

        model = DecoupledUsageModel()
        socket = AsyncMockSocket()
        active: dict = {}
        open_req = StreamRequest(
            stream_id="leak-dec",
            open=StreamOpen(data=b"{}", decoupled=True),
        )
        await inference._handle_stream_open_async(model, open_req, socket, active, log)
        await asyncio.wait_for(model.reported.wait(), 5)
        assert "leak-dec" in active

        cancel_req = Request(stream=StreamRequest(
            stream_id="leak-dec", cancel=StreamCancel(reason="client-gone"),
        ))
        await inference._handle_stream_async(model, cancel_req, socket, active, log)
        assert "leak-dec" not in active
        # Scoped reports never touch the per-worker fallback buffer.
        assert model._reported_input_tokens is None
        assert model._reported_output_tokens is None

        await inference._handle_request_async(
            model,
            Request(uid="after-dec", single=SingleRequest(data=b"{}")),
            socket,
            log,
        )
        next_resp = None
        for raw in socket._msgs:
            resp = Response()
            resp.ParseFromString(raw)
            if resp.uid == "after-dec":
                next_resp = resp
        assert next_resp is not None
        assert next_resp.HasField("metrics")
        assert next_resp.metrics.input_tokens == 2
        assert next_resp.metrics.output_tokens == 9


# ---------------------------------------------------------------------------
# Bidirectional streaming
# ---------------------------------------------------------------------------

class TestBidiStreamDetection:
    def test_no_bidi_when_not_overridden(self):
        assert Pipeline.build(LitAPI(), []).has_bidi_stream is False

    def test_no_bidi_when_only_stream_predict(self):
        class StreamingModel(LitAPI):
            def stream_predict(self, request):
                yield {"token": "hello"}

        assert Pipeline.build(StreamingModel(), []).has_bidi_stream is False

    def test_has_bidi_when_overridden(self):
        class BidiModel(LitAPI):
            def bidi_stream(self):
                return BidiStreamHandler()

        assert Pipeline.build(BidiModel(), []).has_bidi_stream is True


class TestBidiStreamingAsyncLoop:
    def test_bidi_open_chunk_close(self):
        class AsyncBidiHandler(BidiStreamHandler):
            def __init__(self):
                self.chunks = []

            def on_open(self, initial_data):
                return {"type": "open_ack", "data": initial_data}

            def on_chunk(self, chunk):
                self.chunks.append(chunk)
                return {"type": "chunk_ack", "received": chunk}

            def on_close(self):
                self.chunks.append("closed")

        class AsyncBidiModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return AsyncBidiHandler()

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="ab1",
            stream=StreamRequest(stream_id="abs1", open=StreamOpen(data=json.dumps({"hello": 1}).encode())),
        ).SerializeToString())
        socket.inject(Request(
            uid="ab2",
            stream=StreamRequest(stream_id="abs1", chunk=StreamChunk(data=json.dumps({"msg": "a"}).encode())),
        ).SerializeToString())
        socket.inject(Request(
            uid="ab3",
            stream=StreamRequest(stream_id="abs1", close=StreamClose()),
        ).SerializeToString())
        drive_loop(AsyncBidiModel(), socket)

        # open_ack + chunk_ack + stream_done = at least 3 messages
        assert len(socket._msgs) >= 3, f"Expected at least 3 messages, got {len(socket._msgs)}"

        resp1 = Response()
        resp1.ParseFromString(socket._msgs[0])
        data1 = json.loads(resp1.stream.chunk.data)
        assert data1["type"] == "open_ack"

        resp2 = Response()
        resp2.ParseFromString(socket._msgs[1])
        data2 = json.loads(resp2.stream.chunk.data)
        assert data2["type"] == "chunk_ack"

        resp3 = Response()
        resp3.ParseFromString(socket._msgs[2])
        assert resp3.stream.HasField("done")

    def test_bidi_chunk_when_stream_not_found(self):
        class NoBidiModel(LitAPI):
            async def predict(self, x):
                return x

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="ab1",
            stream=StreamRequest(stream_id="nx", chunk=StreamChunk(data=b"{}")),
        ).SerializeToString())
        drive_loop(NoBidiModel(), socket)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.stream.error.message == "bidi stream not found"

    def test_bidi_on_chunk_failure_drives_on_error(self):
        """A failing bidi on_chunk drives on_error; error frame still sent."""
        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class FailChunkHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                return None

            def on_chunk(self, chunk):
                raise ValueError("chunk boom")

            def on_close(self):
                return None

        class BidiModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return FailChunkHandler()

        model = BidiModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="o", stream=StreamRequest(stream_id="bc", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="c", stream=StreamRequest(stream_id="bc", chunk=StreamChunk(data=b"{}")),
        ).SerializeToString())
        drive_loop(model, socket)

        assert len(seen) == 1
        assert isinstance(seen[0], ValueError)
        messages = []
        for m in socket._msgs:
            r = Response()
            r.ParseFromString(m)
            if r.stream.HasField("error"):
                messages.append(r.stream.error.message)
        assert any("chunk boom" in msg for msg in messages)

    def test_bidi_encode_failure_drives_on_error(self):
        """A failing encode (postprocess) on a bidi chunk drives on_error."""
        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class AckHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                return None

            def on_chunk(self, chunk):
                return {"echo": chunk}

            def on_close(self):
                return None

        class FailEncodeModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return AckHandler()

            def encode_response(self, output):
                raise ValueError("encode boom")

        model = FailEncodeModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="o", stream=StreamRequest(stream_id="be", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="c",
            stream=StreamRequest(stream_id="be", chunk=StreamChunk(data=json.dumps({"m": 1}).encode())),
        ).SerializeToString())
        drive_loop(model, socket)

        assert len(seen) == 1
        assert isinstance(seen[0], ValueError)
        messages = []
        for m in socket._msgs:
            r = Response()
            r.ParseFromString(m)
            if r.stream.HasField("error"):
                messages.append(r.stream.error.message)
        assert any("encode" in msg for msg in messages)

    def test_bidi_chunk_invalid_json_drives_on_error(self):
        """Invalid JSON in a bidi chunk drives on_error and replies with a
        stream error frame (one-for-one chunk ack preserved)."""
        from lite_server.exceptions import HTTPException

        seen = []

        class ErrCB(Callback):
            def on_error(self, ctx, exc):
                seen.append(exc)

        class AckHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                return None

            def on_chunk(self, chunk):
                return None

            def on_close(self):
                return None

        class BidiModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return AckHandler()

        model = BidiModel()
        model._pipeline = Pipeline.build(model, [ErrCB()])
        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="o", stream=StreamRequest(stream_id="bj", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="c", stream=StreamRequest(stream_id="bj", chunk=StreamChunk(data=b"{bad")),
        ).SerializeToString())
        drive_loop(model, socket)

        assert len(seen) == 1
        assert isinstance(seen[0], HTTPException)
        messages = []
        for m in socket._msgs:
            r = Response()
            r.ParseFromString(m)
            if r.stream.HasField("error"):
                messages.append(r.stream.error.message)
        assert messages  # a stream error frame was sent for the bad chunk

    def test_bidi_cancel_calls_on_close(self):
        class TrackHandler(BidiStreamHandler):
            def __init__(self):
                self.closed = False

            def on_open(self, initial_data):
                return None

            def on_chunk(self, chunk):
                return None

            def on_close(self):
                self.closed = True

        class TrackModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return TrackHandler()

        socket = AsyncMockSocket()
        model = TrackModel()
        handler = None

        original_bidi_stream = model.bidi_stream

        def capture_bidi_stream():
            nonlocal handler
            handler = original_bidi_stream()
            return handler

        model.bidi_stream = capture_bidi_stream
        # Rebuild the pipeline so the monkey-patched factory is picked up
        model._pipeline = Pipeline.build(model, [])

        socket.inject(Request(
            uid="ac1",
            stream=StreamRequest(stream_id="acs1", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="ac2",
            stream=StreamRequest(stream_id="acs1", cancel=StreamCancel()),
        ).SerializeToString())
        drive_loop(model, socket)

        assert handler is not None
        assert handler.closed is True

    def test_bidi_session_closed_on_loop_cancellation(self):
        """A bidi session still open when the loop task is cancelled must
        receive on_close — shutdown cleanup runs on CancelledError too,
        not only on the ETERM break path (asyncio.run's SIGINT shutdown
        cancels the main task)."""

        class TrackHandler(BidiStreamHandler):
            def __init__(self):
                self.closed = False

            def on_open(self, initial_data):
                return None

            def on_close(self):
                self.closed = True

        class TrackModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return TrackHandler()

        socket = AsyncMockSocket()
        model = TrackModel()
        handler = None

        original_bidi_stream = model.bidi_stream

        def capture_bidi_stream():
            nonlocal handler
            handler = original_bidi_stream()
            return handler

        model.bidi_stream = capture_bidi_stream
        model._pipeline = Pipeline.build(model, [])

        # Only an open — the session is still active when drive_loop
        # cancels the loop task.
        socket.inject(Request(
            uid="cl1",
            stream=StreamRequest(stream_id="cls1", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        drive_loop(model, socket)

        assert handler is not None
        assert handler.closed is True, (
            "on_close must run when the loop task is cancelled with an "
            "active bidi session (shutdown cleanup was unreachable on "
            "CancelledError)"
        )

    def test_bidi_error_in_on_open(self):
        class BadOpenHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                raise RuntimeError("open failed")

        class BadOpenModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return BadOpenHandler()

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="ae1",
            stream=StreamRequest(stream_id="ae1", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        drive_loop(BadOpenModel(), socket)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.stream.error.message == "on_open failed: open failed"

    def test_bidi_error_in_on_chunk(self):
        class BadChunkHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                return None

            def on_chunk(self, chunk):
                raise RuntimeError("chunk failed")

        class BadChunkModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return BadChunkHandler()

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="ae2",
            stream=StreamRequest(stream_id="ae2", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="ae3",
            stream=StreamRequest(stream_id="ae2", chunk=StreamChunk(data=b"{}")),
        ).SerializeToString())
        drive_loop(BadChunkModel(), socket)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.stream.error.message == "on_chunk failed: chunk failed"

    def test_bidi_metrics_collected_on_close(self):
        # Reports are stream-scoped, so report from a session hook (on_open),
        # not before the stream exists (that would use the no-scope fallback
        # buffer and legitimately not ride this stream's Done frame).
        class MetricHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                return None

            def on_chunk(self, chunk):
                return None

            def on_close(self):
                pass

        class MetricBidiModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                model = self

                class ReportingHandler(MetricHandler):
                    def on_open(self, initial_data):
                        model.report_metric(model.cid, 1.0)
                        return None

                return ReportingHandler()

        model = MetricBidiModel()
        model.cid = model.register_metric("c1", "counter")

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="am1",
            stream=StreamRequest(stream_id="ams1", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="am2",
            stream=StreamRequest(stream_id="ams1", chunk=StreamChunk(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="am3",
            stream=StreamRequest(stream_id="ams1", close=StreamClose()),
        ).SerializeToString())
        drive_loop(model, socket)

        done_resp = None
        for msg in socket._msgs:
            r = Response()
            r.ParseFromString(msg)
            if r.stream.HasField("done"):
                done_resp = r
                break
        assert done_resp is not None
        assert len(done_resp.stream.done.metrics.counters) == 1
        assert done_resp.stream.done.metrics.counters[0].value == 1.0
        assert model._metric_values == []

    def test_bidi_open_no_response(self):
        class SilentHandler(BidiStreamHandler):
            def on_open(self, initial_data):
                return None

            def on_close(self):
                pass

        class SilentModel(LitAPI):
            async def predict(self, x):
                return x

            def bidi_stream(self):
                return SilentHandler()

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="an1",
            stream=StreamRequest(stream_id="ans1", open=StreamOpen(data=b"{}")),
        ).SerializeToString())
        socket.inject(Request(
            uid="an2",
            stream=StreamRequest(stream_id="ans1", close=StreamClose()),
        ).SerializeToString())
        drive_loop(SilentModel(), socket)

        # Only StreamDone, no chunks
        assert len(socket._msgs) >= 1
        done_resp = Response()
        done_resp.ParseFromString(socket._msgs[0])
        assert done_resp.stream.HasField("done")


# ---------------------------------------------------------------------------
# Streaming hooks via run_async_loop
# ---------------------------------------------------------------------------

class TestAsyncLoopStreamingHooks:
    def test_async_stream_with_hooks(self):
        class AsyncHooksCB(Callback):
            async def before_decode_request(self, ctx):
                ctx.request["hooked"] = True
                return ctx.request

            async def after_encode_response(self, ctx):
                ctx.response["async_hook"] = True
                return ctx.response

        class HookedStreamModel(LitAPI):
            async def stream_predict(self, x):
                yield {"token": 0, "hooked": x.get("hooked")}

        model = HookedStreamModel()
        model._pipeline = Pipeline.build(model, [AsyncHooksCB()])
        socket = AsyncMockSocket()
        from lite_server.proto import RequestMeta as ProtoMeta
        socket.inject(Request(
            uid="ah1",
            stream=StreamRequest(
                stream_id="ahs1",
                open=StreamOpen(
                    data=json.dumps({"input": 1}).encode(),
                    meta=ProtoMeta(route="/stream", headers={}, client_ip="", request_id="", timestamp_ns=0),
                ),
            ),
        ).SerializeToString())
        drive_loop(model, socket, delay=0.03)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        data = json.loads(resp.stream.chunk.data)
        assert data["hooked"] is True
        assert data["async_hook"] is True


# ---------------------------------------------------------------------------
# Non-streaming edge cases via run_async_loop
# ---------------------------------------------------------------------------

class TestAsyncLoopNonStreaming:
    def test_async_single_request_error_in_predict(self):
        class BadAPI(LitAPI):
            async def predict(self, x):
                raise RuntimeError("async predict boom")

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="aerr1",
            single=SingleRequest(data=json.dumps({"input": 1}).encode()),
        ).SerializeToString())
        drive_loop(BadAPI(), socket)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Error"
        assert resp.single.status.message == "500"
        body = json.loads(resp.single.data)
        assert body["error"]["type"] == "server_error"
        assert "async predict boom" in body["error"]["message"]

    def test_async_batch_partial_failure(self):
        class PartialAPI(LitAPI):
            async def decode_request(self, req):
                if req.get("bad"):
                    raise ValueError("bad input")
                return req

            async def predict(self, x):
                return {"result": x["input"] + 1}

        socket = AsyncMockSocket()
        socket.inject(Request(
            uid="abp1",
            batch=BatchRequest(items=[
                BatchItem(uid="ok", data=json.dumps({"input": 1}).encode()),
                BatchItem(uid="fail", data=json.dumps({"bad": True}).encode()),
            ]),
        ).SerializeToString())
        drive_loop(PartialAPI(), socket)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert len(resp.batch.items) == 2
        assert resp.batch.items[0].status.code == "Ok"
        assert json.loads(resp.batch.items[0].data)["result"] == 2
        assert resp.batch.items[1].status.code == "Error"

    def test_async_health_check_empty_data(self):
        class StrictAPI(LitAPI):
            async def predict(self, x):
                return {"output": x["required_field"]}

        socket = AsyncMockSocket()
        # Probes are identified by the explicit marker, not the empty body.
        probe = Request(uid="ahc1", single=SingleRequest(data=b""))
        probe.meta.headers["x-lite-probe"] = "health-check"
        socket.inject(probe.SerializeToString())
        drive_loop(StrictAPI(), socket)

        assert len(socket._msgs) >= 1
        resp = Response()
        resp.ParseFromString(socket._msgs[0])
        assert resp.single.status.code == "Ok"
        assert resp.single.data == b"{}"


# ---------------------------------------------------------------------------
# _LevelPrefixFormatter tests
# ---------------------------------------------------------------------------

class TestLevelPrefixFormatter:
    def test_format_includes_exception_traceback(self):
        """Formatter must include exception traceback (exc_info), not just the message."""
        import io
        fmt = inference._LevelPrefixFormatter()
        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        handler.setFormatter(fmt)
        logger = logging.getLogger("test_fmt_exc")
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
        logger.propagate = False

        try:
            raise ValueError("boom")
        except ValueError:
            logger.exception("something failed")

        output = buf.getvalue()
        assert "[ERROR]" in output
        assert "something failed" in output
        assert "ValueError" in output, f"traceback missing from: {output!r}"
        assert "boom" in output, f"exception message missing from: {output!r}"

    def test_format_each_line_prefixed_with_level(self):
        """Every line of multi-line output must start with [LEVEL] so the
        Rust stderr parser forwards all traceback lines at the correct level."""
        import io
        fmt = inference._LevelPrefixFormatter()
        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        handler.setFormatter(fmt)
        logger = logging.getLogger("test_fmt_lines")
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
        logger.propagate = False

        try:
            raise RuntimeError("multi-line-test")
        except RuntimeError:
            logger.exception("line1\nline2")

        output = buf.getvalue()
        for line in output.rstrip('\n').split('\n'):
            assert line.startswith("[ERROR]"), f"line not prefixed: {line!r}"

    def test_format_simple_info_message(self):
        """Simple INFO message without exception should still work."""
        fmt = inference._LevelPrefixFormatter()
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="t.py", lineno=1,
            msg="hello %s", args=("world",), exc_info=None,
        )
        output = fmt.format(record)
        assert output == "[INFO] t.py:1 hello world"

    def test_format_warn_message(self):
        """WARN message with level prefix."""
        fmt = inference._LevelPrefixFormatter()
        record = logging.LogRecord(
            name="test", level=logging.WARNING, pathname="t.py", lineno=1,
            msg="careful", args=(), exc_info=None,
        )
        output = fmt.format(record)
        assert output == "[WARN] t.py:1 careful"

    def test_format_includes_pathname_lineno(self):
        """Log messages must include file path and line number."""
        fmt = inference._LevelPrefixFormatter()
        record = logging.LogRecord(
            name="test", level=logging.ERROR,
            pathname="/p/inference.py", lineno=278,
            msg="predict failed: boom", args=(), exc_info=None,
        )
        output = fmt.format(record)
        assert "/p/inference.py:278" in output, \
            f"expected pathname:lineno in: {output!r}"

    def test_format_exc_full_uses_the_passed_exception_outside_except(self):
        """Collected batch exceptions are formatted outside any except block;
        the function must render their traceback, not "NoneType: None"."""
        from lite_server.worker.common import _format_exc_full

        try:
            raise RuntimeError("collected boom")
        except RuntimeError as captured:
            exc = captured

        text = _format_exc_full(exc)
        assert "RuntimeError: collected boom" in text
        assert "NoneType: None" not in text
        assert "Traceback" in text

    def test_format_exc_full_falls_back_without_a_traceback(self):
        from lite_server.worker.common import _format_exc_full

        text = _format_exc_full(ValueError("plain"))
        assert text == "ValueError: plain"

    def test_format_exc_text_already_set_includes_location(self):
        """When record.exc_text is pre-set, output still includes pathname:lineno."""
        fmt = inference._LevelPrefixFormatter()
        record = logging.LogRecord(
            name="test", level=logging.ERROR,
            pathname="/p/inference.py", lineno=278,
            msg="predict failed", args=(), exc_info=None,
        )
        record.exc_text = "ValueError: boom"
        output = fmt.format(record)
        assert "/p/inference.py:278" in output, \
            f"expected pathname:lineno in: {output!r}"
        assert "ValueError" in output


_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
_TRACEPARENT = f"00-{_TRACE_ID}-00f067aa0ba902b7-01"


def _log_record(level=logging.INFO, msg="hello", pathname="t.py", lineno=1):
    return logging.LogRecord(
        name="test", level=level, pathname=pathname, lineno=lineno,
        msg=msg, args=(), exc_info=None,
    )


def _correlation_meta(request_id="req-1", traceparent=_TRACEPARENT):
    return RequestMeta(
        route="/predict",
        headers=Headers({"traceparent": traceparent}),
        client_ip="127.0.0.1",
        request_id=request_id,
        timestamp_ns=0,
    )


class TestLevelPrefixFormatterCorrelation:
    """Formatter enriches records with the bound request identity while
    keeping the [LEVEL] prefix at the start of every line."""

    def test_bound_context_adds_ids(self):
        fmt = inference._LevelPrefixFormatter()
        with request_context(_correlation_meta()):
            output = fmt.format(_log_record())
        assert output.startswith("[INFO] t.py:1 hello")
        assert "request_id=req-1" in output
        assert f"trace_id={_TRACE_ID}" in output

    def test_unbound_context_adds_nothing(self):
        fmt = inference._LevelPrefixFormatter()
        assert current_request() is None
        output = fmt.format(_log_record())
        assert output == "[INFO] t.py:1 hello"
        assert "request_id=" not in output
        assert "trace_id=" not in output

    def test_request_id_only_when_trace_absent(self):
        fmt = inference._LevelPrefixFormatter()
        with request_context(_correlation_meta(traceparent="bogus")):
            output = fmt.format(_log_record())
        assert "request_id=req-1" in output
        assert "trace_id=" not in output

    def test_empty_ids_emit_no_fields(self):
        fmt = inference._LevelPrefixFormatter()
        with request_context(None):
            output = fmt.format(_log_record())
        assert output == "[INFO] t.py:1 hello"

    def test_multiline_message_keeps_prefix_on_every_line(self):
        fmt = inference._LevelPrefixFormatter()
        with request_context(_correlation_meta()):
            output = fmt.format(_log_record(level=logging.ERROR, msg="line1\nline2"))
        lines = output.rstrip("\n").split("\n")
        assert all(line.startswith("[ERROR]") for line in lines)
        assert "request_id=req-1" in output

    def test_exception_traceback_lines_keep_prefix(self):
        fmt = inference._LevelPrefixFormatter()
        try:
            raise RuntimeError("boom")
        except RuntimeError:
            record = logging.LogRecord(
                name="test", level=logging.ERROR, pathname="t.py", lineno=1,
                msg="failed\nsecond", args=(), exc_info=sys.exc_info(),
            )
        with request_context(_correlation_meta()):
            output = fmt.format(record)
        for line in output.rstrip("\n").split("\n"):
            assert line.startswith("[ERROR]"), f"line not prefixed: {line!r}"
        assert "request_id=req-1" in output


class TestRequestContextBinding:
    """Entry points bind the originating request for the scope of processing
    and reset it afterwards."""

    @pytest.mark.asyncio
    async def test_unary_dispatch_binds_and_resets(self):
        seen = {}

        class API(LitAPI):
            def predict(self, x):
                snap = current_request()
                seen["request_id"] = snap.request_id if snap else None
                seen["trace_id"] = snap.trace_id if snap else None
                return x

        socket = AsyncMockSocket()
        req = Request(
            uid="ctx-unary",
            single=SingleRequest(data=b'{"x": 1}'),
            meta=ProtoRequestMeta(
                route="/predict", request_id="req-unary",
                headers={"traceparent": _TRACEPARENT},
            ),
        )
        await inference._handle_request_async(API(), req, socket, log)

        assert seen == {"request_id": "req-unary", "trace_id": _TRACE_ID}
        assert current_request() is None

    @pytest.mark.asyncio
    async def test_stream_open_binds_and_resets(self):
        seen = {}

        class API(LitAPI):
            def predict(self, x):
                snap = current_request()
                seen["request_id"] = snap.request_id if snap else None
                return x

        socket = AsyncMockSocket()
        req = Request(
            uid="ctx-stream",
            stream=StreamRequest(
                stream_id="ctx-s1",
                open=StreamOpen(
                    data=b"{}",
                    meta=ProtoRequestMeta(
                        route="/predict", request_id="req-stream"),
                ),
            ),
        )
        await inference._handle_stream_async(API(), req, socket, {}, log)

        assert seen["request_id"] == "req-stream"
        assert current_request() is None


class TestSetupLogging:
    """setup_logging must reuse an existing root/worker handler (no
    NameError when one is already present) and detach the lite_server logger
    from root so builtin-callback logs don't print twice."""

    def _run(self, setup_fn):
        root = logging.getLogger()
        ls = logging.getLogger("lite_server")
        saved = (list(root.handlers), list(ls.handlers),
                 ls.propagate, ls.level, root.level)
        try:
            # Precondition: root already has a handler (pytest / basicConfig).
            if not root.handlers:
                root.addHandler(logging.StreamHandler())
            setup_fn()  # must not raise NameError
            assert ls.propagate is False  # no double output via root
        finally:
            root.handlers = list(saved[0])
            ls.handlers = list(saved[1])
            ls.propagate = saved[2]
            ls.setLevel(saved[3])
            root.setLevel(saved[4])

    def test_inference_setup_logging_handles_existing_handler(self):
        self._run(lambda: inference.setup_logging(0, "info"))


class TestUnaryDeadline:
    """An expired unary request must not reach the model."""

    def _drive(self, deadline_ns):
        calls = []

        class API(LitAPI):
            def predict(self, x):
                calls.append(x)
                return x

        async def go():
            sock = AsyncMockSocket()
            req = Request(
                uid="deadline-1",
                single=SingleRequest(data=b'{"x": 1}'),
                meta=ProtoRequestMeta(
                    route="/predict",
                    request_id="deadline-1",
                    deadline_unix_ns=deadline_ns,
                ),
            )
            await inference._handle_request_async(API(), req, sock, log)
            assert len(sock._msgs) == 1
            resp = Response()
            resp.ParseFromString(sock._msgs[0])
            return resp

        return asyncio.run(go()), calls

    def test_expired_deadline_skips_predict_and_returns_504(self):
        resp, calls = self._drive(time.time_ns() - 1_000_000)
        assert calls == [], "an expired request must not run the model"
        assert resp.single.status_code == 504
        body = json.loads(resp.single.data)
        assert body["error"]["code"] == "deadline_exceeded"

    def test_live_deadline_still_runs_predict(self):
        resp, calls = self._drive(time.time_ns() + 60_000_000_000)
        assert len(calls) == 1, "a live deadline must dispatch normally"
        assert resp.single.status.code != "Error"


class TestFileChangedDispatch:
    """FILE_CHANGED requests dispatch to LitAPI.on_file_changed.

    Reply contract: SingleResponse data = {"handled": bool}; the server
    falls back to a full worker restart unless every worker replies
    handled=true. A hook exception is logged and reported as handled=false
    (never an error status — the fallback path is the error handling).
    """

    def _drive(self, api, paths=("/repo/m/1/model.py",)):
        async def go():
            sock = AsyncMockSocket()
            req = Request(uid="fc-1", file_changed=FileChangedRequest(paths=paths))
            await inference._handle_request_async(api, req, sock, log)
            assert len(sock._msgs) == 1
            resp = Response()
            resp.ParseFromString(sock._msgs[0])
            return resp
        return asyncio.run(go())

    def test_handled_true_when_hook_returns_non_none(self):
        seen = []

        class HookAPI(LitAPI):
            def predict(self, x):
                return x

            def on_file_changed(self, changed_files):
                seen.extend(changed_files)
                return "handled"

        resp = self._drive(HookAPI(), paths=("/a.bin", "/b.yaml"))
        assert seen == ["/a.bin", "/b.yaml"]
        assert resp.uid == "fc-1"
        assert resp.single.status.code == "Ok"
        assert json.loads(resp.single.data) == {"handled": True}

    def test_source_change_forces_restart(self):
        """Loaded Python code cannot be replaced in-process: a .py change is
        restart-only even when the hook accepts it."""
        seen = []

        class HookAPI(LitAPI):
            def predict(self, x):
                return x

            def on_file_changed(self, changed_files):
                seen.extend(changed_files)
                return "handled"

        resp = self._drive(HookAPI(), paths=("/a.py", "/b.yaml"))
        assert resp.single.status.code == "Ok"
        assert json.loads(resp.single.data) == {"handled": False}
        assert seen == []  # the hook is not consulted for a source change

    def test_handled_false_when_hook_returns_none(self):
        class DefaultHookAPI(LitAPI):
            def predict(self, x):
                return x

        resp = self._drive(DefaultHookAPI())
        assert resp.single.status.code == "Ok"
        assert json.loads(resp.single.data) == {"handled": False}

    def test_handled_false_when_hook_raises(self):
        class RaisingAPI(LitAPI):
            def predict(self, x):
                return x

            def on_file_changed(self, changed_files):
                raise RuntimeError("weights corrupted")

        resp = self._drive(RaisingAPI())
        # Not an error status: handled=false tells the server to restart.
        assert resp.single.status.code == "Ok"
        assert json.loads(resp.single.data) == {"handled": False}


class TestParentWatchpoint:
    """Workers must self-terminate when their parent (the server) dies, even
    in production (no LITESERVER_DIE_WITH_PARENT). Covers the two branches of
    the legacy asyncio-task ``_start_parent_watchpoint`` and pins that the
    async loop itself uses the OS-thread variant."""

    # ── helpers ──────────────────────────────────────────────────────────

    @staticmethod
    def _install_getppid_stub(monkeypatch, ppid):
        """Make ``os.getppid()`` return *ppid*."""
        monkeypatch.setattr(os, "getppid", lambda: ppid)

    @staticmethod
    def _install_exit_stub(monkeypatch):
        """Replace ``os._exit`` with a spy that records the exit code and
        raises ``_ExitSignal`` so the call site is interrupted."""
        class _ExitSignal(BaseException):
            pass

        codes = []
        def fake_exit(code=0):
            codes.append(code)
            raise _ExitSignal

        monkeypatch.setattr(os, "_exit", fake_exit)
        return _ExitSignal, codes

    @staticmethod
    async def _run_watcher_and_cancel(server_pid):
        """Call ``_start_parent_watchpoint`` with an explicit *server_pid*,
        cancel the returned task, and await it to avoid warnings."""
        t = inference._start_parent_watchpoint(
            logging.getLogger("t"), server_pid=server_pid,
        )
        assert t is not None
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            pass

    # ── legacy backward-compat: no server_pid ────────────────────────────

    def test_legacy_no_server_pid_ppid_1_exits(self, monkeypatch):
        """Without *server_pid*, the old heuristic is preserved:
        ppid == 1 is treated as orphaned → immediate exit."""
        self._install_getppid_stub(monkeypatch, 1)
        _ExitSignal, codes = self._install_exit_stub(monkeypatch)

        with pytest.raises(_ExitSignal):
            inference._start_parent_watchpoint(logging.getLogger("test"))
        assert codes == [0]

    def test_legacy_no_server_pid_ppid_not_1_installs_watcher(self, monkeypatch):
        """Without *server_pid*, ppid != 1 installs the watcher."""
        self._install_getppid_stub(monkeypatch, 4242)
        exited = []
        monkeypatch.setattr(os, "_exit", lambda code=0: exited.append(code))

        asyncio.run(self._run_watcher_and_cancel(server_pid=None))
        assert exited == []

    # ── precise (server_pid is set) ──────────────────────────────────────

    def test_container_server_is_pid_1_no_false_positive(self, monkeypatch):
        """Container scenario: the server IS pid 1, so ppid == 1 is *normal*.
        The watcher must install, NOT exit."""
        self._install_getppid_stub(monkeypatch, 1)
        exited = []
        monkeypatch.setattr(os, "_exit", lambda code=0: exited.append(code))

        asyncio.run(self._run_watcher_and_cancel(server_pid=1))
        assert exited == [], (
            "ppid==1 must NOT trigger suicide when server_pid==1 (container)"
        )

    def test_server_pid_match_installs_watcher(self, monkeypatch):
        """When ppid matches server_pid, the watcher is installed."""
        self._install_getppid_stub(monkeypatch, 42)
        exited = []
        monkeypatch.setattr(os, "_exit", lambda code=0: exited.append(code))

        asyncio.run(self._run_watcher_and_cancel(server_pid=42))
        assert exited == []

    def test_server_pid_mismatch_exits_immediately(self, monkeypatch):
        """server_pid != ppid → server died during worker init; suicide."""
        self._install_getppid_stub(monkeypatch, 1)
        _ExitSignal, codes = self._install_exit_stub(monkeypatch)

        with pytest.raises(_ExitSignal):
            inference._start_parent_watchpoint(
                logging.getLogger("test"), server_pid=42,
            )
        assert codes == [0]

    def test_async_loop_starts_os_thread_watchpoint(self, monkeypatch):
        """The async worker path must start the daemon-thread watchpoint, not
        the asyncio-task one: a sync LitAPI method blocking the event loop
        would otherwise delay orphan detection."""
        calls = []

        def fake_sync_start(log, server_pid=None, stop_event=None):
            calls.append((server_pid, stop_event))
            return object()

        async def fail_async_start(*args, **kwargs):
            raise AssertionError(
                "run_async_loop must not use the asyncio-task watchpoint"
            )

        monkeypatch.setattr(
            inference, "_start_parent_watchpoint_sync", fake_sync_start,
        )
        monkeypatch.setattr(
            inference, "_start_parent_watchpoint", fail_async_start,
        )

        class Model(LitAPI):
            def predict(self, x):
                return x

        stop = threading.Event()

        async def runner():
            task = asyncio.create_task(inference.run_async_loop(
                Model(), AsyncMockSocket(), "test", log,
                server_pid=4242, _watchpoint_stop=stop,
            ))
            await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(runner())

        assert calls == [(4242, stop)]
        assert stop.is_set(), "loop exit must stop the watcher thread"


class TestParentWatchpointSync:
    """Sync (daemon-thread) parent watcher for the CB loop path.
    Same logic as ``_start_parent_watchpoint`` but returns a started
    daemon thread instead of an asyncio task."""

    # ── helpers ──────────────────────────────────────────────────────────

    @staticmethod
    def _install_getppid_stub(monkeypatch, ppid):
        monkeypatch.setattr(os, "getppid", lambda: ppid)

    class _ExitSignal(BaseException):
        pass

    @classmethod
    def _install_exit_stub(cls, monkeypatch):
        codes = []
        sig = cls._ExitSignal

        def fake_exit(code=0):
            codes.append(code)
            raise sig

        monkeypatch.setattr(os, "_exit", fake_exit)
        return sig, codes

    @pytest.fixture
    def watcher_factory(self, monkeypatch):
        """Start a sync watcher whose thread is guaranteed to stop BEFORE
        monkeypatch teardown.  Without the stop_event the infinite-loop
        thread outlives the test; once the real ``os.getppid``/``os._exit``
        are restored its next tick sees the real ppid (≠ the stubbed one)
        and fires the real ``os._exit(0)``, killing pytest with exit code 0.
        Depending on monkeypatch makes this fixture tear down first."""
        stop = threading.Event()
        threads = []

        def make(**kw):
            t = inference._start_parent_watchpoint_sync(
                logging.getLogger("t"), stop_event=stop, **kw,
            )
            threads.append(t)
            return t

        yield make

        stop.set()
        for t in threads:
            t.join(timeout=2)

    # ── tests ────────────────────────────────────────────────────────────

    def test_container_server_is_pid_1_no_false_positive(self, monkeypatch, watcher_factory):
        """Container: server IS pid 1 → ppid==1 is normal, no suicide."""
        self._install_getppid_stub(monkeypatch, 1)
        exited = []
        monkeypatch.setattr(os, "_exit", lambda code=0: exited.append(code))

        t = watcher_factory(server_pid=1)
        assert t is not None
        assert t.is_alive()
        assert exited == [], (
            "ppid==1 must NOT trigger suicide when server_pid==1"
        )

    def test_server_pid_mismatch_exits_immediately(self, monkeypatch):
        """server_pid != ppid → server died during init; immediate exit."""
        self._install_getppid_stub(monkeypatch, 1)
        _ExitSignal, codes = self._install_exit_stub(monkeypatch)

        with pytest.raises(_ExitSignal):
            inference._start_parent_watchpoint_sync(logging.getLogger("t"), server_pid=42)
        assert codes == [0]

    def test_server_pid_match_starts_watcher(self, monkeypatch, watcher_factory):
        """server_pid == ppid → daemon watcher thread started, no exit."""
        self._install_getppid_stub(monkeypatch, 42)
        exited = []
        monkeypatch.setattr(os, "_exit", lambda code=0: exited.append(code))

        t = watcher_factory(server_pid=42)
        assert t is not None
        assert t.is_alive()
        assert exited == []

    def test_legacy_no_server_pid_ppid_1_exits(self, monkeypatch):
        """Backward compat: no server_pid + ppid==1 → legacy heuristic exit."""
        self._install_getppid_stub(monkeypatch, 1)
        _ExitSignal, codes = self._install_exit_stub(monkeypatch)

        with pytest.raises(_ExitSignal):
            inference._start_parent_watchpoint_sync(logging.getLogger("t"))
        assert codes == [0]

    def test_legacy_no_server_pid_ppid_not_1_starts_watcher(self, monkeypatch, watcher_factory):
        """Backward compat: no server_pid + ppid≠1 → watcher started."""
        self._install_getppid_stub(monkeypatch, 42)
        exited = []
        monkeypatch.setattr(os, "_exit", lambda code=0: exited.append(code))

        t = watcher_factory()
        assert t is not None
        assert t.is_alive()
        assert exited == []


# ---------------------------------------------------------------------------
# CB terminal paths drain the shared metric buffer
# ---------------------------------------------------------------------------

class _MetricCBModel(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x):
        return x

    def prefill(self, uid, decoded_input):
        pass

    def step(self, active_sequences):
        return [None for _ in active_sequences]

    def has_finished(self, uid, token, generated_sequence):
        return True

    def encode_response(self, output):
        return {"out": output}


def _metric_cb_loop(*, deadline_past: bool = False):
    from lite_server.worker import cb_loop as cb_module

    api = _MetricCBModel()
    api.gauge_id = api.register_metric("g", "gauge")
    cb = cb_module.CBLoop(api, SyncMockSocket(), log)
    ctx = RequestContext(
        meta=RequestMeta(
            route="", headers=Headers(), client_ip="", request_id="cb1",
            timestamp_ns=0,
            deadline_unix_ns=(time.time_ns() - 1 if deadline_past else None),
        ),
        request={},
        mode="cb",
    )
    return api, cb, cb_module, ctx


class TestCBMetricDrain:
    def test_removed_sequence_discards_metrics(self):
        from lite_server.context import CBSequence

        api, cb, _, ctx = _metric_cb_loop()
        try:
            cb.active["cb-rm"] = CBSequence("cb-rm", ctx)
            api.report_metric(api.gauge_id, 1.0)

            cb._handle_inbound(("remove", "cb-rm"))

            assert "cb-rm" not in cb.active
            assert api._metric_values == []
        finally:
            cb._close_loop()

    def test_expired_sequence_discards_metrics(self):
        from lite_server.context import CBSequence

        api, cb, _, ctx = _metric_cb_loop(deadline_past=True)
        try:
            seq = CBSequence("cb-exp", ctx)
            seq.prefilled = True
            cb.active["cb-exp"] = seq
            api.report_metric(api.gauge_id, 1.0)

            cb._step_once()

            assert "cb-exp" not in cb.active
            assert api._metric_values == []
        finally:
            cb._close_loop()

    def test_has_finished_failure_discards_metrics(self):
        from lite_server.context import CBSequence

        api, cb, _, ctx = _metric_cb_loop()

        async def step(active):
            return ["tok" for _ in active]

        async def has_finished(uid, token, generated_sequence, ctx=None):
            raise RuntimeError("finished boom")

        cb.step_fn = step
        cb.has_finished = has_finished
        try:
            seq = CBSequence("cb-hf", ctx)
            seq.prefilled = True
            cb.active["cb-hf"] = seq
            api.report_metric(api.gauge_id, 1.0)

            cb._step_once()

            assert "cb-hf" not in cb.active
            assert api._metric_values == []
        finally:
            cb._close_loop()
