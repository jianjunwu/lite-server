"""Continuous batching loop.

Split out of ``inference.py``. The former
``run_cb_loop`` closures (``_drive`` / ``_handle_add`` / ``step_loop`` …) are
now explicit ``CBLoop`` attributes/methods so the state survives the module
split; ``run_cb_loop`` remains as a thin wrapper keeping the historical call
signature (``model_name`` is accepted but unused, as before).

Threading model
---------------
A ``zmq.Socket`` may only be used by one thread at a time, and the asyncio
loop must be owned by the thread that runs it.  ``CBLoop`` therefore uses two
threads with a strict division of labour:

* the caller thread (``run``) is the **I/O owner** for the ZeroMQ socket: it
  polls, receives requests, and performs *all* ``send`` calls;
* the **step thread** owns the asyncio event loop and every model/pipeline
  call (``prefill`` / ``step`` / ``has_finished`` / postprocess).  Outbound
  response frames are handed to the I/O thread through a bounded queue, so
  user code never touches the socket.

The two threads communicate through the inbound/outbound queues and an inproc
wakeup PAIR (when a real socket is available); mocks/tests fall back to a
short poll timeout.  On stop the I/O thread signals the event, joins the step
thread (which finishes the in-flight model call and closes its own loop), and
only then returns — so ``inference.py`` teardown can never race model code.
"""

import asyncio
import collections
import queue
import threading
import time

import zmq

from lite_server.api import LitAPI
from lite_server.context import (
    CBSequence,
    Headers,
    RequestContext,
    RequestMeta,
    request_context,
)
from lite_server.exceptions import HTTPException
from lite_server.pipeline import _adapt, _wrap_ctx_method, collect_metrics
from lite_server.proto import (
    BatchItemResponse,
    BatchResponse,
    CBAddRequest,
    Request,
    Response,
    SingleResponse,
)
from lite_server.worker.cancel import CANCEL_REGISTRY
from lite_server.worker.common import (
    _build_single_response,
    _error_origin,
    _format_exc_brief,
    _format_exc_full,
    _get_pipeline,
    _is_health_probe,
    _make_error_response,
    _make_status,
    _make_stream_error,
    _merge_err_headers,
    _meta_from_proto,
    _parse_json_payload,
)
from lite_server.worker.dispatch import _handle_file_changed


class CBLoop:
    """Autonomous continuous batching loop.

    ``prefill`` / ``step`` / ``has_finished`` may be sync or async; all are
    driven on a dedicated event loop inside the step thread.  Requests flow
    through the Pipeline, so CB gets the same hook coverage (before_decode_request →
    decode → after_decode_request on add; after_predict → encode → after_encode_response on complete)
    and early-return support as every other mode.
    """

    # Inbound commands are normally tiny protobuf-driven descriptors; the
    # bound protects memory if the server floods adds while the model is busy.
    # A full queue applies backpressure to the recv thread instead of dropping
    # requests the server still expects an answer for.
    _INBOUND_MAXSIZE = 1024
    # Outbound frames are produced by the step thread and consumed by the I/O
    # thread.  The bound protects memory if the peer stops reading; overflow
    # drops the newest frame (already expired server-side) rather than blocking
    # the step thread, which would deadlock the stop/join handshake.
    _OUTBOUND_MAXSIZE = 1024
    # With an inproc wakeup, the I/O thread can block this long; responses
    # wake it immediately.  Without one, poll briefly enough to drain the
    # outbound queue on the same cadence as the step loop.
    _IO_POLL_WITH_WAKEUP_MS = 1000
    _IO_FALLBACK_POLL_MS = 1

    def __init__(self, lit_api: LitAPI, socket: zmq.Socket, log):
        self.lit_api = lit_api
        self.socket = socket
        self.log = log
        self.active: dict[str, CBSequence] = {}
        self.lock = threading.Lock()
        self.pipe = _get_pipeline(lit_api)
        self.loop = asyncio.new_event_loop()
        self.prefill = _wrap_ctx_method(lit_api.prefill, "prefill")
        self.step_fn = _adapt(lit_api.step)  # step prohibits ctx (validated at load)
        self.has_finished = _wrap_ctx_method(lit_api.has_finished, "has_finished")

        self._stop = threading.Event()
        self._step_thread: threading.Thread | None = None
        self._inbound: queue.Queue = queue.Queue(maxsize=self._INBOUND_MAXSIZE)
        self._outbound: queue.Queue = queue.Queue(maxsize=self._OUTBOUND_MAXSIZE)
        # Frames accepted by the I/O thread but not yet written (zmq.Again).
        # Keeping at most one pending frame means queue growth stays bounded
        # by ``_OUTBOUND_MAXSIZE`` even while the peer is not reading.
        self._pending_send: collections.deque[bytes] = collections.deque()
        self._poller = None
        self._wakeup_recv = None
        # Created and closed by the step thread: a ZMQ socket may only be used
        # from the thread that created it, and the sender is the step-thread
        # side of the wakeup PAIR.
        self._wakeup_send = None
        self._wakeup_endpoint: str | None = None
        self._zmq_context = None

    # -- model driving ------------------------------------------------------

    def _drive(self, coro):
        return self.loop.run_until_complete(coro)

    def _send_ctx_response(self, uid: str, ctx: RequestContext):
        resp_bytes, status, metrics, resp_headers = self.pipe.finalize(ctx)
        response = _build_single_response(uid, resp_bytes, status, resp_headers, metrics)
        self._queue_frame(response.SerializeToString())

    def _handle_add(self, cb_add: CBAddRequest):
        meta = _meta_from_proto(cb_add.meta) if cb_add.HasField("meta") else RequestMeta(
            route="", headers=Headers(), client_ip="", request_id="", timestamp_ns=0,
        )
        # One add is handled synchronously on the step thread, so binding here
        # scopes prefill/hook logs to this sequence without affecting other
        # active sequences.
        with request_context(meta):
            ctx = RequestContext(meta=meta, request={}, mode="cb")
            # Deadline already passed → skip the add entirely. Cooperative
            # stop (no synthetic frame): the server's own deadline wait produces
            # the client-facing 504 — mirrors streaming's _deadline_passed.
            remaining_ms = ctx.deadline_remaining_ms()
            if remaining_ms is not None and remaining_ms <= 0:
                self.log.info("cb add %s skipped: deadline already passed", cb_add.uid)
                collect_metrics(self.lit_api)
                return
            try:
                ctx.request = _parse_json_payload(cb_add.data)
                self._drive(self.pipe.preprocess(ctx))
            except HTTPException as e:
                self._drive(self.pipe.run_on_error(ctx, e))
                collect_metrics(self.lit_api)
                err_resp = _make_error_response(cb_add.uid, e.detail, status_code=e.status_code, error_type=e.error_type, code=e.code, param=e.param, headers=_merge_err_headers(ctx, e), origin=_error_origin(e))
                self._queue_frame(err_resp.SerializeToString())
                return
            except Exception as e:
                self.log.error(
                    "cb add %s failed: %s traceback=%s",
                    cb_add.uid, _format_exc_brief(e), _format_exc_full(e),
                )
                self._drive(self.pipe.run_on_error(ctx, e))
                collect_metrics(self.lit_api)
                err_resp = _make_error_response(cb_add.uid, str(e), headers=_merge_err_headers(ctx, e), origin="internal")
                self._queue_frame(err_resp.SerializeToString())
                return
            if ctx.early is not None:
                # Early return (e.g. cache hit in before_decode_request): respond now,
                # skip prefill entirely.
                self._send_ctx_response(cb_add.uid, ctx)
                return

            state = CBSequence(cb_add.uid, ctx)
            self.active[cb_add.uid] = state

            try:
                self._drive(self.prefill(cb_add.uid, ctx.input, ctx=ctx))
                state.prefilled = True
            except HTTPException as e:
                del self.active[cb_add.uid]
                self._drive(self.pipe.run_on_error(ctx, e))
                collect_metrics(self.lit_api)
                err_resp = _make_error_response(cb_add.uid, e.detail, status_code=e.status_code, error_type=e.error_type, code=e.code, param=e.param, headers=_merge_err_headers(ctx, e), origin=_error_origin(e))
                self._queue_frame(err_resp.SerializeToString())
            except Exception as e:
                self.log.error(
                    "cb prefill failed for %s: %s traceback=%s",
                    cb_add.uid, _format_exc_brief(e), _format_exc_full(e),
                )
                del self.active[cb_add.uid]
                self._drive(self.pipe.run_on_error(ctx, e))
                collect_metrics(self.lit_api)
                err_resp = _make_error_response(cb_add.uid, f"prefill failed: {e}", headers=_merge_err_headers(ctx, e), origin="internal")
                self._queue_frame(err_resp.SerializeToString())

    def _step_once(self):
        with self.lock:
            # Snapshot under the lock; the idle sleep stays OUTSIDE it.
            # Sequences CAN vanish before the work block re-acquires
            # (cb_remove / deadline expiry / prefill failure) — the work
            # block therefore re-filters `ready` against live membership
            # and the completion path pops with a default.
            # Drop sequences whose deadline passed mid-generation —
            # cooperative stop, mirrors streaming's per-chunk check.
            expired = []
            for uid, s in self.active.items():
                rem = s.ctx.deadline_remaining_ms()
                if rem is not None and rem <= 0:
                    expired.append(uid)
            for uid in expired:
                self.active.pop(uid, None)
                self.log.info("cb sequence %s dropped: deadline reached", uid)
            if expired:
                # Expired sequences terminate without a response frame; drain
                # the shared buffer so their reports cannot reach a later one.
                collect_metrics(self.lit_api)
            ready = [s for s in self.active.values() if s.prefilled]
        if not ready:
            return

        with self.lock:
            # Re-filter against live membership: a cb_remove/expiry that
            # landed between the snapshot and this re-acquire must not
            # burn one more step of compute on a removed sequence.
            ready = [s for s in ready if s.uid in self.active]
            if not ready:
                return
            try:
                outputs = self._drive(self.step_fn(ready))
            except HTTPException as e:
                self.log.warning("cb step rejected: %s", e.detail)
                for state in list(self.active.values()):
                    self._drive(self.pipe.run_on_error(state.ctx, e))
                    err_resp = _make_error_response(state.uid, e.detail, status_code=e.status_code, error_type=e.error_type, code=e.code, param=e.param, headers=_merge_err_headers(state.ctx, e), origin=_error_origin(e))
                    self._queue_frame(err_resp.SerializeToString())
                collect_metrics(self.lit_api)
                self.active.clear()
                return
            except Exception as e:
                self.log.error(
                    "cb step error: %s traceback=%s",
                    _format_exc_brief(e), _format_exc_full(e),
                )
                for state in list(self.active.values()):
                    self._drive(self.pipe.run_on_error(state.ctx, e))
                    err_resp = _make_error_response(state.uid, f"step failed: {e}", headers=_merge_err_headers(state.ctx, e), origin="internal")
                    self._queue_frame(err_resp.SerializeToString())
                collect_metrics(self.lit_api)
                self.active.clear()
                return

            completed = []
            for state, token in zip(ready, outputs):
                state.output.append(token)
                # has_finished raising must not escape — the step loop runs on
                # a daemon thread, so an uncaught exception here would kill it
                # and hang every subsequent CB request.
                with request_context(state.ctx.meta):
                    try:
                        finished = self._drive(self.has_finished(state.uid, token, state.output, ctx=state.ctx))
                    except Exception as e:
                        self.log.error("cb has_finished error for %s: %s", state.uid, _format_exc_brief(e))
                        self._drive(self.pipe.run_on_error(state.ctx, e))
                        collect_metrics(self.lit_api)
                        self.active.pop(state.uid, None)
                        self._queue_frame(_make_error_response(
                            state.uid, f"has_finished failed: {e}",
                            headers=_merge_err_headers(state.ctx, e),
                            origin="internal",
                        ).SerializeToString())
                        continue
                if finished:
                    completed.append(state.uid)

            for uid in completed:
                # cb_remove / deadline expiry may have popped the sequence
                # between the ready snapshot and now — skip instead of
                # KeyError (an uncaught exception would kill this daemon
                # step thread and hang every subsequent CB request).
                state = self.active.pop(uid, None)
                if state is None:
                    continue
                state.ctx.output = state.output
                state.ctx.early = None
                # Completion is per-sequence even though the step itself was
                # shared, so bind this sequence's identity for encode logs.
                with request_context(state.ctx.meta):
                    try:
                        self._drive(self.pipe.postprocess(state.ctx))
                        self._send_ctx_response(uid, state.ctx)
                    except HTTPException as e:
                        self.log.warning("cb encode rejected for %s: %s", uid, e.detail)
                        self._drive(self.pipe.run_on_error(state.ctx, e))
                        collect_metrics(self.lit_api)
                        err_resp = _make_error_response(uid, e.detail, status_code=e.status_code, error_type=e.error_type, code=e.code, param=e.param, headers=_merge_err_headers(state.ctx, e), origin=_error_origin(e))
                        self._queue_frame(err_resp.SerializeToString())
                    except Exception as e:
                        self.log.error(
                            "cb encode error for %s: %s traceback=%s",
                            uid, _format_exc_brief(e), _format_exc_full(e),
                        )
                        self._drive(self.pipe.run_on_error(state.ctx, e))
                        collect_metrics(self.lit_api)
                        err_resp = _make_error_response(uid, f"encode failed: {e}", headers=_merge_err_headers(state.ctx, e), origin="internal")
                        self._queue_frame(err_resp.SerializeToString())

    # -- step thread --------------------------------------------------------

    def _handle_inbound(self, item):
        kind, payload = item
        if kind == "add":
            self._handle_add(payload)
        elif kind == "remove":
            # Client disconnect / server-side timeout evicted the pending
            # reply — stop generating for this uid.  Idempotent: an unknown
            # uid (already completed / never added) is a no-op.
            state = self.active.pop(payload, None)
            if state is not None:
                # Removed sequences never produce a response frame; discard
                # their buffered metrics so they cannot leak to a later one.
                collect_metrics(self.lit_api)
                with request_context(state.ctx.meta):
                    self.log.info("cb sequence %s removed by server", payload)
        elif kind == "file_changed":
            # Same hot-reload contract as dispatch workers — run
            # on_file_changed and reply handled=true/false so the server does
            # not stall for file_changed_timeout (default 60s) and then
            # force-restart the version.
            meta = _meta_from_proto(payload.meta) if payload.HasField("meta") else None
            with request_context(meta):
                resp = _handle_file_changed(
                    self.lit_api, payload.uid, payload.file_changed, self.log,
                )
            self._queue_frame(resp.SerializeToString())
        elif kind == "frame":
            self._queue_frame(payload)
        else:
            self.log.warning("cb unknown inbound command: %s", kind)

    def _drain_inbound(self):
        # Stop first, then queued work: once the I/O thread has seen a stop
        # the remaining commands belong to a server that is unloading.
        while not self._stop.is_set():
            try:
                item = self._inbound.get_nowait()
            except queue.Empty:
                return
            try:
                self._handle_inbound(item)
            except Exception as e:
                self.log.error("cb inbound handler error: %s", _format_exc_brief(e))

    def _step_loop(self):
        # The wakeup sender belongs to this thread for its whole lifetime.
        self._setup_wakeup_sender()
        try:
            asyncio.set_event_loop(self.loop)
            while not self._stop.is_set():
                try:
                    self._drain_inbound()
                    if self._stop.is_set():
                        break
                    self._step_once()
                except Exception as e:
                    # A single bad round must not kill the loop; the offending
                    # sequences already received error frames in _step_once.
                    self.log.error("cb step loop error: %s", _format_exc_brief(e))
                if self._stop.is_set():
                    break
                time.sleep(0.001)
        except Exception as e:
            self.log.error("cb step thread crashed: %s", _format_exc_brief(e))
        finally:
            # The loop belongs to this thread: close it here, after the last
            # run_until_complete has returned.  Closing it from the I/O thread
            # would raise "Cannot close a running event loop" and leave the
            # model call running into teardown.
            self._close_loop()
            # Close the sender from its creating thread. The I/O thread falls
            # back to a short poll once this attribute is cleared, so no final
            # wakeup is needed to flush the last queued frames.
            sock = self._wakeup_send
            self._wakeup_send = None
            if sock is not None:
                try:
                    sock.close(0)
                except Exception:
                    pass

    def _close_loop(self):
        loop = self.loop
        if loop.is_closed():
            return
        if loop.is_running():
            # Defensive: only the step thread closes the loop, and only after
            # its last run_until_complete has returned.
            self.log.debug("cb loop close skipped: loop still running")
            return
        try:
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.wait(pending, timeout=1.0))
        except Exception as e:
            self.log.debug("cb loop task cleanup failed: %s", e)
        try:
            loop.close()
        except Exception as e:
            self.log.debug("cb loop close failed: %s", e)
        try:
            asyncio.set_event_loop(None)
        except Exception:
            pass

    # -- outbound queue / wakeup -------------------------------------------

    def _queue_frame(self, frame: bytes, wake: bool = True):
        try:
            self._outbound.put_nowait(frame)
        except queue.Full:
            # Dropping is deliberate: blocking here would deadlock the
            # stop/join handshake while the I/O thread waits for this thread.
            self.log.error("cb outbound queue full; dropping response frame")
            return
        if wake:
            # The wakeup socket is owned by the step thread; an I/O-thread
            # producer (probe / stream error) just lets the loop flush it.
            self._wake_io()

    def _wake_io(self):
        sock = self._wakeup_send
        if sock is None:
            return
        try:
            sock.send(b"", flags=zmq.NOBLOCK)
        except zmq.Again:
            # A wakeup is already queued; the I/O thread will drain the
            # outbound queue on that event.
            pass
        except zmq.ZMQError as e:
            if e.errno != zmq.ETERM:
                self.log.debug("cb wakeup send failed: %s", e)
        except Exception:
            pass

    def _drain_wakeup(self):
        sock = self._wakeup_recv
        if sock is None:
            return
        while True:
            try:
                sock.recv(zmq.NOBLOCK)
            except zmq.Again:
                return
            except zmq.ZMQError:
                return
            except Exception:
                return

    # -- I/O owner thread ---------------------------------------------------

    def _setup_io(self):
        """Install the receiving side of an inproc wakeup PAIR so the I/O
        thread can block while still reacting immediately to step-thread
        responses.

        Only a real ``zmq.Socket`` has a usable context/poller; test doubles
        fall back to ``socket.poll(timeout)``. The sending side is created by
        the step thread (see ``_setup_wakeup_sender``): a ZMQ socket must be
        used only by its creating thread.
        """
        if not isinstance(self.socket, zmq.Socket):
            return
        wake_recv = None
        try:
            ctx = self.socket.context
            endpoint = f"inproc://lite-cb-wakeup-{id(self):x}"
            wake_recv = ctx.socket(zmq.PAIR)
            wake_recv.setsockopt(zmq.LINGER, 0)
            wake_recv.bind(endpoint)
            poller = zmq.Poller()
            poller.register(self.socket, zmq.POLLIN)
            poller.register(wake_recv, zmq.POLLIN)
        except Exception as e:
            self.log.warning("cb wakeup unavailable; polling with timeout: %s", e)
            if wake_recv is not None:
                try:
                    wake_recv.close(0)
                except Exception:
                    pass
            return
        self._zmq_context = ctx
        self._wakeup_endpoint = endpoint
        self._wakeup_recv = wake_recv
        self._poller = poller

    def _setup_wakeup_sender(self):
        """Connect the step-thread half of the wakeup PAIR.

        Runs on the step thread so the sender socket is created, used, and
        closed by one thread. Without it, the I/O thread's short fallback
        poll still drains outbound frames.
        """
        ctx = self._zmq_context
        endpoint = self._wakeup_endpoint
        if ctx is None or endpoint is None:
            return
        sock = None
        try:
            sock = ctx.socket(zmq.PAIR)
            sock.setsockopt(zmq.LINGER, 0)
            sock.connect(endpoint)
        except Exception as e:
            self.log.warning("cb wakeup sender unavailable; polling: %s", e)
            if sock is not None:
                try:
                    sock.close(0)
                except Exception:
                    pass
            return
        self._wakeup_send = sock

    def _teardown_io(self):
        # The context belongs to worker_main and is terminated there; close
        # only the sockets this thread created. The sender was already closed
        # by the step thread.
        sock = self._wakeup_recv
        self._wakeup_recv = None
        if sock is not None:
            try:
                sock.close(0)
            except Exception:
                pass
        self._poller = None
        self._wakeup_endpoint = None
        self._zmq_context = None

    def _enqueue_inbound(self, item):
        # Backpressure: wait for the step thread to drain instead of silently
        # dropping a request the server still awaits.  The step thread always
        # drains inbound work before stepping, so this cannot deadlock with
        # the outbound queue (which never blocks the step thread).
        while not self._stop.is_set():
            try:
                self._inbound.put(item, timeout=0.05)
                return
            except queue.Full:
                if self._step_thread is not None and not self._step_thread.is_alive():
                    self._stop.set()
                    return

    def _recv_request(self):
        """Return the next raw request, or ``None`` when none is ready.

        Never blocks indefinitely: the I/O thread must stay able to flush the
        outbound queue (and notice stop) even when no request arrives.
        """
        if self._poller is not None:
            # A frame stuck behind a slow reader, or a not-yet-connected (or
            # already closed) wakeup sender, is retried on the short cadence
            # instead of waiting a full wakeup interval.
            timeout = (
                self._IO_FALLBACK_POLL_MS
                if self._pending_send or self._wakeup_send is None
                else self._IO_POLL_WITH_WAKEUP_MS
            )
            events = dict(self._poller.poll(timeout))
            if self._wakeup_recv is not None and events.get(self._wakeup_recv):
                self._drain_wakeup()
            if not (events.get(self.socket, 0) & zmq.POLLIN):
                return None
            return self.socket.recv(zmq.NOBLOCK)
        poll = getattr(self.socket, "poll", None)
        if poll is not None:
            if not (poll(self._IO_FALLBACK_POLL_MS) & zmq.POLLIN):
                return None
            return self.socket.recv()
        # No poll capability (bare double): try non-blocking so outbound work
        # still drains; a double that ignores NOBLOCK falls back to recv().
        try:
            return self.socket.recv(zmq.NOBLOCK)
        except (zmq.Again, BlockingIOError):
            time.sleep(0.001)
            return None
        except TypeError:
            return self.socket.recv()

    def _flush_outbound(self):
        while True:
            if not self._pending_send:
                try:
                    self._pending_send.append(self._outbound.get_nowait())
                except queue.Empty:
                    return
            frame = self._pending_send[0]
            try:
                try:
                    self.socket.send(frame, zmq.NOBLOCK)
                except TypeError:
                    # Doubles whose send() predates the flags argument.
                    self.socket.send(frame)
            except zmq.Again:
                return
            except zmq.ZMQError as e:
                if e.errno == zmq.ETERM:
                    self._stop.set()
                    return
                self.log.error("cb response send failed: %s", e)
            except Exception as e:
                self.log.error("cb response send failed: %s", e)
            self._pending_send.popleft()

    def _dispatch_request(self, raw: bytes):
        try:
            request = Request()
            request.ParseFromString(raw)
        except Exception as e:
            self.log.warning("cb protobuf parse error: %s", e)
            return

        if request.HasField("stop"):
            # Graceful stop (server unload / shutdown): stop generation, let
            # run() join the step thread, then return so worker_main's finally
            # fires _run_teardown (LitAPI.teardown + lifecycle hooks).
            self._stop.set()
            return

        if request.HasField("single"):
            # Health probe — reply Ok directly; a probe must not prefill a
            # fake CB sequence (each one otherwise burns a full prefill +
            # generation).  This path never touches model state, so the I/O
            # thread can answer it even while a long step is running.
            if request.HasField("meta") and _is_health_probe(
                _meta_from_proto(request.meta)
            ):
                probe_resp = Response(
                    uid=request.uid,
                    single=SingleResponse(
                        data=b"{}", status=_make_status(True),
                    ),
                )
                self._queue_frame(probe_resp.SerializeToString(), wake=False)
                return
            # Route standard SingleRequest through CB pipeline.
            cb_add = CBAddRequest()
            cb_add.uid = request.uid
            cb_add.data = request.single.data
            if request.HasField("meta"):
                cb_add.meta.CopyFrom(request.meta)
            self._enqueue_inbound(("add", cb_add))
        elif request.HasField("batch"):
            # Same-version cores dispatch single requests to CB workers, so
            # this shape only arrives from a mixed-version core or a dispatch
            # regression. A CB worker cannot consume protocol Batch items;
            # answer each item explicitly so no waiter hangs until its
            # deadline. "internal" origin keeps the core from scoring this as
            # a sick worker and ejecting it (only None/"worker" count there).
            message = (
                "continuous-batching worker received a batch request; "
                "the server must dispatch single requests"
            )
            resp = Response(
                uid=request.uid,
                batch=BatchResponse(items=[
                    BatchItemResponse(
                        uid=item.uid,
                        data=b"",
                        status=_make_status(False, message),
                        status_code=501,
                        error_origin="internal",
                    )
                    for item in request.batch.items
                ]),
            )
            self._queue_frame(resp.SerializeToString(), wake=False)
        elif request.HasField("cb_remove"):
            self._enqueue_inbound(("remove", request.cb_remove.uid))
        elif request.HasField("cancel"):
            # A cancelled generation is dropped from the active set exactly
            # like an explicit remove; the step loop stops extending it. The
            # reason is advisory only.
            CANCEL_REGISTRY.cancel(request.uid)
            self._enqueue_inbound(("remove", request.uid))
        elif request.HasField("stream"):
            # CB workers do not serve streams — answer stream opens with an
            # explicit terminal error instead of swallowing (the client
            # otherwise hangs until its own deadline).  Late chunk/close/cancel
            # frames for a stream that never opened are ignored: the server
            # drops the route on the terminal error.
            if request.stream.HasField("open"):
                self._queue_frame(
                    _make_stream_error(
                        request.stream.stream_id,
                        "continuous_batching model does not support streaming",
                        error_type="not_implemented",
                    ).SerializeToString(),
                    wake=False,
                )
        elif request.HasField("file_changed"):
            self._enqueue_inbound(("file_changed", request))

    def _io_loop(self):
        while not self._stop.is_set():
            if self._step_thread is not None and not self._step_thread.is_alive():
                self.log.error("cb step thread exited unexpectedly")
                break
            self._flush_outbound()
            if self._stop.is_set():
                break
            try:
                req_bytes = self._recv_request()
            except zmq.Again:
                # Spurious readiness (e.g. another poller raced us).
                continue
            except zmq.ZMQError as e:
                if e.errno == zmq.ETERM:
                    break
                self.log.warning("cb recv error: %s", e)
                continue
            except Exception as e:
                self.log.warning("cb recv error: %s", e)
                continue
            if req_bytes is None:
                continue
            self._dispatch_request(req_bytes)

    def run(self):
        self._setup_io()
        step_thread = threading.Thread(target=self._step_loop, name="cb-step", daemon=True)
        self._step_thread = step_thread
        started = False
        try:
            step_thread.start()
            started = True
            self._io_loop()
        finally:
            self._stop.set()
            if started:
                # No timeout: the caller's teardown must not run while a
                # model call is still executing.  A genuinely hung model is
                # reaped by the server's worker_kill_timeout SIGKILL.
                step_thread.join()
                # Already-generated responses that the step thread queued
                # before observing the stop are still delivered.
                self._flush_outbound()
            else:
                self._close_loop()
            self._teardown_io()


def run_cb_loop(lit_api: LitAPI, socket: zmq.Socket, model_name: str, log):
    """Start the continuous batching loop (see :class:`CBLoop`).

    ``model_name`` is accepted for historical call-signature compatibility
    but unused.
    """
    CBLoop(lit_api, socket, log).run()
