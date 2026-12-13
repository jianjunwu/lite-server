"""Server proxy for @route handlers (``ctx.server``).

Route handlers run inside the model worker and reach the hosting Rust server
over loopback HTTP (the worker receives the server's HTTP address via
``--server-http`` at spawn). Two capabilities:

- ``registry`` — live view of loaded models (``GET /v2/models``)
- ``inference`` — cross-model inference (``POST /v2/models/<m>/infer``)
- ``metrics`` — scalar metric lookups (``GET /metrics``, Prometheus format)

Remote admin ops (``load_model`` / ``unload_model``) stay unimplemented
stubs.

Transport is stdlib ``urllib`` — no extra runtime dependency. Sync route
handlers run on a worker thread (``asyncio.to_thread`` in
``Pipeline.run_route``), so the blocking registry/metrics calls are safe;
the async ``inference.infer`` offloads the same way.
"""

from __future__ import annotations

import asyncio
import http.client
import os
import socket
import threading
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

from lite_server import _json
from lite_server.context import current_request, current_route_cancel

# Registry lookups should resolve fast; inference may legitimately take long
# (LLM generation) — the Rust side still bounds it by server.timeout.
REGISTRY_TIMEOUT_S = 10.0
INFER_TIMEOUT_S = 600.0

# Cross-model inference gets its own bounded pool. Using the loop's default
# executor would let cancelled calls (whose socket can only be torn down from
# the loop) pin a thread for up to INFER_TIMEOUT_S, and enough of them would
# starve every other ``asyncio.to_thread`` user, sync route handlers included.
# Eight concurrent loopback calls cover typical route-level fan-out; the bound
# caps how many slots a cancellation can hold until its abort lands.
#
# Created lazily and cleared by :func:`shutdown_infer_executor`, so worker
# teardown can stop the pool without breaking a later in-process use.
_INFER_EXECUTOR: ThreadPoolExecutor | None = None
_INFER_EXECUTOR_LOCK = threading.Lock()

# Poll interval for the route-cancel watcher. Small enough that a cancelled
# request aborts promptly, large enough not to spin; the watcher's done event
# lets it exit as soon as the call finishes normally.
_CANCEL_POLL_INTERVAL_S = 0.05

# The core injects a per-worker secret at spawn; loopback calls present it so
# @route handlers keep working when access-control keys are configured. The
# token is read per call, not cached at import, so a re-exec'd worker and
# in-process tests see the current value.
_WORKER_TOKEN_ENV = "LITESERVER_WORKER_TOKEN"
_WORKER_TOKEN_HEADER = "x-lite-worker-token"

# The core and the worker share a host, so these calls are loopback traffic and
# must never be sent through an environment/system HTTP proxy: a proxy turns a
# local call into a failed round trip. ``ProxyHandler({})`` makes this dedicated
# opener ignore ``http_proxy``/``https_proxy``/``all_proxy`` without touching
# process-global urllib state.
_LOOPBACK_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _get_infer_executor() -> ThreadPoolExecutor:
    """Return the process-global inference pool, creating it on first use."""
    global _INFER_EXECUTOR
    with _INFER_EXECUTOR_LOCK:
        executor = _INFER_EXECUTOR
        if executor is None:
            executor = ThreadPoolExecutor(
                max_workers=8, thread_name_prefix="server-proxy-infer",
            )
            _INFER_EXECUTOR = executor
        return executor


def shutdown_infer_executor() -> None:
    """Stop the inference pool during worker teardown.

    ``wait=False``/``cancel_futures=True`` bounds worker exit even if a
    loopback call is still finishing. Idempotent, and the pool is recreated
    lazily, so in-process tests can tear a worker down and still use the
    proxy afterwards.
    """
    global _INFER_EXECUTOR
    with _INFER_EXECUTOR_LOCK:
        executor = _INFER_EXECUTOR
        _INFER_EXECUTOR = None
    if executor is not None:
        executor.shutdown(wait=False, cancel_futures=True)


class ServerProxyError(RuntimeError):
    """The hosting server returned a non-2xx response or was unreachable."""

    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


def _propagation_headers() -> dict[str, str]:
    """Correlation headers for a loopback call, from the bound request.

    ``x-client-request-id`` is what the HTTP ingress reads to adopt the
    originating request id; ``x-request-id`` is the documented response-side
    name and is sent too for gateways/proxies that key on it. The validated
    ``traceparent``/``tracestate`` forward the W3C trace context unchanged.
    """
    snapshot = current_request()
    if snapshot is None:
        return {}
    headers: dict[str, str] = {}
    if snapshot.request_id:
        headers["x-request-id"] = snapshot.request_id
        headers["x-client-request-id"] = snapshot.request_id
    if snapshot.traceparent:
        headers["traceparent"] = snapshot.traceparent
    if snapshot.tracestate:
        headers["tracestate"] = snapshot.tracestate
    return headers


def _auth_headers() -> dict[str, str]:
    """Worker credential for a loopback call, when the core provisioned one.

    The token is a secret: it belongs only in this header and must never be
    logged, placed in a URL/query, or embedded in an error message. An absent
    or empty value means no credential (e.g. a worker started without
    access-control keys), so the header is omitted entirely.
    """
    token = os.environ.get(_WORKER_TOKEN_ENV)
    if not token:
        return {}
    return {_WORKER_TOKEN_HEADER: token}


def _loopback_headers() -> dict[str, str]:
    """Correlation plus worker-auth headers for a loopback call."""
    headers = _propagation_headers()
    headers.update(_auth_headers())
    return headers


def _open_loopback(req: urllib.request.Request, timeout: float):
    """Open a loopback request, bypassing any environment-configured proxy."""
    return _LOOPBACK_OPENER.open(req, timeout=timeout)


def _request_json(url: str, *, payload: Any = None, timeout: float) -> Any:
    """JSON GET (payload=None) or POST over stdlib urllib.

    Raises :class:`ServerProxyError` on HTTP errors and connection failures —
    never leaks ``urllib`` exception types to handler code.
    """
    data = None if payload is None else _json.dumps(payload)
    req = urllib.request.Request(url, data=data)
    for key, value in _loopback_headers().items():
        req.add_header(key, value)
    if data is not None:
        req.add_header("content-type", "application/json")
    try:
        with _open_loopback(req, timeout) as resp:
            body = resp.read()
            try:
                return _json.loads(body)
            except ValueError as e:
                raise ServerProxyError(
                    f"server returned a non-JSON 2xx body for {url}: "
                    f"{body[:200]!r}",
                    status_code=resp.status,
                ) from e
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode(errors="replace")[:500]
        finally:
            # HTTPError wraps a live socket; close it now instead of relying
            # on GC, since the exception chain keeps it reachable for the rest
            # of the handler.
            e.close()
        raise ServerProxyError(
            f"server returned {e.code} for {url}: {body}", status_code=e.code
        ) from e
    except (urllib.error.URLError, OSError) as e:
        raise ServerProxyError(f"server unreachable at {url}: {e}") from e


def _request_text(url: str, *, timeout: float) -> str:
    """Plain-text GET over stdlib urllib; same error policy as _request_json."""
    req = urllib.request.Request(url)
    for key, value in _loopback_headers().items():
        req.add_header(key, value)
    try:
        with _open_loopback(req, timeout) as resp:
            return resp.read().decode()
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode(errors="replace")[:500]
        finally:
            # See _request_json: do not let the exception chain pin the
            # HTTPError's socket until GC.
            e.close()
        raise ServerProxyError(
            f"server returned {e.code} for {url}: {body}", status_code=e.code
        ) from e
    except (urllib.error.URLError, OSError) as e:
        raise ServerProxyError(f"server unreachable at {url}: {e}") from e


def _new_http_connection(url: str, timeout: float):
    """Build a loopback HTTP connection plus the request path for *url*."""
    parts = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(
        parts.hostname, parts.port or 80, timeout=timeout)
    path = parts.path or "/"
    if parts.query:
        path = f"{path}?{parts.query}"
    return conn, path


def _abort_http_connection(conn: http.client.HTTPConnection) -> None:
    """Tear the socket down from the event loop so a worker thread blocked in
    ``getresponse()`` returns immediately instead of waiting out its timeout."""
    sock = getattr(conn, "sock", None)
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
    try:
        conn.close()
    except Exception:
        pass


def _infer_json_over_http(
    conn: http.client.HTTPConnection,
    path: str,
    url: str,
    payload: Any,
    propagation_headers: dict[str, str],
    cancelled: threading.Event,
) -> Any:
    """POST *payload* over *conn* and decode the JSON reply.

    Same error contract as :func:`_request_json` (``ServerProxyError`` on HTTP
    errors, unreachable peers, and non-JSON 2xx bodies). The explicit
    connection exists so the awaiting task's cancellation can abort the
    in-flight socket.
    """
    if cancelled.is_set():
        raise ServerProxyError(f"inference request cancelled before send: {url}")
    data = _json.dumps(payload)
    # Captured on the loop thread: the executor thread has no request context.
    headers = dict(propagation_headers)
    headers["content-type"] = "application/json"
    headers["content-length"] = str(len(data))
    try:
        conn.connect()
        if cancelled.is_set():
            raise ServerProxyError(f"inference request cancelled before send: {url}")
        conn.request("POST", path, body=data, headers=headers)
        resp = conn.getresponse()
        body = resp.read()
    except (OSError, http.client.HTTPException) as e:
        raise ServerProxyError(f"server unreachable at {url}: {e}") from e
    finally:
        try:
            conn.close()
        except Exception:
            pass
    if not 200 <= resp.status < 300:
        text = body.decode(errors="replace")[:500]
        raise ServerProxyError(
            f"server returned {resp.status} for {url}: {text}",
            status_code=resp.status,
        )
    try:
        return _json.loads(body)
    except ValueError as e:
        raise ServerProxyError(
            f"server returned a non-JSON 2xx body for {url}: {body[:200]!r}",
            status_code=resp.status,
        ) from e


def _parse_prometheus(text: str) -> List[tuple]:
    """Parse the Prometheus text exposition format.

    Returns ``[(name, labels, value), ...]`` for every sample line; comment
    (``#``) and blank lines are skipped, malformed samples ignored. Label
    values are unquoted but not unescaped (the server's own metrics don't
    escape)."""
    samples = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        head, _, rest = line.partition(" ")
        try:
            value = float(rest.split()[0])
        except (ValueError, IndexError):
            continue
        if "{" in head:
            name, _, label_str = head.partition("{")
            labels = {}
            for part in label_str.rstrip("}").split(","):
                k, _, v = part.partition("=")
                labels[k] = v.strip('"')
        else:
            name, labels = head, {}
        samples.append((name, labels, value))
    return samples


class RegistryProxy:
    """Proxy for ``server.registry`` — live queries, no caching."""

    def __init__(self, base_url: str):
        self._base_url = base_url

    def list_loaded(self) -> List[dict]:
        """All loaded model versions: ``[{"name", "version", "status",
        "model_type", "workers"}, ...]``."""
        data = _request_json(
            f"{self._base_url}/v2/models", timeout=REGISTRY_TIMEOUT_S)
        return data.get("models", [])

    def get(self, name: str) -> Optional[dict]:
        """First loaded entry for *name*, or ``None``."""
        for m in self.list_loaded():
            if m.get("name") == name:
                return m
        return None


class InferenceProxy:
    """Proxy for cross-model inference from a route handler."""

    def __init__(self, base_url: str, model_name: str, version: str):
        self._base_url = base_url
        self._model_name = model_name
        self._version = version

    async def infer(
        self,
        model_name: str,
        input_data: Any,
        version: str | None = None,
        timeout: float = INFER_TIMEOUT_S,
    ) -> Any:
        """Run inference on another model; returns the model's JSON output.

        Raises ``ValueError`` when the target is the handler's own
        model+version: a route handler occupies its worker, so self-inference
        would deadlock with a single worker. Use a direct method call for
        own-model logic instead.
        """
        if model_name == self._model_name and (
            version is None or version == self._version
        ):
            raise ValueError(
                f"self-inference of {model_name!r} from a route handler would "
                f"deadlock (the handler occupies its worker) — call a "
                f"different model/version or use a direct method call"
            )
        path = f"/v2/models/{model_name}"
        if version is not None:
            path += f"/versions/{version}"
        url = f"{self._base_url}{path}/infer"
        route_cancel = current_route_cancel()
        if route_cancel is not None and route_cancel.is_cancelled():
            raise asyncio.CancelledError()
        conn, request_path = _new_http_connection(url, timeout)
        # Assembled on the loop thread, which owns the request context; the
        # executor thread only needs the finished header dict.
        propagation_headers = _loopback_headers()
        cancelled = threading.Event()
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(
            _get_infer_executor(), _infer_json_over_http,
            conn, request_path, url, input_data, propagation_headers, cancelled,
        )
        if route_cancel is None:
            try:
                return await future
            except asyncio.CancelledError:
                # The executor thread cannot be interrupted, but aborting the
                # socket makes the blocking HTTP call return now.
                cancelled.set()
                _abort_http_connection(conn)
                raise

        # A route request was cancelled while a synchronous handler is blocked
        # inside ``asyncio.run(infer(...))``: the outer task cancellation
        # cannot reach this nested loop or the executor thread. Watch the
        # route-cancel signal and abort the socket so both return promptly.
        done = threading.Event()

        def _watch_route_cancel() -> None:
            while not done.wait(_CANCEL_POLL_INTERVAL_S):
                if route_cancel.is_cancelled():
                    cancelled.set()
                    _abort_http_connection(conn)
                    return

        watcher = threading.Thread(
            target=_watch_route_cancel,
            name="server-proxy-cancel-watch",
            daemon=True,
        )
        watcher.start()
        try:
            result = await future
        except asyncio.CancelledError:
            cancelled.set()
            _abort_http_connection(conn)
            raise
        except ServerProxyError:
            if route_cancel.is_cancelled():
                # The abort above makes the blocking read fail; present the
                # caller with cancellation rather than a transport error.
                raise asyncio.CancelledError() from None
            raise
        finally:
            # Let the watcher exit without polling forever; this also keeps
            # it from outliving a normal completion.
            done.set()
        if route_cancel.is_cancelled():
            raise asyncio.CancelledError()
        return result


class MetricsProxy:
    """Proxy for ``server.metrics`` — scrapes the server's ``/metrics``
    endpoint (Prometheus text format) over loopback HTTP."""

    def __init__(self, base_url: str):
        self._base_url = base_url

    def query(self, name: str, **labels) -> Optional[float]:
        """Current value of metric *name*, or ``None`` when absent.

        With ``**labels``, returns the first sample whose label set matches
        (exact value equality on each given label). Suited to counters and
        gauges; histograms are exposed as separate ``<name>_bucket`` /
        ``_sum`` / ``_count`` samples. Scrapes are live — no caching."""
        text = _request_text(
            f"{self._base_url}/metrics", timeout=REGISTRY_TIMEOUT_S)
        want = {k: str(v) for k, v in labels.items()}
        for m_name, m_labels, value in _parse_prometheus(text):
            if m_name != name:
                continue
            if all(m_labels.get(k) == v for k, v in want.items()):
                return value
        return None


class ServerProxy:
    """Proxy for the hosting Rust server, scoped to one model version."""

    def __init__(self, base_url: str, model_name: str, version: str):
        self._base_url = base_url.rstrip("/")
        self._model_name = model_name
        self._version = version
        self._registry = RegistryProxy(self._base_url)
        self._metrics = MetricsProxy(self._base_url)
        self._inference = InferenceProxy(self._base_url, model_name, version)

    @classmethod
    def for_model(cls, base_url: str, model_name: str, version: str) -> "ServerProxy":
        return cls(base_url, model_name, version)

    @property
    def registry(self) -> RegistryProxy:
        return self._registry

    @property
    def metrics(self) -> MetricsProxy:
        return self._metrics

    @property
    def inference(self) -> InferenceProxy:
        return self._inference

    def load_model(self, name: str, version: str) -> None:
        """Trigger model load via the admin API (stub)."""
        raise NotImplementedError("Remote load_model not yet implemented")

    def unload_model(self, name: str) -> None:
        """Trigger model unload via the admin API (stub)."""
        raise NotImplementedError("Remote unload_model not yet implemented")
