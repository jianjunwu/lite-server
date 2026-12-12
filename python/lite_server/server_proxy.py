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
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

from lite_server import _json
from lite_server.context import current_request

# Registry lookups should resolve fast; inference may legitimately take long
# (LLM generation) — the Rust side still bounds it by server.timeout.
REGISTRY_TIMEOUT_S = 10.0
INFER_TIMEOUT_S = 600.0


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


def _request_json(url: str, *, payload: Any = None, timeout: float) -> Any:
    """JSON GET (payload=None) or POST over stdlib urllib.

    Raises :class:`ServerProxyError` on HTTP errors and connection failures —
    never leaks ``urllib`` exception types to handler code.
    """
    data = None if payload is None else _json.dumps(payload)
    req = urllib.request.Request(url, data=data)
    for key, value in _propagation_headers().items():
        req.add_header(key, value)
    if data is not None:
        req.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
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
        body = e.read().decode(errors="replace")[:500]
        raise ServerProxyError(
            f"server returned {e.code} for {url}: {body}", status_code=e.code
        ) from e
    except (urllib.error.URLError, OSError) as e:
        raise ServerProxyError(f"server unreachable at {url}: {e}") from e


def _request_text(url: str, *, timeout: float) -> str:
    """Plain-text GET over stdlib urllib; same error policy as _request_json."""
    req = urllib.request.Request(url)
    for key, value in _propagation_headers().items():
        req.add_header(key, value)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode()
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")[:500]
        raise ServerProxyError(
            f"server returned {e.code} for {url}: {body}", status_code=e.code
        ) from e
    except (urllib.error.URLError, OSError) as e:
        raise ServerProxyError(f"server unreachable at {url}: {e}") from e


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
        return await asyncio.to_thread(
            _request_json, url, payload=input_data, timeout=timeout)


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
