"""HTTP response classes for lite-server.

Provides a response model that matches Starlette's Response feature set
while remaining independent of any ASGI/web framework.
"""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, AsyncIterator


# ---------------------------------------------------------------------------
# BackgroundTask
# ---------------------------------------------------------------------------

class BackgroundTask:
    """A function to run after the response has actually been sent.

    Async callables are awaited.  Sync callables run on a worker thread so a
    slow background function never blocks the worker event loop (the same
    off-loop convention as sync route handlers).
    """

    def __init__(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
        self.func = func
        self.args = args
        self.kwargs = kwargs

    async def __call__(self) -> Any:
        if inspect.iscoroutinefunction(self.func):
            return await self.func(*self.args, **self.kwargs)
        result = await asyncio.to_thread(self.func, *self.args, **self.kwargs)
        # A sync callable may still return a coroutine (a sync wrapper around
        # an async inner, or an object with async __call__).
        if inspect.isawaitable(result):
            return await result
        return result


async def _run_background_task(background: Any, log: Any) -> None:
    """Run a response's background task after its bytes reached ``send``.

    Only called once the send succeeded, so a failed/cancelled send never
    runs it.  Exceptions are isolated and logged: the response is already on
    the wire and must not be turned into a failure by post-send work.
    """
    if background is None:
        return
    try:
        if not isinstance(background, BackgroundTask):
            if not callable(background):
                return
            background = BackgroundTask(background)
        result = background()
        if inspect.isawaitable(result):
            await result
    except asyncio.CancelledError:
        raise
    except Exception as e:
        # One short line: the response is already sent, so this is never a
        # request failure — log the locator without a multi-line traceback.
        if log is not None:
            log.warning("response background task failed: %s: %s",
                        type(e).__name__, e)


# ---------------------------------------------------------------------------
# Cookie helpers
# ---------------------------------------------------------------------------

def _render_cookie(
    key: str,
    value: str = "",
    *,
    max_age: int | None = None,
    expires: str | None = None,
    path: str = "/",
    domain: str | None = None,
    secure: bool = False,
    httponly: bool = False,
    samesite: str | None = "lax",
    partitioned: bool = False,
) -> str:
    cookie = f"{key}={value or ''}"
    if max_age is not None:
        cookie += f"; Max-Age={max_age}"
    if expires is not None:
        cookie += f"; Expires={expires}"
    if path:
        cookie += f"; Path={path}"
    if domain:
        cookie += f"; Domain={domain}"
    if secure:
        cookie += "; Secure"
    if httponly:
        cookie += "; HttpOnly"
    if samesite:
        cookie += f"; SameSite={samesite.capitalize()}"
    if partitioned:
        cookie += "; Partitioned"
    return cookie


def _delete_cookie_header(
    key: str,
    *,
    path: str = "/",
    domain: str | None = None,
    secure: bool = False,
    httponly: bool = False,
    samesite: str | None = "lax",
) -> str:
    return _render_cookie(
        key,
        value="",
        max_age=0,
        expires="Thu, 01 Jan 1970 00:00:00 GMT",
        path=path,
        domain=domain,
        secure=secure,
        httponly=httponly,
        samesite=samesite,
    )


# ---------------------------------------------------------------------------
# Response
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class Response:
    """HTTP response with full control over status, headers, and media type.

    Return this from a LitAPI hook or route handler to control the
    full HTTP response sent to the client.
    """

    content: Any = None
    status_code: int = 200
    headers: dict[str, str] = field(default_factory=dict)
    media_type: str = "application/json"
    background: BackgroundTask | None = None

    _cookie_headers: list[tuple[str, str]] = field(default_factory=list, init=False, repr=False)

    def set_cookie(
        self,
        key: str,
        value: str = "",
        *,
        max_age: int | None = None,
        expires: str | None = None,
        path: str = "/",
        domain: str | None = None,
        secure: bool = False,
        httponly: bool = False,
        samesite: str | None = "lax",
        partitioned: bool = False,
    ) -> None:
        """Set a Set-Cookie header on the response."""
        cookie_str = _render_cookie(
            key,
            value=value,
            max_age=max_age,
            expires=expires,
            path=path,
            domain=domain,
            secure=secure,
            httponly=httponly,
            samesite=samesite,
            partitioned=partitioned,
        )
        self._cookie_headers.append(("set-cookie", cookie_str))

    def delete_cookie(
        self,
        key: str,
        *,
        path: str = "/",
        domain: str | None = None,
        secure: bool = False,
        httponly: bool = False,
        samesite: str | None = "lax",
    ) -> None:
        """Remove a cookie by setting its expiry in the past."""
        cookie_str = _delete_cookie_header(
            key,
            path=path,
            domain=domain,
            secure=secure,
            httponly=httponly,
            samesite=samesite,
        )
        self._cookie_headers.append(("set-cookie", cookie_str))


# ---------------------------------------------------------------------------
# Response subclasses
# ---------------------------------------------------------------------------

class JSONResponse(Response):
    """Response with ``application/json`` media type."""

    def __init__(
        self,
        content: Any = None,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        background: BackgroundTask | None = None,
    ) -> None:
        super().__init__(
            content=content,
            status_code=status_code,
            headers=headers or {},
            media_type="application/json",
            background=background,
        )


class HTMLResponse(Response):
    """Response with ``text/html`` media type."""

    def __init__(
        self,
        content: Any = None,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        background: BackgroundTask | None = None,
    ) -> None:
        super().__init__(
            content=content,
            status_code=status_code,
            headers=headers or {},
            media_type="text/html",
            background=background,
        )


class PlainTextResponse(Response):
    """Response with ``text/plain`` media type."""

    def __init__(
        self,
        content: Any = None,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        background: BackgroundTask | None = None,
    ) -> None:
        super().__init__(
            content=content,
            status_code=status_code,
            headers=headers or {},
            media_type="text/plain",
            background=background,
        )


class RedirectResponse(Response):
    """Redirect response (302 by default) with a Location header."""

    def __init__(
        self,
        url: str,
        status_code: int = 302,
        headers: dict[str, str] | None = None,
    ) -> None:
        hdrs = headers or {}
        hdrs["location"] = url
        super().__init__(
            content=b"",
            status_code=status_code,
            headers=hdrs,
            media_type="text/plain",
        )


class FileResponse(Response):
    """Stream a file asynchronously to the client.

    The file transfer is handled by the Rust HTTP layer.  This class
    signals the intent; the actual file streaming happens server-side
    without blocking the Python worker.
    """

    def __init__(
        self,
        path: str,
        filename: str | None = None,
        media_type: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        import os

        if filename is None:
            filename = os.path.basename(path)

        if media_type is None:
            import mimetypes
            media_type, _ = mimetypes.guess_type(path)
            if media_type is None:
                media_type = "application/octet-stream"

        hdrs = {
            "content-disposition": f'attachment; filename="{filename}"',
        }
        if headers:
            hdrs.update(headers)

        super().__init__(
            content=b"",
            status_code=200,
            headers=hdrs,
            media_type=media_type,
        )
        self._file_path = path

    @property
    def file_path(self) -> str:
        return self._file_path


class StreamingResponse(Response):
    """Streaming response for SSE (Server-Sent Events).

    Maps to lite-server's existing server-side streaming mechanism.
    The content should be an async iterator or sync iterator yielding
    chunks.
    """

    def __init__(
        self,
        content: Iterator[Any] | AsyncIterator[Any],
        media_type: str = "text/event-stream",
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        background: BackgroundTask | None = None,
    ) -> None:
        super().__init__(
            content=content,
            status_code=status_code,
            headers=headers or {},
            media_type=media_type,
            background=background,
        )


def encode_tensor(arr) -> Response:
    """Encode a numpy ndarray (or torch tensor) as a binary Response.

    The worker wire format carries a single opaque bytes payload, so a tensor
    goes out as raw (contiguous) bytes with shape/dtype riding in headers:

      content                  = arr.tobytes()
      media_type               = "application/octet-stream"
      x-tensor-dtype (header)  = arr.dtype.str   (e.g. "<f4")
      x-tensor-shape (header)  = "d1,d2,..."     (e.g. "2,3")

    The client restores with::

      np.frombuffer(body, dtype=np.dtype(resp.headers["x-tensor-dtype"])) \\
        .reshape(tuple(int(d) for d in resp.headers["x-tensor-shape"].split(",")))

    torch tensors are accepted by duck-typing (``detach().cpu().numpy()``);
    no numpy/torch import is required by this helper itself. Pair with the
    server's unary binary passthrough: a non-JSON media_type forwards
    ``content`` verbatim, so no base64/JSON-text inflation is paid.

    Raises ``ValueError`` for 0-d tensors: the comma-separated shape header
    cannot express an empty shape, so ``reshape`` the array to ``(1)``
    first.
    """
    if hasattr(arr, "detach"):  # torch tensor (or duck-typed equivalent)
        arr = arr.detach().cpu().numpy()
    if not arr.shape:
        raise ValueError(
            "encode_tensor: 0-d tensors (shape ()) have no dims to carry in "
            "the x-tensor-shape header; reshape to (1,) before encoding"
        )
    dtype = arr.dtype.str
    shape = ",".join(str(d) for d in arr.shape)
    return Response(
        content=arr.tobytes(),
        media_type="application/octet-stream",
        headers={"x-tensor-dtype": dtype, "x-tensor-shape": shape},
    )
