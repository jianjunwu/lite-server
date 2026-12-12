"""FastAPI app assembly: auth guard, instance CRUD, proxy, SPA static."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.staticfiles import StaticFiles

from . import auth as auth_module
from . import proxy as proxy_module
from . import registry as registry_module

_logger = logging.getLogger("lite_server.webui")

SECURITY_HEADERS = {
    # antd is CSS-in-JS and injects <style> at runtime, hence style-src
    # 'unsafe-inline'; the bundle itself has no inline scripts.
    "content-security-policy": (
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; font-src 'self' data:; connect-src 'self'; "
        "object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"
    ),
    "x-content-type-options": "nosniff",
    "x-frame-options": "DENY",
    "referrer-policy": "same-origin",
}


class _SpaFiles(StaticFiles):
    """Static files with SPA fallback: unknown non-API GET paths serve index.html."""

    async def get_response(self, path: str, scope):
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as exc:
            # API paths must surface a real 404 (JSON via FastAPI's handler),
            # never the SPA shell. The bare `api` path (no trailing slash) is
            # an API path too.
            if (exc.status_code == 404 and scope["method"] == "GET"
                    and path != "api" and not path.startswith("api/")):
                return await super().get_response("index.html", scope)
            raise


@asynccontextmanager
async def _lifespan(app: FastAPI):
    yield
    # Each close is exception-isolated: one stuck pool must not skip the
    # remaining clients (or the auth store below) during shutdown.
    for name in ("http", "http_long", "http_stream"):
        try:
            await getattr(app.state, name).aclose()
        except Exception:
            _logger.warning("%s client close failed during shutdown", name, exc_info=True)
    # Checkpoint/close the auth SQLite (WAL) on clean shutdown. Tolerant: a
    # broken store must not turn shutdown into an error.
    store = getattr(app.state, "user_store", None)
    if store is not None:
        try:
            store.close()
        except Exception:
            _logger.warning("auth store close failed during shutdown", exc_info=True)


def build_app(registry, *, web_dist=None, user_store=None, auth_enabled: bool = True,
              unary_timeout: float = 60.0, config_patch_timeout: float = 600.0,
              stream_max_connections: int = 500) -> FastAPI:
    app = FastAPI(lifespan=_lifespan)
    app.state.registry = registry

    @app.exception_handler(auth_module.RequestBodyTooLarge)
    async def _request_body_too_large(request, exc):
        return JSONResponse({"error": "request_body_too_large"}, status_code=413)

    # trust_env=False: instance forwarding must not honor system/env proxy
    # settings (the Node BFF's undici client does not either).
    # Three clients: bounded for unary calls, long-timeout for config PATCH,
    # unbounded read for SSE streams and file transfers.
    app.state.http = httpx.AsyncClient(
        timeout=httpx.Timeout(unary_timeout, connect=10.0), trust_env=False
    )
    # Config PATCH waits for a synchronous reload_model on the instance,
    # which is minute-scale for large models; bounding it by unary_timeout
    # would misreport a successful write+reload as 502 instance_unreachable.
    app.state.http_long = httpx.AsyncClient(
        timeout=httpx.Timeout(config_patch_timeout, connect=10.0), trust_env=False
    )
    # Each SSE stream or file transfer pins one upstream connection for its
    # lifetime, so the pool must cover the expected concurrent transfer load
    # (httpx's default of 100 would queue new streams). Each active stream
    # also costs 2 fds (browser + upstream): raise ulimit -n accordingly.
    # read=300 bounds idle gaps so a half-open upstream (TCP alive, zero
    # bytes) cannot pin a pool slot forever; steady streams are unaffected.
    # pool=60 surfaces pool saturation as an error instead of an infinite
    # queue.
    app.state.http_stream = httpx.AsyncClient(
        timeout=httpx.Timeout(None, connect=10.0, read=300.0, pool=60.0),
        trust_env=False,
        limits=httpx.Limits(max_connections=stream_max_connections),
    )

    if user_store is not None:
        app.state.user_store = user_store
        app.state.auth_enabled = auth_enabled

        @app.middleware("http")
        async def guard(request, call_next):
            deny = auth_module.check_request(user_store, auth_enabled, request)
            response = deny if deny is not None else await call_next(request)
            # Audit: every mutation with its actor and outcome. /api/auth/*
            # emits specific events (login_success, user_created, ...) already.
            if (request.method in ("POST", "PUT", "PATCH", "DELETE")
                    and request.url.path.startswith("/api/")
                    and not request.url.path.startswith("/api/auth/")):
                user = getattr(request.state, "user", None)
                # The mutation already committed upstream. An audit-store
                # failure must not turn that success into a 500 for the
                # caller, so it is logged and swallowed.
                try:
                    user_store.record_audit(
                        "http_mutation",
                        actor=user.get("username") if user else None,
                        ip=request.client.host if request.client else None,
                        detail={
                            "method": request.method,
                            "path": request.url.path,
                            "status": response.status_code,
                        },
                    )
                except Exception:
                    _logger.warning(
                        "audit recording failed for %s %s",
                        request.method, request.url.path, exc_info=True,
                    )
            return response

    app.include_router(registry_module.create_router(registry))
    app.include_router(proxy_module.create_router())
    if user_store is not None:
        app.include_router(auth_module.create_router(user_store))

    if web_dist and Path(web_dist).exists():
        app.mount("/", _SpaFiles(directory=str(web_dist), html=True), name="spa")

    # Registered last so it is the outermost middleware: deny responses from
    # the auth guard must carry the headers too.
    @app.middleware("http")
    async def security_headers(request, call_next):
        response = await call_next(request)
        for key, value in SECURITY_HEADERS.items():
            response.headers.setdefault(key, value)
        return response

    return app
