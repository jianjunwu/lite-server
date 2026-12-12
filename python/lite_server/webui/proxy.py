"""Reverse proxy: /api/i/{id}/* -> instance base_url, streaming."""

from __future__ import annotations

import json
import logging

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.background import BackgroundTask
from starlette.requests import ClientDisconnect

from . import ownership

_logger = logging.getLogger("lite_server.webui")

# Hop-by-hop headers that must not cross the proxy in either direction.
HOP_BY_HOP = frozenset({
    "connection",
    "keep-alive",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "host",
    "content-length",
})

# Request direction: browser credentials for the BFF itself must never leak to
# upstream instances (a compromised instance could harvest session JWTs).
# content-length is kept: the streamed body is byte-identical, and having the
# length lets upstreams that don't read chunked bodies work unchanged.
# x-lite-user is BFF-asserted identity — the browser's own value is forged.
# origin/referer are stripped because the proxy is itself the origin of the
# request it makes upstream; relaying the browser's own origin misrepresents
# the caller (and would trip the upstream's admin CSRF guard).
_STRIP_REQUEST = (HOP_BY_HOP - {"content-length"}) | {
    "cookie", "authorization", "x-lite-user", "origin", "referer",
}

# Response direction: upstream cookies must not be planted on the BFF origin.
_STRIP_RESPONSE = HOP_BY_HOP | {"set-cookie"}

_METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"]

# File-transfer routes: upload finalize (unpack/commit) and first-time
# download pack can take minutes before the first response byte, so they
# must not be bounded by the unary read timeout.
_TRANSFER_LAST_SEGMENTS = frozenset({"upload", "download"})

# OpenAI inference endpoints carry the model in the JSON body rather than the
# path. For whitelist users the (small) body is buffered so the target model
# can be authorized before anything reaches the instance.
_OPENAI_BODY_TAILS = frozenset({
    "v1/chat/completions", "v1/completions", "v1/embeddings",
})
# Chat payloads carrying inline images routinely exceed 1 MiB; the bound only
# needs to keep an unauthorized body from being buffered without limit.
_OPENAI_BODY_LIMIT = 8 * 1024 * 1024
# The model list has no model segment but is response-filtered per grant.
_OPENAI_LIST_TAIL = "v1/models"


def _is_transfer_route(tail: str) -> bool:
    segments = tail.split("/")
    return "upload-sessions" in segments or segments[-1] in _TRANSFER_LAST_SEGMENTS


# Long-lived streaming surfaces: SSE (`events`, `generate_stream`,
# `decoupled`), WebSocket (`stream`, `decoupled-stream`), and h2 bidi
# (`bidi`). Classifying on the route (not only on the client's Accept header)
# means a user-supplied or rewritten Accept can not demote a live stream to
# the bounded unary client. The `/versions/{v}` variants end with the same
# segment.
_STREAM_LAST_SEGMENTS = frozenset({
    "events", "generate_stream", "decoupled", "stream", "decoupled-stream",
    "bidi",
})


def _is_stream_route(tail: str) -> bool:
    return tail.split("/")[-1] in _STREAM_LAST_SEGMENTS


def _is_config_patch(method: str, tail: str) -> bool:
    # Model config PATCH (v2/models/{m}/versions/{v}/config) triggers a
    # synchronous reload_model upstream, minute-scale for large models.
    segments = tail.split("/")
    return method == "PATCH" and segments[-1] == "config" and segments[:2] == ["v2", "models"]


def _bad_request(detail: str) -> JSONResponse:
    return JSONResponse({"error": "invalid_request", "detail": detail}, status_code=400)


def _decoded_response_headers(headers: dict[str, str]) -> dict[str, str]:
    """Headers for a buffered response whose body `aread()` already decoded.

    Keeping the upstream `content-encoding` would tell the browser to decode
    the already-decoded bytes a second time. The stale length is dropped too
    (hop-by-hop stripping normally removes it, but be explicit here)."""
    return {
        k: v for k, v in headers.items()
        if k.lower() not in ("content-encoding", "content-length")
    }


async def _read_openai_model(
        request: Request) -> tuple[bytes | None, str | None, JSONResponse | None]:
    """Buffers a bounded OpenAI request body to read its `model` field.

    Returns (raw, model, None) on success, or (None, None, error_response).
    An unparseable, oversized, or model-less body is never forwarded on a
    whitelisted path (fail closed)."""
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > _OPENAI_BODY_LIMIT:
            return None, None, _bad_request(
                "request body exceeds the model authorization limit")
        chunks.append(chunk)
    raw = b"".join(chunks)
    try:
        payload = json.loads(raw)
    except ValueError:
        return None, None, _bad_request("request body is not JSON")
    model = payload.get("model") if isinstance(payload, dict) else None
    if not isinstance(model, str) or not model:
        return None, None, _bad_request("request body has no string model")
    return raw, model, None


def _upstream_headers(request: Request, inst) -> dict[str, str]:
    headers = {k: v for k, v in request.headers.items() if k.lower() not in _STRIP_REQUEST}
    # Admin key priority: explicit browser header > instance-level key.
    if "x-admin-key" in request.headers:
        headers["x-admin-key"] = request.headers["x-admin-key"]
    elif inst.admin_key:
        headers["x-admin-key"] = inst.admin_key
    else:
        headers.pop("x-admin-key", None)
    # BFF-asserted identity for the instance's audit trail. Set from
    # the authenticated session, never from the browser (stripped above).
    user = getattr(request.state, "user", None)
    if user and user.get("username"):
        headers["x-lite-user"] = user["username"]
    return headers


async def _proxy(request: Request, inst_id: str, tail: str = ""):
    inst = request.app.state.registry.get(inst_id)
    if inst is None:
        return JSONResponse({"error": "unknown_instance", "instance": inst_id}, status_code=404)

    # Resolve dot segments BEFORE the policy gates below (and before the
    # upstream URL is rebuilt from `tail`), so every gate and the instance
    # itself see one path: `v2/models/alpha/../beta/infer` must not pass the
    # whitelist for `alpha` while the instance is asked for `beta`, and
    # `.../versions/1/../2` must not skip the version-ownership rule.
    try:
        tail = ownership.normalize_tail(tail)
    except ownership.InvalidPath:
        # Query/fragment syntax hidden in the path would make the policy read
        # a different path than the instance is asked for. Refuse rather than
        # forward it as a query.
        return JSONResponse({"error": "invalid_path"}, status_code=400)

    # Ownership policy: version/session-scoped authorization, run after
    # the auth guard has populated request.state.user. Inactive when the app
    # has no user store (single-user local mode).
    user = getattr(request.state, "user", None)
    store = getattr(request.app.state, "user_store", None)
    buffered_body: bytes | None = None
    if store is not None and user is not None:
        # Model whitelist runs before ownership: it decides whether the
        # caller may touch this model at all on this instance.
        model = ownership.parse_model_path(tail)
        if model is not None:
            write = request.method != "GET" and not ownership.is_inference_tail(tail)
            deny = ownership.check_model_grant(store, inst_id, user, model, write=write)
            if deny is not None:
                return deny
        elif ownership.whitelist_active(store, inst_id, user):
            # Model-less paths: deny anything that would leak or bypass the
            # per-model whitelist (see the OpenAI and admin-only branches).
            tail_key = tail.strip("/")
            if ownership.is_admin_only_tail(tail_key):
                # These payloads expose every model/version and cannot be
                # filtered per model.
                return ownership.deny("admin_required", detail="endpoint is admin-only")
            if request.method == "POST" and tail_key in _OPENAI_BODY_TAILS:
                try:
                    buffered_body, model, bad = await _read_openai_model(request)
                except ClientDisconnect:
                    _logger.info("client disconnected before model authorization: %s", tail)
                    return Response(status_code=499)
                if bad is not None:
                    return bad
                deny = ownership.check_model_grant(store, inst_id, user, model,
                                                   write=False)
                if deny is not None:
                    return deny
            elif ((tail_key == "v1" or tail_key.startswith("v1/"))
                  and tail_key != _OPENAI_LIST_TAIL):
                # An OpenAI path that carries no model segment cannot be
                # authorized against the whitelist; fail closed.
                return ownership.deny(
                    "admin_required", detail="openai path is not model-scoped")
    mutation = ownership.parse_model_mutation(tail)
    if store is not None and user is not None and mutation is not None:
        deny = ownership.check_ownership(store, inst_id, user, mutation,
                                         request.query_params, request.method)
        if deny is not None:
            return deny

    query = request.url.query
    url = f"{inst.base_url}/{tail}" + (f"?{query}" if query else "")

    # SSE responses and file transfers are long-lived: they go through the
    # client with no read timeout; config PATCH goes through the long-timeout
    # client (synchronous upstream reload); everything else is bounded so a
    # stalled instance can't exhaust the connection pool.
    accept = request.headers.get("accept", "")
    if "text/event-stream" in accept or _is_stream_route(tail) or _is_transfer_route(tail):
        client: httpx.AsyncClient = request.app.state.http_stream
    elif _is_config_patch(request.method, tail):
        client = request.app.state.http_long
    else:
        client = request.app.state.http
    # Stream the request body: large uploads must not be buffered in BFF memory.
    # Only a whitelisted OpenAI call was already read (to authorize its model),
    # and its exact bytes are forwarded in place of the consumed stream.
    if request.method in ("GET", "HEAD"):
        body = None
    elif buffered_body is not None:
        body = buffered_body
    else:
        body = request.stream()
    req = client.build_request(
        request.method, url, headers=_upstream_headers(request, inst), content=body
    )
    try:
        upstream = await client.send(req, stream=True)
    except ClientDisconnect:
        # The browser aborted mid-upload; no one is left to receive a
        # response. The send never completed, so there is no upstream
        # response to close.
        _logger.info("client disconnected during upload to instance %s: %s",
                     inst_id, tail)
        return Response(status_code=499)
    except httpx.HTTPError:
        return JSONResponse({"error": "instance_unreachable", "instance": inst_id}, status_code=502)

    headers = {k: v for k, v in upstream.headers.items() if k.lower() not in _STRIP_RESPONSE}

    # Model whitelist read filtering: small-JSON list responses (model
    # lists, repo scan, timeline/alerts/health/info/drift) are buffered and
    # stripped of models the caller has no grant for.
    if (store is not None and user is not None
            and ownership.list_filter_for(tail) is not None
            and ownership.whitelist_active(store, inst_id, user)):
        try:
            raw = await upstream.aread()
        except httpx.HTTPError:
            # The headers arrived but the body read failed (reset, timeout,
            # bad encoding). The send phase already maps this to a 502; a
            # read failure is the same unreachable-instance condition.
            return JSONResponse(
                {"error": "instance_unreachable", "instance": inst_id}, status_code=502)
        finally:
            await upstream.aclose()
        if 200 <= upstream.status_code < 300:
            try:
                payload = ownership.filter_list_response(
                    store, inst_id, user, tail, json.loads(raw))
                raw = json.dumps(payload).encode()
            except ValueError:
                pass  # non-JSON list response passes through untouched
        return Response(content=raw, status_code=upstream.status_code,
                        headers=_decoded_response_headers(headers))

    # Three responses the proxy must see in full, all small JSON: session
    # init (the session id becomes an ownership record), batch version delete
    # (per-version results decide which ownership rows to drop), and a
    # model-level upload (the returned version becomes the caller's ownership
    # record). These are the only non-streamed paths.
    buffered = (mutation is not None
                and mutation.kind in ("init", "batch_delete", "model_upload")
                and store is not None and user is not None)
    if buffered:
        try:
            raw = await upstream.aread()
        except httpx.HTTPError:
            return JSONResponse(
                {"error": "instance_unreachable", "instance": inst_id}, status_code=502)
        finally:
            await upstream.aclose()
        if 200 <= upstream.status_code < 300:
            if mutation.kind == "init":
                session_id = None
                try:
                    session_id = json.loads(raw).get("session_id")
                except (ValueError, AttributeError):
                    session_id = None
                ownership.record_success(store, inst_id, user, mutation,
                                         request.method, session_id=session_id)
            elif mutation.kind == "batch_delete":
                deleted_versions = None
                try:
                    parsed = json.loads(raw).get("deleted")
                    if isinstance(parsed, list):
                        deleted_versions = [v for v in parsed if isinstance(v, str)]
                except (ValueError, AttributeError):
                    deleted_versions = None
                ownership.record_success(store, inst_id, user, mutation,
                                         request.method,
                                         deleted_versions=deleted_versions)
            else:
                # A response without a usable version leaves the version
                # unowned (admin-only reclaim), never guessed.
                version = None
                try:
                    parsed = json.loads(raw).get("version")
                    if isinstance(parsed, str) and parsed:
                        version = parsed
                except (ValueError, AttributeError):
                    version = None
                if version is not None:
                    ownership.record_success(store, inst_id, user, mutation,
                                             request.method, version=version)
        return Response(content=raw, status_code=upstream.status_code,
                        headers=_decoded_response_headers(headers))

    if (mutation is not None and store is not None and user is not None
            and 200 <= upstream.status_code < 300):
        try:
            ownership.record_success(store, inst_id, user, mutation, request.method)
        except Exception:
            # Bookkeeping failed after the upstream responded 2xx: fail
            # closed (the ownership row may be missing), but never leak the
            # connection-pool slot — close the response before propagating.
            await upstream.aclose()
            raise

    # The raw stream below forwards byte-identical bytes, so an upstream
    # content-length still describes the browser payload. It is the UI's
    # download-progress signal and a HEAD response's only size signal. The
    # buffered/decoded branches above return before this point and keep the
    # length stripped, since it would describe the pre-decode bytes.
    content_length = upstream.headers.get("content-length")
    if content_length is not None:
        headers["content-length"] = content_length

    async def body_iter():
        try:
            # Raw bytes: body and content-encoding stay consistent end to end.
            async for chunk in upstream.aiter_raw():
                yield chunk
        finally:
            await upstream.aclose()

    # Send the body as a stream: SSE / chunked responses pass through unbuffered.
    # The BackgroundTask is belt-and-braces next to the generator's finally:
    # if the client disconnects before the generator is first advanced, the
    # finally never runs (unstarted async generator semantics). aclose is
    # idempotent, so the double close is safe.
    return StreamingResponse(
        body_iter(), status_code=upstream.status_code, headers=headers,
        background=BackgroundTask(upstream.aclose),
    )


def create_router() -> APIRouter:
    router = APIRouter()
    router.add_api_route("/api/i/{inst_id}/{tail:path}", _proxy, methods=_METHODS)
    # Trailing-slash-less form: /api/i/{id} proxies to the instance root.
    router.add_api_route("/api/i/{inst_id}", _proxy, methods=_METHODS)
    return router
