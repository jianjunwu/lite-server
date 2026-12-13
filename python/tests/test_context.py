"""Unit tests for lite_server.context — RequestMeta, RequestContext, CBSequence, Headers."""

import asyncio
import dataclasses

import pytest

from lite_server.context import (
    CBSequence,
    Headers,
    RequestContext,
    RequestMeta,
    bind_request,
    current_request,
    parse_traceparent,
    request_context,
    request_snapshot,
    reset_request,
)
from lite_server.response import Response

_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
_TRACEPARENT = f"00-{_TRACE_ID}-00f067aa0ba902b7-01"


def _make_meta(**overrides):
    kwargs = dict(
        route="/predict",
        headers=Headers({"content-type": "application/json"}),
        client_ip="127.0.0.1",
        request_id="req-1",
        timestamp_ns=123456789,
    )
    kwargs.update(overrides)
    return RequestMeta(**kwargs)


# ============================================================================
# RequestMeta
# ============================================================================


class TestRequestMeta:
    def test_meta_frozen_blocks_assignment(self):
        meta = _make_meta()
        with pytest.raises(dataclasses.FrozenInstanceError):
            meta.route = "/other"

    def test_meta_headers_case_insensitive(self):
        meta = _make_meta(headers=Headers({"Content-Type": "text/plain", "X-Auth": "tok"}))
        assert meta.headers.get("content-type") == "text/plain"
        assert meta.headers.get("x-auth") == "tok"
        assert meta.headers["content-type"] == "text/plain"

    def test_meta_has_no_payload_field(self):
        meta = _make_meta()
        assert not hasattr(meta, "payload")


# ============================================================================
# Headers
# ============================================================================


class TestHeaders:
    def test_case_insensitive_lookup(self):
        h = Headers({"Content-Type": "application/json"})
        assert h.get("content-type") == "application/json"
        assert h["content-type"] == "application/json"
        assert "content-type" in h

    def test_missing_key_returns_default(self):
        h = Headers()
        assert h.get("x-missing") is None
        assert h.get("x-missing", "fallback") == "fallback"

    def test_missing_key_raises_keyerror(self):
        h = Headers()
        with pytest.raises(KeyError):
            _ = h["x-missing"]

    def test_items_returns_first_value_per_key(self):
        h = Headers({"a": "1", "b": "2"})
        items = dict(h.items())
        assert items == {"a": "1", "b": "2"}

    def test_getlist_returns_all_values(self):
        h = Headers()
        h._data["x"] = ["a", "b"]
        assert h.getlist("x") == ["a", "b"]
        assert h.getlist("X") == ["a", "b"]

    def test_empty_headers(self):
        h = Headers()
        assert h.get("anything") is None
        assert h.items() == []
        assert h.keys() == []
        assert h.values() == []

    def test_none_raw(self):
        h = Headers(None)
        assert h.get("anything") is None

    def test_repr(self):
        h = Headers({"A": "1"})
        assert "Headers" in repr(h)


# ============================================================================
# RequestContext
# ============================================================================


class TestRequestContext:
    def test_respond_sets_early_with_status_and_headers(self):
        ctx = RequestContext(meta=_make_meta())
        ctx.respond({"err": "x"}, status_code=403, headers={"X-A": "1"})
        assert ctx.early is not None
        assert ctx.early.content == {"err": "x"}
        assert ctx.early.status_code == 403
        assert ctx.early.headers == {"X-A": "1"}

    def test_respond_defaults(self):
        ctx = RequestContext(meta=_make_meta())
        r = ctx.respond({"ok": True})
        assert r.status_code == 200
        assert r.media_type == "application/json"
        assert r.headers == {}

    def test_respond_custom_media_type(self):
        ctx = RequestContext(meta=_make_meta())
        r = ctx.respond("plain", media_type="text/plain")
        assert r.media_type == "text/plain"

    def test_state_defaults_to_empty_dict(self):
        ctx = RequestContext(meta=_make_meta())
        assert ctx.state == {}
        ctx.state["k"] = 1
        assert ctx.state["k"] == 1

    def test_meta_is_requestmeta_not_none(self):
        """RequestContext.meta is always a RequestMeta instance by contract.
        All code paths construct it with a non-None RequestMeta (empty default
        when proto has no meta field)."""
        ctx = RequestContext(meta=_make_meta())
        assert ctx.meta is not None
        assert isinstance(ctx.meta, RequestMeta)

    def test_default_field_values(self):
        ctx = RequestContext(meta=_make_meta())
        assert ctx.request is None
        assert ctx.input is None
        assert ctx.output is None
        assert ctx.response is None
        assert ctx.early is None


# ============================================================================
# CBSequence
# ============================================================================


class TestCBSequence:
    def test_cbsequence_exposes_state_as_ctx_state(self):
        meta = _make_meta()
        ctx = RequestContext(meta=meta)
        ctx.state["k"] = 42

        seq = CBSequence(uid="uid-1", ctx=ctx)
        assert seq.state is ctx.state
        assert seq.state["k"] == 42

        # Mutating via seq.state is visible via ctx.state
        seq.state["new_key"] = "v"
        assert ctx.state["new_key"] == "v"

    def test_cbsequence_attributes(self):
        meta = _make_meta()
        ctx = RequestContext(meta=meta)
        ctx.input = {"prompt": "hello"}

        seq = CBSequence(uid="uid-1", ctx=ctx)
        assert seq.uid == "uid-1"
        assert seq.ctx is ctx
        assert seq.input is ctx.input
        assert seq.output == []
        assert seq.meta is ctx.meta
        assert seq.prefilled is False

    def test_cbsequence_has_no_dict_access(self):
        meta = _make_meta()
        ctx = RequestContext(meta=meta)
        seq = CBSequence(uid="uid-1", ctx=ctx)

        # CBSequence is NOT a dict — attribute access only
        with pytest.raises(TypeError):
            _ = seq["uid"]  # type: ignore


class TestSlots:
    """Hot-path dataclasses use __slots__; attaching attributes dynamically is
    banned to save memory and speed up attribute access."""

    def test_request_meta_has_no_dict(self):
        meta = _make_meta()
        assert not hasattr(meta, "__dict__")
        # frozen+slots makes __setattr__ raise TypeError instead of
        # FrozenInstanceError on some Python versions (a known CPython quirk);
        # both prove mutation is forbidden.
        with pytest.raises((AttributeError, TypeError)):
            meta.custom = 1  # frozen + slots

    def test_request_context_has_no_dict(self):
        ctx = RequestContext(meta=_make_meta())
        assert not hasattr(ctx, "__dict__")
        with pytest.raises(AttributeError):
            ctx.custom = 1

    def test_response_has_no_dict(self):
        resp = Response(content={})
        assert not hasattr(resp, "__dict__")
        with pytest.raises(AttributeError):
            resp.custom = 1

    def test_headers_has_no_dict(self):
        h = Headers({"a": "b"})
        assert not hasattr(h, "__dict__")
        with pytest.raises(AttributeError):
            h.custom = 1


# ============================================================================
# Request correlation
# ============================================================================


class TestTraceparentParsing:
    def test_valid_traceparent_yields_trace_id(self):
        assert parse_traceparent(_TRACEPARENT) == _TRACE_ID

    @pytest.mark.parametrize("value", [
        None,
        "",
        "not-a-traceparent",
        "00-abc-def-01",                                  # wrong lengths
        f"00-{_TRACE_ID}-00f067aa0ba902b7",               # missing flags
        f"00-{_TRACE_ID.upper()}-00f067aa0ba902b7-01",    # upper-case hex
        f"00-{'0' * 32}-00f067aa0ba902b7-01",             # zero trace id
        f"00-{_TRACE_ID}-{'0' * 16}-01",                  # zero parent id
    ])
    def test_invalid_traceparent_rejected(self, value):
        assert parse_traceparent(value) is None

    def test_snapshot_from_meta_without_traceparent(self):
        snap = request_snapshot(_make_meta(request_id="req-9"))
        assert snap.request_id == "req-9"
        assert snap.trace_id == ""
        assert snap.traceparent is None
        assert snap.tracestate is None

    def test_snapshot_carries_valid_propagation_values(self):
        meta = _make_meta(
            request_id="req-9",
            headers=Headers({"traceparent": _TRACEPARENT, "tracestate": "a=1"}),
        )
        snap = request_snapshot(meta)
        assert snap.trace_id == _TRACE_ID
        assert snap.traceparent == _TRACEPARENT
        assert snap.tracestate == "a=1"

    def test_snapshot_drops_invalid_traceparent(self):
        meta = _make_meta(headers=Headers({"traceparent": "bogus"}))
        snap = request_snapshot(meta)
        assert snap.trace_id == ""
        assert snap.traceparent is None

    def test_snapshot_none_meta_is_empty(self):
        snap = request_snapshot(None)
        assert snap.request_id == ""
        assert snap.trace_id == ""


class TestRequestBinding:
    def setup_method(self):
        # Guard against a leaked binding from an earlier test.
        assert current_request() is None

    def test_bind_and_reset(self):
        token = bind_request(_make_meta(request_id="req-1", headers=Headers(
            {"traceparent": _TRACEPARENT})))
        snap = current_request()
        assert snap is not None
        assert snap.request_id == "req-1"
        assert snap.trace_id == _TRACE_ID
        reset_request(token)
        assert current_request() is None

    def test_context_manager_resets_on_exit(self):
        with request_context(_make_meta(request_id="req-2")) as snap:
            assert snap.request_id == "req-2"
            assert current_request().request_id == "req-2"
        assert current_request() is None

    def test_context_manager_resets_on_exception(self):
        with pytest.raises(RuntimeError):
            with request_context(_make_meta(request_id="req-3")):
                raise RuntimeError("boom")
        assert current_request() is None

    def test_empty_ids_are_bound_but_not_logged(self):
        # An empty fallback meta still binds a snapshot; callers decide what
        # to emit, so ids stay empty rather than None.
        with request_context(None) as snap:
            assert snap.request_id == ""
            assert snap.trace_id == ""

    @pytest.mark.asyncio
    async def test_concurrent_tasks_are_isolated(self):
        async def worker(rid: str):
            with request_context(_make_meta(request_id=rid)):
                # Yield so both tasks interleave while bound.
                await asyncio.sleep(0)
                assert current_request().request_id == rid
                await asyncio.sleep(0)
                assert current_request().request_id == rid

        await asyncio.gather(worker("req-a"), worker("req-b"))
        assert current_request() is None

    @pytest.mark.asyncio
    async def test_child_task_inherits_binding_at_creation(self):
        seen = {}

        async def child():
            await asyncio.sleep(0)
            seen["rid"] = current_request().request_id

        with request_context(_make_meta(request_id="req-parent")):
            task = asyncio.create_task(child())
        # The parent reset must not affect the already-spawned child.
        assert current_request() is None
        await task
        assert seen["rid"] == "req-parent"
