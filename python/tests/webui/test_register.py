"""Open first-user registration and invite-code registration."""

from types import SimpleNamespace

import httpx
import pytest

import lite_server.webui.auth as auth_module
from lite_server.webui.app import build_app
from lite_server.webui.auth import UserStore
from lite_server.webui.config import InstanceStore


@pytest.fixture(autouse=True)
def _fast_bcrypt(monkeypatch):
    """bcrypt cost 12 makes every hash ~250ms; tests use the minimum cost."""
    monkeypatch.setattr(auth_module, "BCRYPT_COST", 4)


CSRF = {"x-requested-with": "lite-ui"}


def register(client: httpx.Client, username: str, password: str,
             invite_code: str | None = None) -> httpx.Response:
    body: dict = {"username": username, "password": password}
    if invite_code is not None:
        body["inviteCode"] = invite_code
    return client.post("/api/auth/register", headers=CSRF, json=body)


@pytest.fixture
def ctx(tmp_path, upstream, live):
    # No LITE_UI_ADMIN_PASSWORD: the store starts empty, so registration is open.
    store = UserStore(
        str(tmp_path / "auth.db"), {},
        legacy_auth_path=str(tmp_path / "auth.yaml"),
    )
    config_path = tmp_path / "instances.yaml"
    config_path.write_text(
        f'instances:\n  - {{ id: plain, name: P, base_url: "{upstream.base_url}" }}\n',
        encoding="utf-8",
    )
    registry = InstanceStore(str(config_path), {})
    server = live(build_app(registry, user_store=store, auth_enabled=True))
    client = httpx.Client(base_url=server.base_url)
    yield SimpleNamespace(store=store, client=client, base_url=server.base_url)
    client.close()


def _make_invite(store, role="viewer", max_uses=1, expires_in_hours=72, created_by="admin"):
    return store.create_invite(role=role, max_uses=max_uses,
                               expires_in_hours=expires_in_hours, created_by=created_by)


def test_should_report_registration_open_when_no_users(ctx):
    res = ctx.client.get("/api/auth/registration")
    assert res.json() == {"open": True, "inviteRequired": False}


def test_should_allow_first_user_registration_as_admin_then_close(ctx):
    res = register(ctx.client, "founder", "Founder-pass-1")
    assert res.status_code == 201
    assert res.json()["user"]["role"] == "admin"
    assert res.json()["user"]["mustChangePassword"] is False
    status = ctx.client.get("/api/auth/registration").json()
    assert status == {"open": False, "inviteRequired": True}


def test_should_auto_login_after_register(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    res = ctx.client.get("/api/auth/me")
    assert res.status_code == 200
    assert res.json()["user"]["username"] == "founder"


def test_should_require_invite_after_first_user(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    res = register(ctx.client, "second", "Second-pass-1")
    assert res.status_code == 403
    assert res.json()["error"] == "invite_required"


def test_should_register_with_invite_and_bind_its_role(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    invite = _make_invite(ctx.store, role="operator")
    res = register(ctx.client, "op2", "Operator-pass-1", invite_code=invite["code"])
    assert res.status_code == 201
    assert res.json()["user"]["role"] == "operator"


def test_should_consume_invite_once_and_reject_reuse(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    invite = _make_invite(ctx.store)
    assert register(ctx.client, "u1", "First-pass-123", invite_code=invite["code"]).status_code == 201
    res = register(ctx.client, "u2", "Second-pass-12", invite_code=invite["code"])
    assert res.status_code == 400
    assert res.json()["error"] == "invalid_invite"


def test_should_reject_unknown_expired_and_revoked_invites(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    assert register(ctx.client, "u1", "First-pass-123", invite_code="nope").status_code == 400

    expired = _make_invite(ctx.store, expires_in_hours=0)
    assert register(ctx.client, "u1", "First-pass-123", invite_code=expired["code"]).status_code == 400

    revoked = _make_invite(ctx.store)
    ctx.store.revoke_invite(revoked["code"])
    assert register(ctx.client, "u1", "First-pass-123", invite_code=revoked["code"]).status_code == 400


def test_should_enforce_password_policy_on_register(ctx):
    res = register(ctx.client, "founder", "weak")
    assert res.status_code == 400


def test_should_require_csrf_header_on_register(ctx):
    res = ctx.client.post("/api/auth/register",
                          json={"username": "founder", "password": "Founder-pass-1"})
    assert res.status_code == 403
    assert res.json()["error"] == "csrf_header_missing"


def test_should_let_admin_manage_invites(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    res = ctx.client.post("/api/invites", headers=CSRF, json={"role": "viewer", "maxUses": 2})
    assert res.status_code == 201
    code = res.json()["invite"]["code"]
    listing = ctx.client.get("/api/invites").json()["invites"]
    assert any(i["code"] == code and i["maxUses"] == 2 for i in listing)
    assert ctx.client.delete(f"/api/invites/{code}", headers=CSRF).status_code == 200
    listing = ctx.client.get("/api/invites").json()["invites"]
    assert next(i for i in listing if i["code"] == code)["revokedAt"] is not None


@pytest.mark.parametrize("body", [
    {"role": "viewer", "maxUses": "1e3", "expiresInHours": "24"},
    {"role": "viewer", "maxUses": "5", "expiresInHours": "24"},
    {"role": "viewer", "maxUses": 2, "expiresInHours": "1e3"},
])
def test_should_reject_string_numeric_invite_fields_as_client_error(ctx, body):
    """A JSON string where an int is expected is malformed input: the route
    must answer 4xx, not surface int()/timedelta() errors as HTTP 500."""
    register(ctx.client, "founder", "Founder-pass-1")
    res = ctx.client.post("/api/invites", headers=CSRF, json=body)
    assert 400 <= res.status_code < 500, (
        f"malformed invite fields {body} must be a client error, got {res.status_code}"
    )


def test_should_create_invite_with_integer_fields(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    res = ctx.client.post(
        "/api/invites", headers=CSRF,
        json={"role": "viewer", "maxUses": 7, "expiresInHours": 24},
    )
    assert res.status_code == 201
    assert res.json()["invite"]["maxUses"] == 7


def test_should_forbid_invite_management_for_non_admin(ctx):
    register(ctx.client, "founder", "Founder-pass-1")
    invite = _make_invite(ctx.store)
    viewer = httpx.Client(base_url=ctx.base_url)
    register(viewer, "v1", "Viewer-pass-12", invite_code=invite["code"])
    assert viewer.get("/api/invites").status_code == 403
    assert viewer.post("/api/invites", headers=CSRF, json={}).status_code == 403
    viewer.close()


def test_should_not_hold_the_db_lock_while_hashing_the_password(tmp_path, monkeypatch):
    """bcrypt is ~250ms of CPU. Running it inside the global DB transaction
    lock stalls every other request (logins, SSE audit writes) for that long,
    so registration must hash before it takes the lock."""
    import threading

    store = UserStore(
        str(tmp_path / "auth.db"), {},
        legacy_auth_path=str(tmp_path / "auth.yaml"),
    )
    started = threading.Event()
    release = threading.Event()
    real_hash = auth_module._hash

    def slow_hash(password):
        started.set()
        release.wait(5)
        return real_hash(password)

    monkeypatch.setattr(auth_module, "_hash", slow_hash)
    result = {}

    def register_worker():
        result["user"] = store.register(
            {"username": "founder", "password": "Founder-pass-1"})

    writer = threading.Thread(target=register_worker)
    writer.start()
    assert started.wait(2), "registration never started hashing"

    progressed = threading.Event()

    def read_worker():
        store.user_count()
        progressed.set()

    reader = threading.Thread(target=read_worker)
    reader.start()
    try:
        assert progressed.wait(0.5), (
            "register() held the DB lock while bcrypt was running"
        )
    finally:
        release.set()
        writer.join(5)
        reader.join(5)
    assert result["user"]["username"] == "founder"


def _counting_hash(monkeypatch):
    calls: list[str] = []
    real_hash = auth_module._hash

    def spy(password):
        calls.append(password)
        return real_hash(password)

    monkeypatch.setattr(auth_module, "_hash", spy)
    return calls


def test_should_not_hash_password_when_invite_is_invalid(ctx, monkeypatch):
    """bcrypt at cost 12 is expensive; an anonymous client must not be able to
    burn a worker thread per request with an invalid invite. Reject the cheap
    way before hashing."""
    register(ctx.client, "founder", "Founder-pass-1")
    calls = _counting_hash(monkeypatch)
    with pytest.raises(auth_module.AuthError) as exc:
        ctx.store.register({"username": "u2", "password": "Second-pass-1",
                            "inviteCode": "does-not-exist"})
    assert str(exc.value) == "invalid_invite"
    assert calls == []


def test_should_not_hash_password_when_invite_is_exhausted(ctx, monkeypatch):
    register(ctx.client, "founder", "Founder-pass-1")
    invite = _make_invite(ctx.store, max_uses=1)
    register(ctx.client, "u1", "First-pass-123", invite_code=invite["code"])
    calls = _counting_hash(monkeypatch)
    with pytest.raises(auth_module.AuthError) as exc:
        ctx.store.register({"username": "u2", "password": "Second-pass-12",
                            "inviteCode": invite["code"]})
    assert str(exc.value) == "invalid_invite"
    assert calls == []


def test_should_hash_once_for_a_valid_invite(ctx, monkeypatch):
    register(ctx.client, "founder", "Founder-pass-1")
    invite = _make_invite(ctx.store)
    calls = _counting_hash(monkeypatch)
    user = ctx.store.register({"username": "u2", "password": "Second-pass-1",
                               "inviteCode": invite["code"]})
    assert user["role"] == "viewer"
    assert len(calls) == 1


def test_should_hash_once_for_first_user_open_registration(ctx, monkeypatch):
    calls = _counting_hash(monkeypatch)
    user = ctx.store.register({"username": "founder", "password": "Founder-pass-1"})
    assert user["role"] == "admin"
    assert len(calls) == 1


def test_should_bootstrap_from_env_password_without_open_registration(tmp_path, upstream, live):
    store = UserStore(
        str(tmp_path / "auth.db"), {"LITE_UI_ADMIN_PASSWORD": "boot-pass-1"},
        legacy_auth_path=str(tmp_path / "auth.yaml"),
    )
    config_path = tmp_path / "instances.yaml"
    config_path.write_text(
        f'instances:\n  - {{ id: plain, name: P, base_url: "{upstream.base_url}" }}\n',
        encoding="utf-8",
    )
    registry = InstanceStore(str(config_path), {})
    server = live(build_app(registry, user_store=store, auth_enabled=True))
    client = httpx.Client(base_url=server.base_url)
    assert store.verify("admin", "boot-pass-1") is not None
    assert client.get("/api/auth/registration").json() == {"open": False, "inviteRequired": True}
    client.close()
