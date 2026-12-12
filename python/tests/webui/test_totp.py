"""TOTP two-factor auth: enrollment, login challenge, backup codes, admin reset."""

import hashlib
import json
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx
import pyotp
import pytest

import lite_server.webui.auth as auth_module
from lite_server.webui.app import build_app
from lite_server.webui.auth import (
    COOKIE_NAME,
    LOCK_THRESHOLD,
    LOCK_WINDOW,
    TOTP_CHALLENGE_MAX_ATTEMPTS,
    UserStore,
)
from lite_server.webui.config import InstanceStore


@pytest.fixture(autouse=True)
def _fast_bcrypt(monkeypatch):
    """bcrypt cost 12 makes every hash ~250ms; tests use the minimum cost."""
    monkeypatch.setattr(auth_module, "BCRYPT_COST", 4)


CSRF = {"x-requested-with": "lite-ui"}


def login(client: httpx.Client, username: str, password: str) -> httpx.Response:
    return client.post("/api/auth/login", headers=CSRF,
                       json={"username": username, "password": password})


@pytest.fixture
def ctx(tmp_path, upstream, live):
    store = UserStore(
        str(tmp_path / "auth.db"), {"LITE_UI_ADMIN_PASSWORD": "boot-pass-1"},
        legacy_auth_path=str(tmp_path / "auth.yaml"),
    )
    store.set_password("admin", "Admin-pass-1234")  # clear must_change_password
    config_path = tmp_path / "instances.yaml"
    config_path.write_text(
        f'instances:\n  - {{ id: plain, name: P, base_url: "{upstream.base_url}" }}\n',
        encoding="utf-8",
    )
    registry = InstanceStore(str(config_path), {})
    server = live(build_app(registry, user_store=store, auth_enabled=True))
    client = httpx.Client(base_url=server.base_url)
    login(client, "admin", "Admin-pass-1234")
    yield SimpleNamespace(store=store, client=client, base_url=server.base_url)
    client.close()


def enroll(client: httpx.Client) -> str:
    res = client.post("/api/auth/totp/enroll", headers=CSRF)
    assert res.status_code == 200
    body = res.json()
    assert body["otpauthUrl"].startswith("otpauth://totp/")
    return body["secret"]


def confirm(client: httpx.Client, secret: str) -> list[str]:
    res = client.post("/api/auth/totp/confirm", headers=CSRF,
                      json={"code": pyotp.TOTP(secret).now()})
    assert res.status_code == 200
    return res.json()["backupCodes"]


def test_should_enroll_pending_and_require_confirm_to_activate(ctx):
    secret = enroll(ctx.client)
    # Pending (unconfirmed) TOTP must not gate logins yet.
    fresh = httpx.Client(base_url=ctx.base_url)
    res = login(fresh, "admin", "Admin-pass-1234")
    assert res.status_code == 200
    assert "user" in res.json()
    fresh.close()
    assert ctx.client.get("/api/auth/me").json()["user"]["totpEnabled"] is False
    confirm(ctx.client, secret)
    assert ctx.client.get("/api/auth/me").json()["user"]["totpEnabled"] is True


def test_should_return_challenge_without_cookie_on_login_when_totp_enabled(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    res = login(fresh, "admin", "Admin-pass-1234")
    assert res.status_code == 200
    assert res.json()["totpRequired"] is True
    assert res.json()["challenge"]
    assert COOKIE_NAME not in fresh.cookies
    fresh.close()


def test_should_complete_login_with_valid_totp_code(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": pyotp.TOTP(secret).now()})
    assert res.status_code == 200
    assert res.json()["user"]["username"] == "admin"
    assert COOKIE_NAME in fresh.cookies
    fresh.close()


def test_should_reject_wrong_totp_code(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": "000000"})
    assert res.status_code == 401
    assert COOKIE_NAME not in fresh.cookies
    fresh.close()


def test_should_invalidate_challenge_after_5_bad_codes(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    for _ in range(5):
        fresh.post("/api/auth/totp", headers=CSRF, json={"challenge": challenge, "code": "000000"})
    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": pyotp.TOTP(secret).now()})
    assert res.status_code == 401
    fresh.close()


def test_should_accept_backup_code_once(ctx):
    secret = enroll(ctx.client)
    backup_codes = confirm(ctx.client, secret)
    assert len(backup_codes) == 8
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": backup_codes[0]})
    assert res.status_code == 200
    # The same backup code is consumed and must not work again.
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": backup_codes[0]})
    assert res.status_code == 401
    fresh.close()


def test_should_require_valid_code_to_disable_totp(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    bad = ctx.client.post("/api/auth/totp/disable", headers=CSRF, json={"code": "000000"})
    assert bad.status_code == 401
    good = ctx.client.post("/api/auth/totp/disable", headers=CSRF,
                           json={"code": pyotp.TOTP(secret).now()})
    assert good.status_code == 200
    assert ctx.client.get("/api/auth/me").json()["user"]["totpEnabled"] is False


def test_should_let_admin_reset_user_totp(ctx):
    ctx.store.create({"username": "viewer1", "password": "Viewer-pass-123", "role": "viewer"})
    ctx.store.set_password("viewer1", "Viewer-pass-123")
    viewer = httpx.Client(base_url=ctx.base_url)
    login(viewer, "viewer1", "Viewer-pass-123")
    secret = enroll(viewer)
    confirm(viewer, secret)
    res = ctx.client.delete("/api/users/viewer1/totp", headers=CSRF)
    assert res.status_code == 200
    # Login no longer asks for a second factor.
    res = login(viewer, "viewer1", "Viewer-pass-123")
    assert "user" in res.json()
    viewer.close()


def test_should_require_csrf_header_on_totp_verify(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    res = fresh.post("/api/auth/totp", json={"challenge": challenge, "code": "000000"})
    assert res.status_code == 403
    fresh.close()


# ---- atomic TOTP state transitions (store-level) ----

def _seed_backup_code(store: UserStore, username: str, code: str) -> None:
    digest = hashlib.sha256(code.encode()).hexdigest()
    store._db.execute(
        "UPDATE users SET backup_codes = ? WHERE username = ?",
        (json.dumps([digest]), username),
    )


def test_backup_code_cannot_be_consumed_twice(ctx):
    _seed_backup_code(ctx.store, "admin", "abcd1234")
    assert ctx.store.consume_backup_code("admin", "abcd1234") is True
    assert ctx.store.consume_backup_code("admin", "abcd1234") is False


def test_concurrent_backup_code_consumption_succeeds_once(ctx):
    """Two submissions of the same backup code must not both win.

    The pre-fix implementation read the list, removed the hash, and wrote it
    back as separate statements; the barrier below forces both readers to
    observe the same list so the old code consumes it twice.
    """
    code = "deadbeef"
    _seed_backup_code(ctx.store, "admin", code)

    barrier = threading.Barrier(2)
    real_query_one = ctx.store._db.query_one

    def synchronized_query_one(sql, params=()):
        row = real_query_one(sql, params)
        if "SELECT backup_codes" in sql:
            barrier.wait(timeout=5)
        return row

    ctx.store._db.query_one = synchronized_query_one
    results: list[bool] = []

    def consume() -> None:
        results.append(ctx.store.consume_backup_code("admin", code))

    threads = [threading.Thread(target=consume) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert results.count(True) == 1, results


def test_challenge_attempts_are_capped(ctx):
    challenge = ctx.store.create_challenge("admin")
    seen = [
        ctx.store.bump_challenge_attempts(challenge)
        for _ in range(TOTP_CHALLENGE_MAX_ATTEMPTS + 3)
    ]
    assert max(seen) == TOTP_CHALLENGE_MAX_ATTEMPTS, seen


# ---- failures are counted across challenges (not just per challenge) ----
#
# A password that verifies used to clear the failure record before the second
# factor ran. Combined with the per-challenge attempt budget, an attacker who
# knows the password could start a fresh challenge every five guesses forever,
# and the account/IP lockouts never engaged.

def test_should_lock_account_after_repeated_totp_failures(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    for _ in range(LOCK_THRESHOLD):
        res = fresh.post("/api/auth/totp", headers=CSRF,
                         json={"challenge": challenge, "code": "000000"})
        assert res.status_code == 401
    # The right password no longer helps: the account is locked.
    res = login(fresh, "admin", "Admin-pass-1234")
    assert res.status_code == 423
    assert res.json()["error"] == "account_locked"
    assert COOKIE_NAME not in fresh.cookies
    fresh.close()


def test_should_reject_old_challenge_once_account_locked(ctx):
    """A challenge issued before the lock must not keep accepting guesses:
    the second factor is re-checked against the account lock, not just the
    per-challenge attempt budget."""
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    first = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    second = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    for _ in range(LOCK_THRESHOLD):
        fresh.post("/api/auth/totp", headers=CSRF,
                   json={"challenge": first, "code": "000000"})
    since = (datetime.now(timezone.utc) - LOCK_WINDOW).isoformat()
    assert len(ctx.store.failed_attempts(username="admin", since=since)) == LOCK_THRESHOLD

    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": second, "code": pyotp.TOTP(secret).now()})
    assert res.status_code == 423
    assert res.json()["error"] == "account_locked"
    assert "retryAfterSec" in res.json()
    assert COOKIE_NAME not in fresh.cookies
    # The blocked submission is neither verified nor recorded.
    assert len(ctx.store.failed_attempts(username="admin", since=since)) == LOCK_THRESHOLD
    fresh.close()


def test_should_reject_old_challenge_once_ip_throttled(ctx, monkeypatch):
    monkeypatch.setattr(auth_module, "IP_LOCK_THRESHOLD", 2)
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    first = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    second = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    for _ in range(2):
        fresh.post("/api/auth/totp", headers=CSRF,
                   json={"challenge": first, "code": "000000"})

    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": second, "code": pyotp.TOTP(secret).now()})
    assert res.status_code == 429
    assert res.json()["error"] == "too_many_attempts"
    assert "Retry-After" in res.headers
    assert COOKIE_NAME not in fresh.cookies
    fresh.close()


def test_should_clear_failed_attempts_after_successful_totp(ctx):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    for _ in range(2):
        fresh.post("/api/auth/totp", headers=CSRF,
                   json={"challenge": challenge, "code": "000000"})
    since = (datetime.now(timezone.utc) - LOCK_WINDOW).isoformat()
    assert len(ctx.store.failed_attempts(username="admin", since=since)) == 2

    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": pyotp.TOTP(secret).now()})
    assert res.status_code == 200
    assert ctx.store.failed_attempts(username="admin", since=since) == []
    fresh.close()


@pytest.mark.parametrize("bad_code", [123, {"a": 1}])
def test_non_string_totp_login_code_is_a_client_error(ctx, bad_code):
    """A non-string code must not reach pyotp/backup-code logic, where
    `code.encode()` would surface as an HTTP 500."""
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    fresh = httpx.Client(base_url=ctx.base_url)
    challenge = login(fresh, "admin", "Admin-pass-1234").json()["challenge"]
    res = fresh.post("/api/auth/totp", headers=CSRF,
                     json={"challenge": challenge, "code": bad_code})
    assert res.status_code == 400
    assert res.json()["error"] == "invalid_code"
    fresh.close()


@pytest.mark.parametrize("bad_code", [123, {"a": 1}])
def test_non_string_totp_confirm_code_is_a_client_error(ctx, bad_code):
    secret = enroll(ctx.client)
    res = ctx.client.post("/api/auth/totp/confirm", headers=CSRF,
                          json={"code": bad_code})
    assert res.status_code == 400
    assert res.json()["error"] == "invalid_code"
    # The pending enrollment is untouched, so a real code still confirms it.
    confirm(ctx.client, secret)


@pytest.mark.parametrize("bad_code", [123, {"a": 1}])
def test_non_string_totp_disable_code_is_a_client_error(ctx, bad_code):
    secret = enroll(ctx.client)
    confirm(ctx.client, secret)
    res = ctx.client.post("/api/auth/totp/disable", headers=CSRF,
                          json={"code": bad_code})
    assert res.status_code == 400
    assert res.json()["error"] == "invalid_code"
    assert ctx.client.get("/api/auth/me").json()["user"]["totpEnabled"] is True
