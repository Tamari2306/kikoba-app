"""Bearer auth, group scoping, /api/me, devices, app-config, account deletion (against loopay-dev)."""
import os

from conftest import OTHER_KEY, make_token


# ── cookie sessions keep working ───────────────────────────────────────
def test_web_cookie_login_still_works(client):
    r = client.post("/login", data={"identifier": "255700000002", "password": os.environ.get("DEV_SEED_PASSWORD", "change-me-dev-password"), "group_id": "1"})
    assert r.status_code == 302
    assert client.get("/api/members").status_code == 200


def test_no_auth_is_rejected(client):
    assert client.get("/api/members").status_code == 401


# ── Bearer ─────────────────────────────────────────────────────────────
def test_bearer_reads_own_group(client, neema):
    r = client.get("/api/member/me", headers=neema)
    assert r.status_code == 200
    assert r.get_json()["member"]["name"] == "Neema Kileo"


def test_bearer_never_gets_a_session_cookie(client, neema):
    r = client.get("/api/members", headers=neema)
    assert r.status_code == 200
    assert "Set-Cookie" not in r.headers


def test_forged_token_is_401(client, users):
    h = {"Authorization": f"Bearer {make_token(users['asha'], 'asha.dev@example.com', key=OTHER_KEY)}", "X-Group-Id": "1"}
    r = client.get("/api/members", headers=h)
    assert r.status_code == 401
    assert r.get_json()["code"] == "UNAUTHENTICATED"


def test_expired_token_is_401(client, users):
    h = {"Authorization": f"Bearer {make_token(users['neema'], 'neema.dev@example.com', exp_in=-300)}"}
    assert client.get("/api/me", headers=h).status_code == 401


def test_x_group_id_only_for_own_groups(client, asha):
    r = client.get("/api/members", headers={**asha, "X-Group-Id": "2"})
    assert r.status_code == 403
    assert r.get_json()["code"] == "NOT_A_MEMBER"


def test_bearer_ignores_cookie_session(client, neema):
    """A leader cookie must not leak into a Bearer request for a plain member."""
    client.post("/login", data={"identifier": "255700000002", "password": os.environ.get("DEV_SEED_PASSWORD", "change-me-dev-password"), "group_id": "1"})
    r = client.get("/api/settings", headers=neema)  # treasurer-only
    assert r.status_code == 403


def test_multi_group_member_must_choose(client, users):
    h = {"Authorization": f"Bearer {make_token(users['neema'], 'neema.dev@example.com')}"}
    me = client.get("/api/me", headers=h).get_json()
    assert me["active"] is None
    assert sorted(g["group_id"] for g in me["groups"]) == [1, 2]
    assert client.get("/api/members", headers=h).status_code == 400


def test_api_me_with_group(client, asha):
    me = client.get("/api/me", headers=asha).get_json()
    assert me["active"]["group_id"] == 1
    assert me["active"]["role"] == "admin"
    assert me["user"]["email"] == "asha.dev@example.com"


def test_member_cannot_record_money(client, neema):
    r = client.post("/api/contributions", json={"member_id": 3, "type": "hisa", "amount": 1000}, headers={**neema, "Idempotency-Key": "k-member-1"})
    assert r.status_code == 403


def test_pdf_guard_answers_json_for_bearer(client, neema):
    r = client.get("/loans-page/download", headers=neema)
    assert r.status_code == 403
    assert r.get_json()["code"] == "FORBIDDEN"


def test_money_check_pdf_for_member(client, neema):
    r = client.get("/balance-check/download", headers=neema)
    assert r.status_code == 200
    assert r.mimetype == "application/pdf"


def test_bearer_actions_are_audited(client, asha, sql):
    before = sql("SELECT count(*) AS n FROM audit_log WHERE group_id = 1 AND action = 'add_penalty'")[0]["n"]
    r = client.post("/api/penalties", json={"member_id": 4, "type": "manual", "amount": 1500, "description": "audit test"}, headers={**asha, "Idempotency-Key": "audit-1"})
    assert r.status_code == 200
    rows = sql("SELECT actor_name, actor_role FROM audit_log WHERE group_id = 1 AND action = 'add_penalty' ORDER BY id DESC")
    assert len(rows) == before + 1
    assert rows[0]["actor_role"] == "admin"


# ── devices / app-config ───────────────────────────────────────────────
def test_device_register_and_unregister(client, neema, sql):
    token = "ExponentPushToken[abcdefghijklmnop123]"
    r = client.post("/api/devices/register", json={"token": token, "platform": "ios"}, headers=neema)
    assert r.status_code == 200
    assert sql("SELECT count(*) AS n FROM device_tokens WHERE expo_token = %s", (token,))[0]["n"] == 1
    # registering again is an upsert, not a duplicate
    client.post("/api/devices/register", json={"token": token, "platform": "ios"}, headers=neema)
    assert sql("SELECT count(*) AS n FROM device_tokens WHERE expo_token = %s", (token,))[0]["n"] == 1
    r = client.post("/api/devices/unregister", json={"token": token}, headers=neema)
    assert r.get_json()["removed"] == 1


def test_device_register_validates(client, neema):
    assert client.post("/api/devices/register", json={"token": "nope", "platform": "ios"}, headers=neema).status_code == 400
    assert client.post("/api/devices/register", json={"token": "ExponentPushToken[abcdefghijklmnop123]", "platform": "pc"}, headers=neema).status_code == 400
    assert client.post("/api/devices/register", json={"token": "ExponentPushToken[abcdefghijklmnop123]", "platform": "ios"}).status_code == 401


def test_app_config_is_public(client, monkeypatch):
    monkeypatch.setenv("APP_MIN_VERSION", "1.2.0")
    body = client.get("/api/app-config").get_json()
    assert body["min_version"] == "1.2.0"
    assert body["latest_version"] == "1.2.0"
    assert body["maintenance"] is False


def test_push_helper_removes_dead_tokens(app, sql, users):
    from db import get_db
    from push import send_push

    sql("INSERT INTO device_tokens (auth_user_id, expo_token, platform) VALUES (%s, 'ExponentPushToken[deadtoken1234567]', 'android') ON CONFLICT DO NOTHING", (users["neema"],))
    sql("UPDATE members SET user_id = %s WHERE email = 'neema.dev@example.com'", (users["neema"],))

    class FakeResp:
        def json(self):
            return {"data": [{"status": "error", "details": {"error": "DeviceNotRegistered"}}]}

    with app.app_context():
        result = send_push(get_db(), [3], "t", "b", post=lambda payload, headers: FakeResp())
    assert result["removed"] == 1
    assert sql("SELECT count(*) AS n FROM device_tokens WHERE expo_token = 'ExponentPushToken[deadtoken1234567]'")[0]["n"] == 0


# ── account deletion ───────────────────────────────────────────────────
def test_sole_admin_cannot_delete_account(client, asha):
    r = client.post("/api/account/delete", json={"confirm": "DELETE"}, headers=asha)
    assert r.status_code == 409
    assert r.get_json()["code"] == "SOLE_ADMIN"


def test_delete_requires_confirmation(client, temp_user):
    assert client.post("/api/account/delete", json={}, headers=temp_user["headers"]).status_code == 400


def test_account_delete_keeps_money_records(client, temp_user, sql):
    r = client.post("/api/account/delete", json={"confirm": "DELETE"}, headers=temp_user["headers"])
    assert r.status_code == 200, r.get_json()
    m = sql("SELECT name, phone, email, user_id, is_active FROM members WHERE id = %s", (temp_user["member_id"],))[0]
    assert m["name"].startswith("Mwanachama aliyefutwa")
    assert m["phone"] is None and m["email"] is None and m["user_id"] is None and m["is_active"] == 0
    assert sql("SELECT count(*) AS n FROM contributions WHERE member_id = %s", (temp_user["member_id"],))[0]["n"] == 1
    assert sql("SELECT count(*) AS n FROM auth.users WHERE id = %s", (temp_user["uid"],))[0]["n"] == 0
    # the deleted login can no longer reach anything
    assert client.get("/api/member/me", headers=temp_user["headers"]).status_code in (400, 403)
