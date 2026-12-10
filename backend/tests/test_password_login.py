"""Phone/email + password login for the app (same passwords as the web legacy login)."""
import seed_dev


def login(client, identifier, password=None):
    return client.post("/api/auth/password-login", json={"identifier": identifier, "password": password or seed_dev.PASSWORD})


def test_phone_login_in_every_format_reaches_both_groups(client):
    for ident in ("0700000003", "+255700000003", "255700000003", "700000003"):
        r = login(client, ident)
        assert r.status_code == 200, (ident, r.get_json())
    token = r.get_json()["access_token"]
    me = client.get("/api/me", headers={"Authorization": f"Bearer {token}"}).get_json()
    assert {g["group_id"] for g in me["groups"]} == {1, 2}   # Neema is in both dev groups
    home = client.get("/api/dashboard-summary", headers={"Authorization": f"Bearer {token}", "X-Group-Id": "1"})
    assert home.status_code in (200, 404)  # authenticated (route name may differ); never 401
    assert client.get("/api/me", headers={"Authorization": f"Bearer {token}", "X-Group-Id": "1"}).get_json()["active"]["group_id"] == 1


def test_email_login_and_wrong_password(client):
    assert login(client, "baraka.dev@example.com").status_code == 200
    bad = login(client, "baraka.dev@example.com", "wrong-password")
    assert bad.status_code == 401 and bad.get_json()["code"] == "BAD_CREDENTIALS"
    assert login(client, "0799999999").status_code == 401


def test_token_dies_when_admin_changes_the_password(client, sql):
    from werkzeug.security import generate_password_hash
    token = login(client, "0700000005").get_json()["access_token"]   # Rehema
    h = {"Authorization": f"Bearer {token}"}
    assert client.get("/api/me", headers=h).status_code == 200
    old = sql("SELECT password FROM members WHERE phone LIKE %s", ('%700000005',))[0]["password"]
    sql("UPDATE members SET password = %s WHERE phone LIKE %s", (generate_password_hash("new-pass-123"), '%700000005'))
    try:
        assert client.get("/api/me", headers=h).status_code == 401
        assert login(client, "0700000005", "new-pass-123").status_code == 200
    finally:
        sql("UPDATE members SET password = %s WHERE phone LIKE %s", (old, '%700000005'))


def test_forged_token_is_refused(client):
    import jwt
    fake = jwt.encode({"iss": "loopay", "aud": "loopay-app", "kind": "password", "sub": "member:1", "mids": [1],
                       "pwv": "x", "exp": 9999999999}, "not-the-secret-" + "y" * 40, algorithm="HS256")
    assert client.get("/api/me", headers={"Authorization": f"Bearer {fake}"}).status_code == 401


def test_password_login_device_gets_pushes(client, sql):
    token = login(client, "0700000004").get_json()["access_token"]   # Juma
    h = {"Authorization": f"Bearer {token}", "X-Group-Id": "1"}
    t = "ExponentPushToken[pwlogindevice12345]"
    try:
        assert client.post("/api/devices/register", json={"token": t, "platform": "android"}, headers=h).status_code == 200
        row = sql("SELECT auth_user_id, member_ids FROM device_tokens WHERE expo_token = %s", (t,))[0]
        assert row["auth_user_id"] is None and row["member_ids"]
        from db import get_db
        from push import _tokens_for_members
        from app import app
        with app.app_context():
            assert t in _tokens_for_members(get_db(), row["member_ids"])
        assert client.post("/api/devices/unregister", json={"token": t}, headers=h).get_json()["removed"] == 1
    finally:
        sql("DELETE FROM device_tokens WHERE expo_token = %s", (t,))
