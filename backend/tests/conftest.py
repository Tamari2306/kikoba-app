"""
Test setup. Integration tests run against loopay-dev ONLY (same guard as dev/seed_dev.py):
the dev database is re-seeded once per test session, so every run starts from the same fake data.

Tokens are signed with a key generated here; jwt_verify.key_resolver is pointed at its public key,
so tests exercise the real verification code without needing Supabase to issue tokens.
The `sub` of test tokens is the real auth.users id of the dev test logins (FKs need it).
"""
import os
import sys
import time
import uuid
from pathlib import Path

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "dev"))
sys.path.insert(0, str(ROOT / "backend"))
os.environ.setdefault("PYTHONIOENCODING", "utf-8")
os.environ.setdefault("LOOPAY_TOKEN_SECRET", "test-only-secret-" + "x" * 40)

TEST_KEY = ec.generate_private_key(ec.SECP256R1())
OTHER_KEY = ec.generate_private_key(ec.SECP256R1())


def make_token(sub, email=None, *, key=TEST_KEY, alg="ES256", exp_in=3600, aud="authenticated", role="authenticated", **extra):
    now = int(time.time())
    payload = {"sub": sub, "aud": aud, "role": role, "iat": now, "exp": now + exp_in, "email": email or "", **extra}
    return jwt.encode(payload, key, algorithm=alg, headers={"kid": "test-key"})


@pytest.fixture(autouse=True)
def _test_keys(monkeypatch):
    import jwt_verify

    def resolver(token, alg):
        if alg == "ES256":
            return TEST_KEY.public_key()
        return jwt_verify._default_key_resolver(token, alg)

    monkeypatch.setattr(jwt_verify, "key_resolver", resolver)


@pytest.fixture(scope="session")
def seeded():
    """Load .env.dev (refuses non-dev URLs) and reset the dev data once."""
    import seed_dev
    import psycopg2

    url = seed_dev.load_env()
    seed_dev.PASSWORD = os.environ.get("DEV_SEED_PASSWORD", "change-me-dev-password")
    conn = psycopg2.connect(url)
    try:
        # Dev only (load_env refused anything else): end stale "idle in transaction" sessions left
        # by an interrupted earlier run, or the TRUNCATE in the seed waits for them and times out.
        with conn.cursor() as cur:
            cur.execute(
                """SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                   WHERE datname = current_database() AND pid <> pg_backend_pid()
                     AND state = 'idle in transaction' AND usename = current_user"""
            )
        conn.commit()
        seed_dev.seed_sql(conn)
    finally:
        conn.close()
    return url


@pytest.fixture(scope="session")
def app(seeded):
    os.chdir(ROOT / "backend")
    from app import app as flask_app

    flask_app.config["TESTING"] = True
    return flask_app


@pytest.fixture()
def client(app):
    return app.test_client()


@pytest.fixture(scope="session")
def sql(seeded):
    """Run a query against the dev DB and return rows as dicts."""
    import psycopg2
    import psycopg2.extras

    conn = psycopg2.connect(seeded)
    conn.autocommit = True

    def run(q, params=()):
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(q, params)
            return cur.fetchall() if cur.description else []

    yield run
    conn.close()


@pytest.fixture(scope="session")
def users(sql):
    rows = sql("SELECT id::text, email FROM auth.users WHERE email IN ('asha.dev@example.com', 'neema.dev@example.com')")
    found = {r["email"].split(".")[0]: r["id"] for r in rows}
    if len(found) != 2:
        pytest.skip("dev test logins asha.dev / neema.dev are missing in loopay-dev Auth")
    return found


@pytest.fixture()
def asha(users):
    """Admin of group 1 (Upendo)."""
    return {"Authorization": f"Bearer {make_token(users['asha'], 'asha.dev@example.com')}", "X-Group-Id": "1"}


@pytest.fixture()
def neema(users):
    """Plain member of groups 1 and 2."""
    return {"Authorization": f"Bearer {make_token(users['neema'], 'neema.dev@example.com')}", "X-Group-Id": "1"}


@pytest.fixture()
def temp_user(sql):
    """A throwaway Supabase login + member in group 2, for account deletion tests."""
    uid = str(uuid.uuid4())
    email = f"temp-{uid[:8]}@example.com"
    sql(
        """INSERT INTO auth.users (id, instance_id, aud, role, email, created_at, updated_at)
           VALUES (%s, '00000000-0000-0000-0000-000000000000', 'authenticated', 'authenticated', %s, now(), now())""",
        (uid, email),
    )
    member = sql(
        """INSERT INTO members (name, phone, email, joined_date, group_id, is_system, role, is_active)
           VALUES ('Temp Tester', '255799999999', %s, '2026-01-01', 2, 0, 'member', 1) RETURNING id""",
        (email,),
    )[0]["id"]
    sql("INSERT INTO contributions (group_id, member_id, type, amount, date) VALUES (2, %s, 'hisa', 10000, '2026-11-01')", (member,))
    yield {"uid": uid, "email": email, "member_id": member,
           "headers": {"Authorization": f"Bearer {make_token(uid, email)}", "X-Group-Id": "2"}}
    sql("UPDATE members SET user_id = NULL WHERE user_id = %s", (uid,))
    sql("DELETE FROM auth.users WHERE id = %s", (uid,))
