"""
Phone/email + password login for the Loopay app: the same credentials members use on the web
(members.password, set by an admin), for people who have no Supabase account.

POST /api/auth/password-login {identifier, password}
  -> {access_token, expires_at}  (HS256 JWT signed with LOOPAY_TOKEN_SECRET, 60 days)

The token names the member rows the password unlocked (one per group) and a fingerprint of their
password hashes. It stops working as soon as an admin changes the password, the member is
deactivated, or LOOPAY_TOKEN_SECRET changes. Supabase tokens keep working exactly as before.
"""
import hashlib
import os
import threading
import time

import jwt
from flask import jsonify, request
from werkzeug.security import check_password_hash

from db import get_cursor, get_db

ISSUER = "loopay"
AUDIENCE = "loopay-app"
TTL_SECONDS = 60 * 24 * 3600
MIN_SECRET_LEN = 32

# Simple brute-force brake per process: 8 failures per identifier per 15 minutes.
_FAILS = {}
_FAILS_LOCK = threading.Lock()
MAX_FAILS = 8
WINDOW = 15 * 60


class InvalidPasswordToken(Exception):
    pass


def _secret():
    s = os.environ.get("LOOPAY_TOKEN_SECRET", "")
    return s if len(s) >= MIN_SECRET_LEN else None


def is_password_token(token):
    """True if the token claims to be ours (checked properly by verify())."""
    try:
        return jwt.decode(token, options={"verify_signature": False}).get("iss") == ISSUER
    except jwt.PyJWTError:
        return False


def _fingerprint(hashes):
    return hashlib.sha256("|".join(sorted(h or "" for h in hashes)).encode()).hexdigest()[:24]


def phone_variants(identifier):
    p = identifier.replace(" ", "").replace("-", "")
    digits = p.lstrip("+")
    out = {p, digits, "+" + digits}
    if digits.startswith("255") and len(digits) > 3:
        out |= {"0" + digits[3:], digits[3:]}
    elif digits.startswith("0") and len(digits) >= 9:
        out |= {"255" + digits[1:], "+255" + digits[1:], digits[1:]}
    elif len(digits) == 9:
        out |= {"0" + digits, "255" + digits, "+255" + digits}
    return sorted(out)


def _rows_for(cur, identifier):
    is_phone = identifier.replace(" ", "").replace("-", "").lstrip("+").isdigit()
    if is_phone:
        cur.execute(
            """SELECT id, password FROM members
               WHERE phone = ANY(%s::text[]) AND COALESCE(is_active, 1) = 1 AND password IS NOT NULL
               ORDER BY id""",
            (phone_variants(identifier),),
        )
    else:
        cur.execute(
            """SELECT id, password FROM members
               WHERE lower(email) = lower(%s) AND COALESCE(is_active, 1) = 1 AND password IS NOT NULL
               ORDER BY id""",
            (identifier,),
        )
    return cur.fetchall()


def issue(member_ids, hashes):
    secret = _secret()
    now = int(time.time())
    payload = {
        "iss": ISSUER, "aud": AUDIENCE, "kind": "password",
        "sub": f"member:{member_ids[0]}", "mids": list(member_ids),
        "pwv": _fingerprint(hashes), "iat": now, "exp": now + TTL_SECONDS,
    }
    return jwt.encode(payload, secret, algorithm="HS256"), payload["exp"]


def verify(token):
    secret = _secret()
    if not secret:
        raise InvalidPasswordToken("LOOPAY_TOKEN_SECRET not configured")
    try:
        payload = jwt.decode(token, secret, algorithms=["HS256"], audience=AUDIENCE, issuer=ISSUER,
                             options={"require": ["exp", "sub", "mids", "pwv"]})
    except jwt.PyJWTError as e:
        raise InvalidPasswordToken(str(e)) from e
    if not isinstance(payload.get("mids"), list) or not payload["mids"]:
        raise InvalidPasswordToken("no members")
    return payload


def memberships(db, payload):
    """Active memberships for a verified password token, or None if the password has changed since."""
    cur = get_cursor(db)
    cur.execute(
        """SELECT m.id AS member_id, m.name, m.group_id, m.role, m.is_system, m.password,
                  g.name AS group_name
           FROM members m JOIN groups g ON g.id = m.group_id
           WHERE m.id = ANY(%s) AND COALESCE(m.is_active, 1) = 1 AND m.password IS NOT NULL
           ORDER BY g.name, m.id""",
        ([int(x) for x in payload["mids"]],),
    )
    rows = cur.fetchall()
    cur.close()
    if not rows or _fingerprint([r["password"] for r in rows]) != payload["pwv"]:
        return None
    out, seen = [], set()
    for r in rows:
        if r["group_id"] in seen:
            continue
        seen.add(r["group_id"])
        out.append({
            "member_id": r["member_id"], "group_id": r["group_id"], "group_name": r["group_name"],
            "role": (r["role"] or ("admin" if r["is_system"] else "member")).strip().lower(), "name": r["name"],
        })
    return out


def _too_many(key):
    now = time.time()
    with _FAILS_LOCK:
        hits = [t for t in _FAILS.get(key, []) if now - t < WINDOW]
        _FAILS[key] = hits
        return len(hits) >= MAX_FAILS


def _fail(key):
    with _FAILS_LOCK:
        _FAILS.setdefault(key, []).append(time.time())


def init_password_login(app):

    @app.route("/api/auth/password-login", methods=["POST"])
    def password_login():
        if not _secret():
            return jsonify({"error": "Phone login is not configured on the server", "code": "NOT_CONFIGURED"}), 503
        body = request.get_json(silent=True) or {}
        identifier = str(body.get("identifier") or "").strip()
        password = str(body.get("password") or "")
        if not identifier or not password:
            return jsonify({"error": "Enter your phone number or email and password", "code": "VALIDATION"}), 400
        key = identifier.lower().replace(" ", "")
        if _too_many(key):
            return jsonify({"error": "Too many attempts. Wait 15 minutes and try again.", "code": "TOO_MANY_ATTEMPTS"}), 429

        cur = get_cursor(get_db())
        rows = _rows_for(cur, identifier)
        cur.close()
        ok = [r for r in rows if check_password_hash(r["password"], password)]
        if not ok:
            _fail(key)
            return jsonify({"error": "Wrong phone/email or password", "code": "BAD_CREDENTIALS"}), 401
        token, exp = issue([r["id"] for r in ok], [r["password"] for r in ok])
        return jsonify({"access_token": token, "expires_at": exp})


# ── Create a group from the app (same steps as the web /signup + /create-group) ──────────────
_SIGNUPS = {}
MAX_SIGNUPS_PER_HOUR = 5


def _client_ip():
    fwd = request.headers.get("X-Forwarded-For", "")
    return (fwd.split(",")[0].strip() if fwd else request.remote_addr) or "?"


def init_group_signup(app, create_group_fn, first_bill_fn):
    """POST /api/auth/register-group {name, phone, email?, password, group_name}
    -> {access_token, expires_at, group_id}. The new person becomes the group's admin."""
    import re
    from werkzeug.security import generate_password_hash

    email_re = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

    @app.route("/api/auth/register-group", methods=["POST"])
    def register_group():
        if not _secret():
            return jsonify({"error": "Phone login is not configured on the server", "code": "NOT_CONFIGURED"}), 503
        b = request.get_json(silent=True) or {}
        name = str(b.get("name") or "").strip()
        phone = str(b.get("phone") or "").strip().replace(" ", "").replace("-", "")
        email = str(b.get("email") or "").strip().lower()
        password = str(b.get("password") or "")
        group_name = str(b.get("group_name") or "").strip()
        digits = phone.replace(" ", "").replace("-", "").lstrip("+")
        if len(name) < 2 or len(name) > 80:
            return jsonify({"error": "Enter your full name", "code": "VALIDATION", "field": "name"}), 400
        if not digits.isdigit() or not 9 <= len(digits) <= 13:
            return jsonify({"error": "Enter a valid phone number", "code": "VALIDATION", "field": "phone"}), 400
        if email and not email_re.match(email):
            return jsonify({"error": "Enter a valid email or leave it empty", "code": "VALIDATION", "field": "email"}), 400
        if len(password) < 6:
            return jsonify({"error": "Password must be at least 6 characters", "code": "VALIDATION", "field": "password"}), 400
        if len(group_name) < 2 or len(group_name) > 80:
            return jsonify({"error": "Group name is required", "code": "VALIDATION", "field": "group_name"}), 400

        db = get_db()
        cur = get_cursor(db)
        # Double tap / retry: same admin phone + same group name in the last 15 minutes -> same group.
        cur.execute(
            """SELECT m.id, m.password, g.id AS group_id FROM members m JOIN groups g ON g.id = m.group_id
               WHERE m.phone = ANY(%s::text[]) AND m.role = 'admin' AND lower(g.name) = lower(%s)
                 AND g.created_at > CURRENT_TIMESTAMP - INTERVAL '15 minutes' AND m.password IS NOT NULL""",
            (phone_variants(phone), group_name),
        )
        again = [r for r in cur.fetchall() if check_password_hash(r["password"], password)]
        if again:
            group_id = again[0]["group_id"]
        else:
            ip = _client_ip()
            now = time.time()
            with _FAILS_LOCK:
                recent = [t for t in _SIGNUPS.get(ip, []) if now - t < 3600]
                if len(recent) >= MAX_SIGNUPS_PER_HOUR:
                    cur.close()
                    return jsonify({"error": "Too many new groups from this connection. Try again later.", "code": "TOO_MANY_ATTEMPTS"}), 429
                _SIGNUPS[ip] = recent + [now]
            try:
                cur.execute(
                    """INSERT INTO members (name, phone, email, password, is_system, role, is_active, joined_date)
                       VALUES (%s, %s, %s, %s, 0, 'admin', 1, CURRENT_DATE) RETURNING id""",
                    (name, phone, email or None, generate_password_hash(password)),
                )
                admin_id = cur.fetchone()["id"]
                group_id = create_group_fn(db, group_name, admin_id)  # commits member + group + settings
            except Exception:
                db.rollback()
                cur.close()
                return jsonify({"error": "Unable to create the group. Please try again.", "code": "SERVER"}), 500
            try:
                first_bill_fn(db, group_id)
            except Exception:
                db.rollback()  # the web flow also carries on without the first bill

        rows = [r for r in _rows_for(cur, phone) if check_password_hash(r["password"], password)]
        cur.close()
        token, exp = issue([r["id"] for r in rows], [r["password"] for r in rows])
        return jsonify({"access_token": token, "expires_at": exp, "group_id": group_id}), 201
