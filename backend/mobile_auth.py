"""
mobile_auth.py: Bearer-token access for the Loopay mobile app.

Additive: requests WITHOUT `Authorization: Bearer` behave exactly as before (cookie sessions).
With a Bearer token:
  * the token is verified strictly (jwt_verify); failure -> 401 JSON,
  * the caller's active memberships are looked up (members.user_id, else the verified email/phone),
  * X-Group-Id selects the group and is honoured ONLY if the caller is an active member of it (else 403);
    with no header and exactly one membership, that group is used,
  * the same session keys the existing routes read are filled in for this request only
    (user_id, member_id, group_id, role, member_name). Any cookie session sent along is ignored,
    and no session cookie is ever written back to a Bearer client,
  * guards that would redirect to /login (PDF routes) answer with JSON 401/403 instead.
Also adds GET /api/me.
"""
from flask import g, jsonify, request, session
from flask.sessions import SecureCookieSessionInterface

from db import get_cursor, get_db
import password_login
from jwt_verify import InvalidToken, verify


# Routes a signed-in user may call before choosing a group.
GROUPLESS_EXACT = ("/api/me", "/api/app-config", "/api/account/delete")
GROUPLESS_PREFIXES = ("/api/auth/", "/api/devices/")


def _error(status, code, message):
    resp = jsonify({"error": message, "code": code})
    resp.status_code = status
    return resp


def _phone_variants(phone: str):
    """Supabase stores phones as 2557XXXXXXXX; members.phone may be 07..., +255..., 255..."""
    p = (phone or "").strip().replace(" ", "").replace("-", "")
    if not p:
        return []
    p = p.lstrip("+")
    out = {p, "+" + p}
    if p.startswith("255") and len(p) > 3:
        out |= {"0" + p[3:], p[3:]}
    return sorted(out)


def find_memberships(db, payload):
    """Active memberships for a verified token payload, linking members.user_id on first use."""
    uid = payload["sub"]
    email = (payload.get("email") or "").strip()
    phones = _phone_variants(payload.get("phone") or "")
    cur = get_cursor(db)
    cur.execute(
        """
        SELECT m.id AS member_id, m.name, m.group_id, m.role, m.is_system, m.user_id,
               g.name AS group_name
        FROM members m
        JOIN groups g ON g.id = m.group_id
        WHERE COALESCE(m.is_active, 1) = 1
          AND (
                m.user_id = %s::uuid
             OR (m.user_id IS NULL AND %s <> '' AND lower(m.email) = lower(%s))
             OR (m.user_id IS NULL AND m.phone = ANY(%s::text[]))
          )
        ORDER BY g.name, m.id
        """,
        (uid, email, email, phones),
    )
    rows = cur.fetchall()
    seen, out, to_link = set(), [], []
    for r in rows:
        if r["group_id"] in seen:
            continue
        seen.add(r["group_id"])
        role = (r["role"] or ("admin" if r["is_system"] else "member")).strip().lower()
        out.append({
            "member_id": r["member_id"], "group_id": r["group_id"], "group_name": r["group_name"],
            "role": role, "name": r["name"],
        })
        if r["user_id"] is None:
            to_link.append(r["member_id"])
    if to_link:
        try:
            cur.execute("UPDATE members SET user_id = %s::uuid WHERE id = ANY(%s) AND user_id IS NULL", (uid, to_link))
            db.commit()
        except Exception:
            db.rollback()
    cur.close()
    return out


class _BearerAwareSessionInterface(SecureCookieSessionInterface):
    """Never write a session cookie back to a Bearer client."""

    def save_session(self, app, sess, response):
        if g.get("bearer_auth"):
            return
        return super().save_session(app, sess, response)


def _bearer_before_request():
    header = request.headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        return None
    g.bearer_auth = True
    session.clear()  # ignore any cookie session that came along
    token = header[7:].strip()
    db = get_db()
    if password_login.is_password_token(token):
        # Phone/email + password login (members.password, same as the web app)
        try:
            payload = password_login.verify(token)
        except password_login.InvalidPasswordToken:
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        memberships = password_login.memberships(db, payload)
        if memberships is None:  # password changed or member deactivated since login
            return _error(401, "UNAUTHENTICATED", "Please sign in again")
    else:
        try:
            payload = verify(token)
        except InvalidToken:
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        memberships = find_memberships(db, payload)
    g.bearer_payload = payload
    g.bearer_memberships = memberships

    wanted = request.headers.get("X-Group-Id", "").strip()
    picked = None
    if wanted:
        if not wanted.isdigit():
            return _error(400, "BAD_GROUP_ID", "X-Group-Id must be a number")
        picked = next((m for m in memberships if m["group_id"] == int(wanted)), None)
        if picked is None:
            return _error(403, "NOT_A_MEMBER", "You are not an active member of this group")
    elif len(memberships) == 1:
        picked = memberships[0]

    if picked:
        session["user_id"] = picked["member_id"]
        session["member_id"] = picked["member_id"]
        session["group_id"] = picked["group_id"]
        session["role"] = picked["role"]
        session["member_name"] = picked["name"]
    g.bearer_membership = picked
    if picked is None and request.path not in GROUPLESS_EXACT and not request.path.startswith(GROUPLESS_PREFIXES):
        return _error(400, "NO_GROUP", "Choose a group: send X-Group-Id")
    return None


def _bearer_after_request(response):
    """Guards on non-/api routes redirect to /login; a Bearer client needs JSON instead."""
    if g.get("bearer_auth") and response.status_code in (301, 302) and "/login" in (response.location or ""):
        if g.get("bearer_membership") is None:
            return _error(400, "NO_GROUP", "No group selected")
        return _error(403, "FORBIDDEN", "Your role cannot open this")
    return response


def init_mobile_auth(app):
    app.session_interface = _BearerAwareSessionInterface()
    # Must run before every other before_request hook (the audit hook reads session["group_id"]).
    app.before_request_funcs.setdefault(None, []).insert(0, _bearer_before_request)
    app.after_request(_bearer_after_request)

    @app.route("/api/me", methods=["GET"])
    def api_me():
        """Who am I, which groups am I in, which one is active. Bearer or cookie session."""
        if g.get("bearer_auth"):
            p = g.bearer_payload
            m = g.get("bearer_membership")
            return jsonify({
                "user": {"auth_user_id": p["sub"], "email": p.get("email") or None, "phone": p.get("phone") or None},
                "active": {"group_id": m["group_id"], "member_id": m["member_id"], "role": m["role"], "name": m["name"]} if m else None,
                "groups": g.bearer_memberships,
            })
        if not session.get("role"):
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        cur = get_cursor(get_db())
        cur.execute("SELECT name FROM groups WHERE id = %s", (session.get("group_id"),))
        row = cur.fetchone()
        cur.close()
        active = {"group_id": session.get("group_id"), "member_id": session.get("member_id"),
                  "role": session.get("role"), "name": session.get("member_name")}
        return jsonify({
            "user": None,
            "active": active,
            "groups": [{**active, "group_name": row["name"] if row else None}],
        })
