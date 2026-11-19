"""
idempotency.py: `@idempotent` for money-creating POST routes.

Only active when the request carries an `Idempotency-Key` header (the mobile app always sends one;
the web app doesn't, so it is unaffected).

  first request with a key      -> row stored as 'pending' (committed), route runs, response stored
  same key + same request again -> stored response replayed (header Idempotent-Replayed: true),
                                   the route does NOT run again: no duplicate money rows
  same key, different request   -> 422 IDEMPOTENCY_KEY_REUSED
  same key while first in flight-> 409 IDEMPOTENCY_IN_PROGRESS (app refreshes from the server)
  route answered 5xx or crashed -> row deleted so a retry can run normally

Keys are scoped per caller (Supabase user id for Bearer clients, member id for cookie sessions)
and per group, so two people can never collide.
"""
import hashlib
import json
from functools import wraps

from flask import g, jsonify, make_response, request, session

from db import get_cursor, get_db

MAX_KEY_LEN = 200


def _error(status, code, message):
    resp = jsonify({"error": message, "code": code})
    resp.status_code = status
    return resp


def _scope():
    if g.get("bearer_auth") and g.get("bearer_payload"):
        who = f"user:{g.bearer_payload['sub']}"
    else:
        who = f"member:{session.get('member_id')}"
    return f"{who}|group:{session.get('group_id')}"


def _request_hash():
    h = hashlib.sha256()
    h.update(request.method.encode())
    h.update(b"\0")
    h.update(request.path.encode())
    h.update(b"\0")
    body = request.get_json(silent=True)
    h.update(json.dumps(body, sort_keys=True, separators=(",", ":")).encode() if body is not None else request.get_data())
    return h.hexdigest()


def idempotent(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        key = request.headers.get("Idempotency-Key", "").strip()
        if not key:
            return f(*args, **kwargs)
        if len(key) > MAX_KEY_LEN:
            return _error(400, "BAD_IDEMPOTENCY_KEY", "Idempotency-Key is too long")

        db = get_db()
        scope, req_hash = _scope(), _request_hash()
        cur = get_cursor(db)
        try:
            cur.execute(
                """INSERT INTO idempotency_keys (scope, key, method, path, request_hash, state)
                   VALUES (%s, %s, %s, %s, %s, 'pending')
                   ON CONFLICT (scope, key) DO NOTHING
                   RETURNING id""",
                (scope, key, request.method, request.path, req_hash),
            )
            row = cur.fetchone()
            db.commit()
        except Exception:
            db.rollback()
            cur.close()
            raise

        if row is None:
            cur.execute(
                "SELECT request_hash, state, status_code, response_body FROM idempotency_keys WHERE scope = %s AND key = %s",
                (scope, key),
            )
            prev = cur.fetchone()
            cur.close()
            if prev is None:  # deleted between our insert and select: treat as in progress
                return _error(409, "IDEMPOTENCY_IN_PROGRESS", "This request is still being processed")
            if prev["request_hash"] != req_hash:
                return _error(422, "IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was used for a different request")
            if prev["state"] != "done":
                return _error(409, "IDEMPOTENCY_IN_PROGRESS", "This request is still being processed")
            resp = make_response(prev["response_body"] or "", prev["status_code"])
            resp.headers["Content-Type"] = "application/json"
            resp.headers["Idempotent-Replayed"] = "true"
            return resp

        row_id = row["id"]
        cur.close()
        try:
            resp = make_response(f(*args, **kwargs))
        except Exception:
            _forget(row_id)
            raise
        if resp.status_code >= 500:
            _forget(row_id)
            return resp
        db = get_db()
        cur = get_cursor(db)
        try:
            cur.execute(
                "UPDATE idempotency_keys SET state = 'done', status_code = %s, response_body = %s, completed_at = NOW() WHERE id = %s",
                (resp.status_code, resp.get_data(as_text=True), row_id),
            )
            db.commit()
        except Exception:
            db.rollback()
        finally:
            cur.close()
        return resp

    return wrapper


def _forget(row_id):
    db = get_db()
    try:
        db.rollback()
        cur = get_cursor(db)
        cur.execute("DELETE FROM idempotency_keys WHERE id = %s", (row_id,))
        db.commit()
        cur.close()
    except Exception:
        db.rollback()
