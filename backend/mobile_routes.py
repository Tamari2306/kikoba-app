"""
mobile_routes.py: new endpoints for the Loopay app (all additive).

  POST /api/devices/register    {token, platform}   Bearer required
  POST /api/devices/unregister  {token}             Bearer required
  GET  /api/app-config                              public
  POST /api/account/delete      {confirm: "DELETE"} Bearer required
  GET  /api/profits/summary                         admin; respects the group's profits lock
"""
import os
import re

from flask import current_app, g, jsonify, request, session

import psycopg2

from db import get_cursor, get_db

EXPO_TOKEN_RE = re.compile(r"^(Expo|Exponent)PushToken\[[A-Za-z0-9_\-]{10,}\]$")


def _error(status, code, message, **extra):
    resp = jsonify({"error": message, "code": code, **extra})
    resp.status_code = status
    return resp


def _bearer_user():
    if not g.get("bearer_auth") or not g.get("bearer_payload"):
        return None
    return g.bearer_payload["sub"]


def init_mobile_routes(app):

    @app.route("/api/devices/register", methods=["POST"])
    def devices_register():
        uid = _bearer_user()
        if not uid:
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        data = request.get_json(silent=True) or {}
        token = str(data.get("token") or "").strip()
        platform = str(data.get("platform") or "").strip().lower()
        if not EXPO_TOKEN_RE.match(token):
            return _error(400, "VALIDATION", "token must be an Expo push token")
        if platform not in ("ios", "android"):
            return _error(400, "VALIDATION", "platform must be ios or android")
        db = get_db()
        cur = get_cursor(db)
        cur.execute(
            """INSERT INTO device_tokens (auth_user_id, expo_token, platform)
               VALUES (%s::uuid, %s, %s)
               ON CONFLICT (expo_token) DO UPDATE
                 SET auth_user_id = EXCLUDED.auth_user_id, platform = EXCLUDED.platform, last_seen_at = NOW()""",
            (uid, token, platform),
        )
        db.commit()
        cur.close()
        return jsonify({"status": "success"})

    @app.route("/api/devices/unregister", methods=["POST"])
    def devices_unregister():
        uid = _bearer_user()
        if not uid:
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        token = str((request.get_json(silent=True) or {}).get("token") or "").strip()
        db = get_db()
        cur = get_cursor(db)
        cur.execute("DELETE FROM device_tokens WHERE expo_token = %s AND auth_user_id = %s::uuid", (token, uid))
        removed = cur.rowcount
        db.commit()
        cur.close()
        return jsonify({"status": "success", "removed": removed})

    @app.route("/api/app-config", methods=["GET"])
    def app_config():
        """Public. Lets the app force an update or show a maintenance notice."""
        min_v = os.environ.get("APP_MIN_VERSION", "1.0.0")
        return jsonify({
            "min_version": min_v,
            "latest_version": os.environ.get("APP_LATEST_VERSION", min_v),
            "store_urls": {
                "android": os.environ.get("APP_STORE_URL_ANDROID") or None,
                "ios": os.environ.get("APP_STORE_URL_IOS") or None,
            },
            "maintenance": os.environ.get("APP_MAINTENANCE", "0") == "1",
            "message": os.environ.get("APP_MESSAGE") or None,
        })

    @app.route("/api/account/delete", methods=["POST"])
    def account_delete():
        """
        Delete the caller's account (app-store requirement):
          * refuse if they are the only active admin of any group (409 SOLE_ADMIN),
          * anonymise their member rows (name, phone, email, password, login link) and deactivate them,
          * delete their device tokens and their Supabase login,
          * KEEP every financial record (contributions, loans, rejesho, penalties, expenses, checks).
        """
        uid = _bearer_user()
        if not uid:
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        if (request.get_json(silent=True) or {}).get("confirm") != "DELETE":
            return _error(400, "VALIDATION", 'Send {"confirm": "DELETE"} to delete the account')

        memberships = g.get("bearer_memberships") or []
        db = get_db()
        cur = get_cursor(db)
        try:
            blocked = []
            for m in memberships:
                if m["role"] != "admin":
                    continue
                cur.execute(
                    """SELECT COUNT(*) AS n FROM members
                       WHERE group_id = %s AND role = 'admin' AND COALESCE(is_active, 1) = 1 AND id <> %s""",
                    (m["group_id"], m["member_id"]),
                )
                if cur.fetchone()["n"] == 0:
                    blocked.append({"group_id": m["group_id"], "group_name": m["group_name"]})
            if blocked:
                cur.close()
                return _error(409, "SOLE_ADMIN", "Make another member admin before deleting your account", groups=blocked)

            ids = [m["member_id"] for m in memberships]
            cur.execute(
                """UPDATE members
                   SET name = 'Mwanachama aliyefutwa #' || id, phone = NULL, email = NULL, password = NULL,
                       user_id = NULL, is_active = 0
                   WHERE user_id = %s::uuid OR id = ANY(%s)""",
                (uid, ids),
            )
            for m in memberships:
                cur.execute(
                    """INSERT INTO audit_log (group_id, actor_id, actor_name, actor_role, action, summary)
                       VALUES (%s, %s, %s, %s, 'account_deleted', %s)""",
                    (m["group_id"], m["member_id"], f"Mwanachama aliyefutwa #{m['member_id']}", m["role"],
                     "A member deleted their Loopay account. Their records are kept; their name and contacts were removed."),
                )
            cur.execute("DELETE FROM device_tokens WHERE auth_user_id = %s::uuid", (uid,))
            # Remove the Supabase login itself (backend connects as the database owner).
            cur.execute("DELETE FROM auth.users WHERE id = %s::uuid", (uid,))
            db.commit()
        except Exception as e:
            db.rollback()
            cur.close()
            print(f"account delete failed: {e}")
            return _error(500, "SERVER", "Could not delete the account. Nothing was changed.")
        cur.close()
        return jsonify({"status": "success"})


def init_profit_routes(app):

    @app.route("/api/profits/summary", methods=["GET"])
    def profits_summary():
        """
        Same numbers as POST /api/profits (the web Profits page), but only when the group's
        profit report is unlocked (groups.profits_unlocked), exactly like /profits-page.
        Admin only (same as the web page). Read-only.
        """
        if not session.get("role"):
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        if session.get("role") != "admin":
            return _error(403, "FORBIDDEN", "Admin access required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        cur = get_cursor(get_db())
        cur.execute("SELECT profits_unlocked FROM groups WHERE id = %s", (group_id,))
        row = cur.fetchone()
        cur.close()
        if not (row and row.get("profits_unlocked")):
            return _error(403, "PROFITS_LOCKED", "The profit report is not unlocked for this group")
        # Reuse the existing calculation untouched (Net-savings rule lives in app.py).
        resp = current_app.view_functions["calculate_profits"]()
        body = resp.get_json(silent=True) if hasattr(resp, "get_json") else None
        if isinstance(body, dict) and body.get("error"):
            # e.g. every member's Hisa is used up by loans/penalties: nothing qualifies for profit
            return _error(409, "NO_PROFIT_UNITS", body["error"])
        return resp


EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def init_member_contact_routes(app):

    @app.route("/api/members/<int:member_id>/contact", methods=["GET", "PUT"])
    def member_contact(member_id):
        """
        Admin: read / set a member's login email (members.email). A member signs up in the app with
        this email and is linked to their member record automatically. Not money data; audited.
        GET -> {"id","name","phone","email","linked"}   PUT {"email": "..." | ""}
        """
        if session.get("role") != "admin":
            return _error(403, "FORBIDDEN", "Admin access required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        db = get_db()
        cur = get_cursor(db)
        cur.execute("SELECT id, name, phone, email, user_id, is_system FROM members WHERE id = %s AND group_id = %s",
                    (member_id, group_id))
        m = cur.fetchone()
        if not m or m["is_system"]:
            cur.close()
            return _error(404, "NOT_FOUND", "Member not found in this group")
        if request.method == "GET":
            cur.close()
            return jsonify({"id": m["id"], "name": m["name"], "phone": m["phone"], "email": m["email"],
                            "linked": m["user_id"] is not None})
        email = str((request.get_json(silent=True) or {}).get("email") or "").strip().lower()
        if email and not EMAIL_RE.match(email):
            cur.close()
            return _error(400, "VALIDATION", "That email address does not look right")
        if email:
            cur.execute("SELECT id FROM members WHERE group_id = %s AND lower(email) = %s AND id <> %s",
                        (group_id, email, member_id))
            if cur.fetchone():
                cur.close()
                return _error(409, "EMAIL_TAKEN", "Another member of this group already uses this email")
        cur.execute("UPDATE members SET email = %s WHERE id = %s AND group_id = %s", (email or None, member_id, group_id))
        cur.execute(
            """INSERT INTO audit_log (group_id, actor_id, actor_name, actor_role, action, summary)
               VALUES (%s, %s, %s, %s, 'set_member_email', %s)""",
            (group_id, session.get("member_id"), session.get("member_name"), session.get("role"),
             f"Set the app login email of {m['name']}" if email else f"Removed the app login email of {m['name']}"),
        )
        db.commit()
        cur.close()
        return jsonify({"status": "success"})


STATEMENT_MAX_BYTES = 5 * 1024 * 1024
STATEMENT_TYPES = {
    "application/pdf": ".pdf", "image/jpeg": ".jpg", "image/png": ".png", "image/heic": ".heic",
    "text/csv": ".csv", "application/vnd.ms-excel": ".xls",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
}


def init_statement_routes(app):
    """
    M-Koba statements attached to a Money Check (balance_checks row):
      POST /api/reconciliation/<check_id>/statement   treasurer/admin, multipart "file" (<= 5 MB)
      GET  /api/reconciliation/<check_id>/statement   any member of the group: the file itself
      GET  /api/reconciliation/statements             any member: which checks have a statement
    One statement per check (a retried upload gets 409 STATEMENT_EXISTS). Stored in the database.
    """
    from io import BytesIO
    from flask import send_file

    def _check_in_group(cur, check_id, group_id):
        cur.execute("SELECT id, as_of FROM balance_checks WHERE id = %s AND group_id = %s", (check_id, group_id))
        return cur.fetchone()

    @app.route("/api/reconciliation/<int:check_id>/statement", methods=["POST"])
    def statement_upload(check_id):
        if session.get("role") not in ("admin", "treasurer"):
            return _error(403, "FORBIDDEN", "Treasurer or admin access required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        f = request.files.get("file")
        if not f or not f.filename:
            return _error(400, "VALIDATION", "Attach the statement file")
        mime = (f.mimetype or "").lower()
        if mime not in STATEMENT_TYPES:
            return _error(400, "BAD_FILE_TYPE", "Upload a PDF, a photo (JPG/PNG) or a CSV/Excel export")
        data = f.read(STATEMENT_MAX_BYTES + 1)
        if not data:
            return _error(400, "VALIDATION", "The file is empty")
        if len(data) > STATEMENT_MAX_BYTES:
            return _error(413, "FILE_TOO_BIG", "The statement must be 5 MB or smaller")
        db = get_db()
        cur = get_cursor(db)
        if not _check_in_group(cur, check_id, group_id):
            cur.close()
            return _error(404, "NOT_FOUND", "Money check not found in this group")
        cur.execute("SELECT id FROM balance_check_statements WHERE check_id = %s", (check_id,))
        if cur.fetchone():
            cur.close()
            return _error(409, "STATEMENT_EXISTS", "This money check already has a statement")
        name = re.sub(r"[^A-Za-z0-9._ -]", "_", f.filename)[:120]
        cur.execute(
            """INSERT INTO balance_check_statements
                 (group_id, check_id, filename, mime_type, size_bytes, data, uploaded_by, uploaded_by_name)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
            (group_id, check_id, name, mime, len(data), psycopg2.Binary(data), session.get("member_id"), session.get("member_name")),
        )
        new_id = cur.fetchone()["id"]
        cur.execute(
            """INSERT INTO audit_log (group_id, actor_id, actor_name, actor_role, action, summary)
               VALUES (%s, %s, %s, %s, 'attach_statement', %s)""",
            (group_id, session.get("member_id"), session.get("member_name"), session.get("role"),
             f"Attached the statement '{name}' to money check #{check_id}"),
        )
        db.commit()
        cur.close()
        return jsonify({"status": "success", "id": new_id})

    @app.route("/api/reconciliation/<int:check_id>/statement", methods=["GET"])
    def statement_download(check_id):
        if not session.get("role"):
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        cur = get_cursor(get_db())
        cur.execute(
            "SELECT filename, mime_type, data FROM balance_check_statements WHERE check_id = %s AND group_id = %s",
            (check_id, group_id),
        )
        row = cur.fetchone()
        cur.close()
        if not row:
            return _error(404, "NOT_FOUND", "No statement for this money check")
        return send_file(BytesIO(bytes(row["data"])), mimetype=row["mime_type"], as_attachment=True, download_name=row["filename"])

    @app.route("/api/reconciliation/statements", methods=["GET"])
    def statement_list():
        if not session.get("role"):
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        cur = get_cursor(get_db())
        cur.execute(
            """SELECT check_id, filename, mime_type, size_bytes, uploaded_by_name, created_at::text AS created_at
               FROM balance_check_statements WHERE group_id = %s ORDER BY check_id DESC""",
            (group_id,),
        )
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
        return jsonify({"statements": rows})


# ---------------------------------------------------------------- money-out notifications
MONEY_OUT_ENDPOINTS = ("add_loan", "expenses_add", "record_jamii_deduction")
PUSH_IN_BACKGROUND = True   # tests switch this off to run the send inline


def _tzs_text(v):
    try:
        return f"TZS {float(v):,.0f}"
    except (TypeError, ValueError):
        return "TZS ?"


def _money_out_message(cur, endpoint, body, group_id):
    """(title, body, data) in Swahili for a successful money-out action, or None."""
    if endpoint == "add_loan":
        cur.execute("SELECT name FROM members WHERE id = %s AND group_id = %s", (body.get("member_id"), group_id))
        m = cur.fetchone()
        who = m["name"] if m else "mwanachama"
        return ("Mkopo umetolewa",
                f"{_tzs_text(body.get('principal'))} imetolewa kama mkopo kwa {who}.",
                {"type": "money_out", "kind": "loan", "url": "/activity"})
    if endpoint == "expenses_add":
        to = str(body.get("paid_to") or "").strip()
        what = str(body.get("description") or body.get("category") or "").strip()
        detail = " · ".join(x for x in (to, what) if x)[:120]
        return ("Pesa imetoka: matumizi",
                f"{_tzs_text(body.get('amount'))} imetumika" + (f" ({detail})." if detail else "."),
                {"type": "money_out", "kind": "expense", "url": "/activity"})
    if endpoint == "record_jamii_deduction":
        return ("Pesa imetoka: Jamii",
                f"{_tzs_text(body.get('amount'))} imetolewa kutoka mfuko wa Jamii.",
                {"type": "money_out", "kind": "jamii", "url": "/activity"})
    return None


def _send_in_background(dsn, member_ids, title, text, data):
    """
    Runs in its own thread with its OWN short-lived connection: the request's pool is a
    SimpleConnectionPool, which must not be shared across threads.
    """
    from push import send_push

    conn = None
    try:
        if dsn.startswith("postgres://"):
            dsn = dsn.replace("postgres://", "postgresql://", 1)
        conn = psycopg2.connect(dsn, connect_timeout=10)
        send_push(conn, member_ids, title, text, data)
        conn.commit()
    except Exception as e:  # never let a notification failure surface anywhere
        print(f"money-out push failed: {e}")
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def init_money_out_push(app):
    """
    After money leaves the group (loan issued, expense, Jamii deduction) and the action
    succeeded, every active member with the app gets a push notification. Works for actions
    recorded on the web too. Replays of the same Idempotency-Key never notify twice.
    Push via Expo is free; members without the app get nothing (no SMS).
    """
    import threading

    @app.after_request
    def _money_out_push(response):
        try:
            if (request.method != "POST" or request.endpoint not in MONEY_OUT_ENDPOINTS
                    or response.status_code >= 400 or response.headers.get("Idempotent-Replayed")):
                return response
            group_id = session.get("group_id")
            if not group_id:
                return response
            db = get_db()
            cur = get_cursor(db)
            msg = _money_out_message(cur, request.endpoint, request.get_json(silent=True) or {}, group_id)
            cur.execute(
                "SELECT id FROM members WHERE group_id = %s AND COALESCE(is_active, 1) = 1 AND COALESCE(is_system, 0) = 0",
                (group_id,),
            )
            member_ids = [r["id"] for r in cur.fetchall()]
            cur.close()
            if not msg or not member_ids:
                return response
            title, text, data = msg
            if PUSH_IN_BACKGROUND:
                dsn = current_app.config.get("DATABASE_URL") or os.environ.get("DATABASE_URL", "")
                threading.Thread(target=_send_in_background, args=(dsn, member_ids, title, text, data), daemon=True).start()
            else:
                from push import send_push
                send_push(db, member_ids, title, text, data)
                db.commit()
        except Exception as e:
            print(f"money-out push error: {e}")
            try:
                get_db().rollback()
            except Exception:
                pass
        return response
