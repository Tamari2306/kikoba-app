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


def _password_member_ids():
    """Member ids for a phone/email+password login, or None for a Supabase login."""
    p = g.get("bearer_payload") or {}
    return [int(x) for x in p["mids"]] if p.get("kind") == "password" else None


PREMIUM_ADDON = "sms_reminders"   # same key app.py uses; see premium_active() there


def _today_eat():
    from datetime import datetime, timedelta
    return (datetime.utcnow() + timedelta(hours=3)).date()


def premium_status(db, group_id):
    """{"active": bool, "until": "YYYY-MM-DD"|None} for the group's Premium add-on."""
    today = _today_eat()
    cur = get_cursor(db)
    try:
        cur.execute(
            """SELECT MAX(active_until) AS until FROM group_addons
               WHERE group_id = %s AND addon = %s AND active_from <= %s AND active_until >= %s""",
            (group_id, PREMIUM_ADDON, today, today),
        )
        row = cur.fetchone()
    except Exception as e:  # table missing on a fresh database
        print(f"premium status failed: {e}")
        db.rollback()
        row = None
    finally:
        cur.close()
    until = row["until"] if row else None
    return {"active": until is not None, "until": until.isoformat() if until else None}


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
        mids = _password_member_ids()
        if mids is not None:
            cur.execute(
                """INSERT INTO device_tokens (auth_user_id, member_ids, expo_token, platform)
                   VALUES (NULL, %s, %s, %s)
                   ON CONFLICT (expo_token) DO UPDATE
                     SET auth_user_id = NULL, member_ids = EXCLUDED.member_ids,
                         platform = EXCLUDED.platform, last_seen_at = NOW()""",
                (mids, token, platform),
            )
        else:
            cur.execute(
                """INSERT INTO device_tokens (auth_user_id, expo_token, platform)
                   VALUES (%s::uuid, %s, %s)
                   ON CONFLICT (expo_token) DO UPDATE
                     SET auth_user_id = EXCLUDED.auth_user_id, member_ids = NULL,
                         platform = EXCLUDED.platform, last_seen_at = NOW()""",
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
        mids = _password_member_ids()
        if mids is not None:
            cur.execute("DELETE FROM device_tokens WHERE expo_token = %s AND member_ids && %s::int[]", (token, mids))
        else:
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
            mids = _password_member_ids()
            anonymise = """UPDATE members
                   SET name = 'Mwanachama aliyefutwa #' || id, phone = NULL, email = NULL, password = NULL,
                       user_id = NULL, is_active = 0
                   WHERE """
            if mids is not None:
                cur.execute(anonymise + "id = ANY(%s)", (sorted(set(ids) | set(mids)),))
            else:
                cur.execute(anonymise + "user_id = %s::uuid OR id = ANY(%s)", (uid, ids))
            for m in memberships:
                cur.execute(
                    """INSERT INTO audit_log (group_id, actor_id, actor_name, actor_role, action, summary)
                       VALUES (%s, %s, %s, %s, 'account_deleted', %s)""",
                    (m["group_id"], m["member_id"], f"Mwanachama aliyefutwa #{m['member_id']}", m["role"],
                     "A member deleted their Loopay account. Their records are kept; their name and contacts were removed."),
                )
            if mids is not None:
                cur.execute("DELETE FROM device_tokens WHERE member_ids && %s::int[]", (mids,))
            else:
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
        premium = premium_status(get_db(), group_id)["active"]
        if not ((row and row.get("profits_unlocked")) or premium):
            return _error(403, "PROFITS_LOCKED", "Profit sharing is a Premium feature for this group")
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
        GET -> {"id","name","phone","email","linked","has_password"}   PUT {"email": "..." | ""}
        """
        if session.get("role") != "admin":
            return _error(403, "FORBIDDEN", "Admin access required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        db = get_db()
        cur = get_cursor(db)
        cur.execute("SELECT id, name, phone, email, user_id, is_system, (password IS NOT NULL) AS has_password FROM members WHERE id = %s AND group_id = %s",
                    (member_id, group_id))
        m = cur.fetchone()
        if not m or m["is_system"]:
            cur.close()
            return _error(404, "NOT_FOUND", "Member not found in this group")
        if request.method == "GET":
            cur.close()
            return jsonify({"id": m["id"], "name": m["name"], "phone": m["phone"], "email": m["email"],
                            "linked": m["user_id"] is not None, "has_password": bool(m["has_password"])})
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


# ---------------------------------------------------------------- notifications for every record
# Money leaving the group -> every active member. Money/penalties for one member -> that member
# (a receipt) plus the group's leaders. Money Check -> everyone. All in Swahili.
NOTIFY_ENDPOINTS = (
    "add_loan", "expenses_add", "record_jamii_deduction",              # money out: everyone
    "add_contribution", "add_rejesho", "add_penalty", "record_penalty_payment",  # member + leaders
    "reconciliation_record",                                             # money check: everyone
)
MONEY_OUT_ENDPOINTS = NOTIFY_ENDPOINTS[:3]
PUSH_IN_BACKGROUND = True   # tests switch this off to run the send inline

_TYPE_SW = {"hisa": "Hisa", "hisa anzia": "Hisa Anzia", "jamii": "Jamii"}


def _tzs_text(v):
    try:
        return f"TZS {float(v):,.0f}"
    except (TypeError, ValueError):
        return "TZS ?"


def _member(cur, member_id, group_id):
    cur.execute("SELECT id, name FROM members WHERE id = %s AND group_id = %s", (member_id, group_id))
    return cur.fetchone()


def _record_message(cur, endpoint, body, view_args, group_id, response_json):
    """(title, text, data, audience) where audience is "all" or a member id; or None."""
    if endpoint == "add_loan":
        m = _member(cur, body.get("member_id"), group_id)
        return ("Mkopo umetolewa",
                f"{_tzs_text(body.get('principal'))} imetolewa kama mkopo kwa {m['name'] if m else 'mwanachama'}.",
                {"type": "money_out", "kind": "loan", "url": "/activity"}, "all")
    if endpoint == "expenses_add":
        to = str(body.get("paid_to") or "").strip()
        what = str(body.get("description") or body.get("category") or "").strip()
        detail = " · ".join(x for x in (to, what) if x)[:120]
        return ("Pesa imetoka: matumizi",
                f"{_tzs_text(body.get('amount'))} imetumika" + (f" ({detail})." if detail else "."),
                {"type": "money_out", "kind": "expense", "url": "/activity"}, "all")
    if endpoint == "record_jamii_deduction":
        return ("Pesa imetoka: Jamii",
                f"{_tzs_text(body.get('amount'))} imetolewa kutoka mfuko wa Jamii.",
                {"type": "money_out", "kind": "jamii", "url": "/activity"}, "all")
    if endpoint == "add_contribution":
        m = _member(cur, body.get("member_id"), group_id)
        if not m:
            return None
        kind = _TYPE_SW.get(str(body.get("type") or "").lower(), str(body.get("type") or "Mchango"))
        return ("Mchango umerekodiwa",
                f"{kind} {_tzs_text(body.get('amount'))} ya {m['name']} imerekodiwa.",
                {"type": "record", "kind": "contribution", "url": "/contributions"}, m["id"])
    if endpoint == "add_rejesho":
        cur.execute("SELECT m.id, m.name FROM loans l JOIN members m ON m.id = l.member_id WHERE l.id = %s AND l.group_id = %s",
                    (body.get("loan_id"), group_id))
        m = cur.fetchone()
        if not m:
            return None
        return ("Rejesho limepokelewa",
                f"Rejesho la {_tzs_text(body.get('amount'))} la {m['name']} limerekodiwa.",
                {"type": "record", "kind": "repayment", "url": "/loans"}, m["id"])
    if endpoint == "add_penalty":
        m = _member(cur, body.get("member_id"), group_id)
        if not m:
            return None
        why = str(body.get("description") or "").strip()[:80]
        return ("Adhabu imeandikwa",
                f"{m['name']} ameandikiwa adhabu ya {_tzs_text(body.get('amount'))}" + (f": {why}." if why else "."),
                {"type": "record", "kind": "penalty", "url": "/"}, m["id"])
    if endpoint == "record_penalty_payment":
        cur.execute("SELECT m.id, m.name FROM penalties p JOIN members m ON m.id = p.member_id WHERE p.id = %s AND p.group_id = %s",
                    (view_args.get("penalty_id"), group_id))
        m = cur.fetchone()
        if not m:
            return None
        return ("Malipo ya adhabu yamepokelewa",
                f"{_tzs_text(body.get('amount'))} ya adhabu ya {m['name']} imelipwa.",
                {"type": "record", "kind": "penalty_payment", "url": "/"}, m["id"])
    if endpoint == "reconciliation_record":
        check = (response_json or {}).get("check") or {}
        status = check.get("status")
        verdict = {"matched": "Salio limelingana na kumbukumbu.",
                   "short": f"Pungufu ya {_tzs_text(abs(check.get('difference') or 0))} ikilinganishwa na kumbukumbu.",
                   "over": f"Ziada ya {_tzs_text(check.get('difference'))} ikilinganishwa na kumbukumbu."}.get(status, "")
        return ("Ukaguzi wa pesa umefanyika",
                f"Salio halisi: {_tzs_text(check.get('actual', body.get('actual_balance')))}. {verdict}".strip(),
                {"type": "record", "kind": "money_check", "url": "/group?view=money"}, "all")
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
        print(f"push failed: {e}")
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def init_money_out_push(app):
    """
    After a recording action succeeds (web or app), send a push notification (Expo, free).
    Replays of the same Idempotency-Key never notify twice. Members without the app get nothing.
    """
    import threading

    @app.after_request
    def _record_push(response):
        try:
            if (request.method != "POST" or request.endpoint not in NOTIFY_ENDPOINTS
                    or response.status_code >= 400 or response.headers.get("Idempotent-Replayed")):
                return response
            group_id = session.get("group_id")
            if not group_id:
                return response
            db = get_db()
            cur = get_cursor(db)
            msg = _record_message(cur, request.endpoint, request.get_json(silent=True) or {},
                                  request.view_args or {}, group_id, response.get_json(silent=True))
            if not msg:
                cur.close()
                return response
            title, text, data, audience = msg
            if audience == "all":
                cur.execute(
                    "SELECT id FROM members WHERE group_id = %s AND COALESCE(is_active, 1) = 1 AND COALESCE(is_system, 0) = 0",
                    (group_id,),
                )
                member_ids = [r["id"] for r in cur.fetchall()]
            else:
                # the member concerned, plus the other leaders (not the person who recorded it)
                cur.execute(
                    """SELECT id FROM members WHERE group_id = %s AND COALESCE(is_active, 1) = 1
                         AND COALESCE(is_system, 0) = 0 AND role IN ('admin', 'treasurer') AND id <> %s""",
                    (group_id, session.get("member_id") or 0),
                )
                member_ids = sorted({audience, *[r["id"] for r in cur.fetchall()]})
            cur.close()
            if not member_ids:
                return response
            if PUSH_IN_BACKGROUND:
                dsn = current_app.config.get("DATABASE_URL") or os.environ.get("DATABASE_URL", "")
                threading.Thread(target=_send_in_background, args=(dsn, member_ids, title, text, data), daemon=True).start()
            else:
                from push import send_push
                send_push(db, member_ids, title, text, data)
                db.commit()
        except Exception as e:
            print(f"record push error: {e}")
            try:
                get_db().rollback()
            except Exception:
                pass
        return response


# ---------------------------------------------------------------- subscription summary for the app
def init_subscription_routes(app, get_status, amount_for):
    """
    GET /api/subscription/summary (any member): plan status, this month's price, Premium status
    and how to pay. `get_status(db, group_id)` and `amount_for(member_count)` come from app.py.
    Optional env: SUBSCRIPTION_PAY_INSTRUCTIONS (text), PREMIUM_PRICE_TZS (number).
    """

    @app.route("/api/subscription/summary", methods=["GET"])
    def subscription_summary():
        if not session.get("role"):
            return _error(401, "UNAUTHENTICATED", "Authentication required")
        group_id = session.get("group_id")
        if not group_id:
            return _error(400, "NO_GROUP", "No group selected")
        db = get_db()
        st = get_status(db, group_id)
        cur = get_cursor(db)
        cur.execute("SELECT subscription_expires, COALESCE(is_free, 0) AS is_free FROM groups WHERE id = %s", (group_id,))
        grp = cur.fetchone() or {}
        cur.execute("SELECT COUNT(*) AS n FROM members WHERE group_id = %s AND is_active = 1 AND COALESCE(is_system, 0) = 0", (group_id,))
        members = int(cur.fetchone()["n"])
        cur.execute(
            """SELECT period_start::text, period_end::text, member_count, amount_due, amount_paid, status,
                      payment_reference, paid_at::text
               FROM subscriptions WHERE group_id = %s ORDER BY period_start DESC LIMIT 6""",
            (group_id,),
        )
        history = [dict(r) for r in cur.fetchall()]
        cur.close()

        def iso(v):
            return v.isoformat() if hasattr(v, "isoformat") else (str(v)[:10] if v else None)

        premium_price = os.environ.get("PREMIUM_PRICE_TZS", "").strip()
        return jsonify({
            "status": st.get("status"),
            "is_free": bool(st.get("is_free")),
            "days_remaining": st.get("days_remaining"),
            "expires": iso(grp.get("subscription_expires")),
            "grace_until": iso(st.get("grace_until")),
            "member_count": members,
            "monthly_amount": 0 if st.get("is_free") else amount_for(members),
            "pricing": {
                "min_tzs": int(os.environ.get("SUBSCRIPTION_MIN_TZS", "30000")),
                "per_member_tzs": int(os.environ.get("SUBSCRIPTION_PER_MEMBER_TZS", "1000")),
            },
            "premium": {
                **premium_status(db, group_id),
                "features": ["profits", "sms_reminders"],
                "price_tzs": int(premium_price) if premium_price.isdigit() else None,
            },
            "pay_instructions": os.environ.get("SUBSCRIPTION_PAY_INSTRUCTIONS", "").strip() or None,
            "history": history,
        })
