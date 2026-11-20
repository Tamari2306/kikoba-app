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
        # Reuse the existing calculation untouched.
        return current_app.view_functions["calculate_profits"]()
