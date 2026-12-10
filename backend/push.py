"""
push.py: send Expo push notifications to members.

    send_push(db, member_ids=[3, 5], title="...", body="...", data={"url": "loopay://loans"})

Looks up each member's Supabase user (members.user_id) and their registered devices, sends via
the Expo push API in batches of 100, and removes tokens Expo reports as DeviceNotRegistered.
Never raises: push is best-effort and must not break the money operation that triggered it.
Optional env EXPO_ACCESS_TOKEN (only needed if "enhanced push security" is on in Expo).
"""
import os

import requests

from db import get_cursor

EXPO_PUSH_URL = "https://exp.host/--/api/v2/push/send"
BATCH = 100


def _tokens_for_members(db, member_ids):
    cur = get_cursor(db)
    cur.execute(
        """SELECT DISTINCT d.expo_token
           FROM device_tokens d
           JOIN members m ON (m.user_id = d.auth_user_id OR m.id = ANY(d.member_ids))
           WHERE m.id = ANY(%s) AND COALESCE(m.is_active, 1) = 1""",
        (list(member_ids),),
    )
    tokens = [r["expo_token"] for r in cur.fetchall()]
    cur.close()
    return tokens


def send_push(db, member_ids, title, body, data=None, post=None):
    """Returns {"sent": n, "removed": n, "errors": n}. `post` is injectable for tests."""
    post = post or (lambda payload, headers: requests.post(EXPO_PUSH_URL, json=payload, headers=headers, timeout=10))
    result = {"sent": 0, "removed": 0, "errors": 0}
    try:
        tokens = _tokens_for_members(db, member_ids)
    except Exception as e:
        print(f"push: token lookup failed: {e}")
        db.rollback()
        result["errors"] += 1
        return result

    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if os.environ.get("EXPO_ACCESS_TOKEN"):
        headers["Authorization"] = f"Bearer {os.environ['EXPO_ACCESS_TOKEN']}"

    dead = []
    for i in range(0, len(tokens), BATCH):
        chunk = tokens[i:i + BATCH]
        messages = [{"to": t, "title": title, "body": body, "data": data or {}, "sound": "default"} for t in chunk]
        try:
            resp = post(messages, headers)
            tickets = resp.json().get("data", [])
        except Exception as e:
            print(f"push: send failed: {e}")
            result["errors"] += len(chunk)
            continue
        for token, ticket in zip(chunk, tickets):
            if ticket.get("status") == "ok":
                result["sent"] += 1
            else:
                result["errors"] += 1
                if (ticket.get("details") or {}).get("error") == "DeviceNotRegistered":
                    dead.append(token)

    if dead:
        try:
            cur = get_cursor(db)
            cur.execute("DELETE FROM device_tokens WHERE expo_token = ANY(%s)", (dead,))
            result["removed"] = cur.rowcount
            db.commit()
            cur.close()
        except Exception:
            db.rollback()
    return result
