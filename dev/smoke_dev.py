"""
smoke_dev.py: log in to the LOCAL dev backend (dev/run_dev.py) as each seeded role and load
every web page and read-only API route. Prints status codes; never prints credentials.

    .venv\\Scripts\\python dev\\smoke_dev.py [base_url]     (default http://127.0.0.1:5000)
"""
import os
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000").rstrip("/")
if not BASE.startswith(("http://127.0.0.1", "http://localhost")):
    sys.exit("smoke_dev only runs against a local backend")

load_dotenv(Path(__file__).resolve().parent.parent / "backend" / ".env.dev")
PASSWORD = os.environ.get("DEV_SEED_PASSWORD", "change-me-dev-password")

PAGES_LEADER = ["/dashboard", "/members-page", "/member-details/3", "/contributions-page", "/loans-page",
                "/repayments-page", "/penalties-page", "/reports-page", "/balance-check", "/expenses-page",
                "/loans-page/download", "/penalties-page/download", "/reports-page/download",
                "/balance-check/download"]
PAGES_MEMBER = ["/member-portal", "/member-members", "/member-contributions", "/member-loans",
                "/member-penalties", "/balance-check", "/expenses-page", "/balance-check/download"]
APIS = ["/api/dashboard", "/api/member/me", "/api/members", "/api/members/3/details", "/api/contributions",
        "/api/loans", "/api/penalties", "/api/reconciliation", "/api/audit-log", "/api/expenses",
        "/api/subscription/status"]
APIS_LEADER = ["/api/settings", "/api/loan_rules", "/api/reports", "/api/rejesho/2", "/api/constitution/status"]


def login(phone):
    s = requests.Session()
    r = s.post(f"{BASE}/login", data={"identifier": phone, "password": PASSWORD, "group_id": "1"}, allow_redirects=False)
    if r.status_code != 302:
        sys.exit(f"login failed for {phone[-3:]}: {r.status_code}")
    return s


def check(s, paths, label):
    bad = 0
    for p in paths:
        r = s.get(f"{BASE}{p}", allow_redirects=False)
        ok = r.status_code == 200
        bad += not ok
        kind = r.headers.get("Content-Type", "").split(";")[0]
        extra = ""
        if not ok and kind == "application/json":
            extra = f"  {r.json().get('error', '')[:90]}"
        print(f"  {'OK ' if ok else 'BAD'} {r.status_code} {p:32} {kind}{extra}")
    print(f"{label}: {len(paths) - bad}/{len(paths)} OK\n")
    return bad


if __name__ == "__main__":
    total = 0
    print("treasurer (group A)")
    s = login("255700000002")
    total += check(s, PAGES_LEADER + APIS + APIS_LEADER, "treasurer")
    print("member (Neema, group A)")
    s = login("255700000003")
    total += check(s, PAGES_MEMBER + APIS, "member")
    sys.exit(1 if total else 0)
