"""
seed_dev.py: fill the loopay-dev database with FAKE data so every screen has something to show.

    python dev/seed_dev.py            (from the kikoba-app folder, with the venv active)

Reads DEV_DATABASE_URL from backend/.env.dev. Refuses to run unless that URL points at the
loopay-dev project, and always refuses the live kikoba-app project. WIPES all public tables
in the dev database first, then inserts:

  Group A "Upendo VICOBA (DEV)": 6 members (admin, treasurer, 4 members, one inactive),
      5 months of hisa / jamii, hisa anzia, 4 loans (cleared, active, overdue, new) with rejesho,
      manual penalties (paid, part-paid + part-forgiven, frozen), expenses (one voided),
      a jamii deduction, audit lines, and two Money Checks recorded through the real API.
  Group B "Tumaini Group (DEV)": 4 members, contributions, 1 loan with rejesho.
  Neema Kileo is in BOTH groups (same phone/email) to exercise the group picker.

Historic rows are inserted with SQL (the API can only create "today" rows). Loan terms use the
same rules as POST /api/loans (10% interest deducted upfront, tier months, same-day due date).
Automatic late penalties are NOT inserted: the server creates them itself on GET /api/loans.
The Money Check rows are recorded through POST /api/reconciliation/check so the server does
the expected-balance maths.

Dev logins (web legacy form at /login, phone or email + password):
  password for every seeded leader/member: DEV_SEED_PASSWORD from .env.dev, default "change-me-dev-password"
"""
import calendar
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BACKEND = ROOT / "backend"
DEV_REF = "wdbgsgvfnmgrfayprikn"     # loopay-dev
LIVE_REF = "aefnrdcgbxtrllverqpe"    # kikoba-app (production) - never touch


def load_env():
    from dotenv import load_dotenv
    env_file = BACKEND / ".env.dev"
    if not env_file.exists():
        sys.exit(f"Missing {env_file}. Copy dev/.env.dev.example there and fill it in.")
    load_dotenv(env_file, override=True)
    url = os.environ.get("DEV_DATABASE_URL") or os.environ.get("DATABASE_URL") or ""
    if LIVE_REF in url:
        sys.exit("REFUSING: the database URL points at the LIVE kikoba-app project.")
    if DEV_REF not in url:
        sys.exit("REFUSING: the database URL does not point at loopay-dev "
                 f"(expected '{DEV_REF}' in the host or user name).")
    os.environ["DATABASE_URL"] = url
    return url


def eat_today():
    return (datetime.now(timezone.utc) + timedelta(hours=3)).date()


def add_months(d, months):
    y = d.year + (d.month + months - 1) // 12
    m = (d.month + months - 1) % 12 + 1
    return date(y, m, min(d.day, calendar.monthrange(y, m)[1]))


def iso(d):
    return d.isoformat()


TODAY = eat_today()
PASSWORD = None  # set in main()

GROUPS = {
    "A": {
        "name": "Upendo VICOBA (DEV)",
        "settings": {
            "group_name": "Upendo VICOBA (DEV)", "interest_rate": "0.10", "daily_penalty_amount": "1000",
            "hisa_unit_price": "5000", "jamii_amount": "2000", "jamii_frequency": "monthly",
            "leadership_pay_amount": "100000", "expense_approval_above": "50000",
            "cycle_start_date": iso(add_months(TODAY, -6)), "cycle_end_date": iso(add_months(TODAY, 6)),
            "loan_tier1_amount": "500000", "loan_tier1_months": "1",
            "loan_tier2_amount": "1000000", "loan_tier2_months": "3",
            "loan_tier3_amount": "2000000", "loan_tier3_months": "6",
            "loan_tier4_amount": "5000000", "loan_tier4_months": "9",
            "loan_tier5_amount": "10000000", "loan_tier5_months": "12",
        },
        "members": [
            # key, name, phone, email, role, active, monthly hisa
            ("asha",   "Asha Mwakyusa", "255700000001", "asha.dev@example.com",   "admin",     1, 40000),
            ("baraka", "Baraka Mushi",  "255700000002", "baraka.dev@example.com", "treasurer", 1, 30000),
            ("neema",  "Neema Kileo",   "255700000003", "neema.dev@example.com",  "member",    1, 25000),
            ("juma",   "Juma Said",     "255700000004", None,                     "member",    1, 20000),
            ("rehema", "Rehema Ally",   "255700000005", None,                     "member",    1, 35000),
            ("daudi",  "Daudi Mrema",   "255700000006", None,                     "member",    0, 15000),
        ],
    },
    "B": {
        "name": "Tumaini Group (DEV)",
        "settings": {
            "group_name": "Tumaini Group (DEV)", "interest_rate": "0.10", "daily_penalty_amount": "500",
            "hisa_unit_price": "2000", "jamii_amount": "1000", "jamii_frequency": "monthly",
            "leadership_pay_amount": "0",
            "cycle_start_date": iso(add_months(TODAY, -3)), "cycle_end_date": iso(add_months(TODAY, 9)),
        },
        "members": [
            ("zawadi", "Zawadi Nyerere", "255700000011", "zawadi.dev@example.com", "admin",     1, 20000),
            ("hamisi", "Hamisi Bakari",  "255700000012", None,                     "treasurer", 1, 10000),
            ("neema",  "Neema Kileo",    "255700000003", "neema.dev@example.com",  "member",    1, 10000),
            ("grace",  "Grace Lyimo",    "255700000013", None,                     "member",    1, 12000),
        ],
    },
}

TIERS = [(500000, 1), (1000000, 3), (2000000, 6), (5000000, 9), (10000000, 12)]


def loan_terms(principal, rate, start):
    months = next(m for cap, m in TIERS if principal <= cap)
    interest = round(principal * rate)
    return {
        "principal": principal, "interest": interest, "total": principal + interest,
        "net_amount": principal - interest, "months": months,
        "start_date": iso(start), "due_date": iso(add_months(start, months)),
    }


def wipe(cur):
    cur.execute("""
        TRUNCATE balance_checks, audit_log, expenses, sms_log, group_addons, subscriptions,
                 penalties, rejesho, loans, contributions, loan_rules, settings, members, groups
        RESTART IDENTITY CASCADE
    """)
    # Stage 2 tables (exist once dev/sql/002_mobile_tables.sql is applied)
    for t in ("idempotency_keys", "device_tokens"):
        cur.execute("SELECT to_regclass(%s)", (f"public.{t}",))
        if cur.fetchone()[0]:
            cur.execute(f"TRUNCATE {t} RESTART IDENTITY")


def insert_group(cur, spec):
    from werkzeug.security import generate_password_hash
    cur.execute("INSERT INTO groups (name, owner_email, is_free) VALUES (%s, %s, 1) RETURNING id",
                (spec["name"], spec["members"][0][3]))
    gid = cur.fetchone()[0]
    for k, v in spec["settings"].items():
        cur.execute("INSERT INTO settings (group_id, key, value) VALUES (%s, %s, %s)", (gid, k, v))
    ids = {}
    pw = generate_password_hash(PASSWORD)
    for key, name, phone, email, role, active, _ in spec["members"]:
        cur.execute("""INSERT INTO members (name, phone, email, password, joined_date, group_id,
                                            is_system, role, is_active)
                       VALUES (%s, %s, %s, %s, %s, %s, 0, %s, %s) RETURNING id""",
                    (name, phone, email, pw, iso(add_months(TODAY, -6)), gid, role, active))
        ids[key] = cur.fetchone()[0]
    return gid, ids


def contribute(cur, gid, mid, ctype, amount, d):
    cur.execute("""INSERT INTO contributions (group_id, member_id, type, amount, date, transaction_date)
                   VALUES (%s, %s, %s, %s, %s, %s) RETURNING id""", (gid, mid, ctype, amount, iso(d), iso(d)))
    return cur.fetchone()[0]


def seed_contributions(cur, gid, ids, spec, months_back, jamii):
    for key, _, _, _, _, active, hisa in spec["members"]:
        mid = ids[key]
        first = add_months(TODAY, -months_back).replace(day=5)
        contribute(cur, gid, mid, "hisa anzia", 50000, first)
        for i in range(months_back, -1, -1):
            d = add_months(TODAY, -i).replace(day=5)
            if d > TODAY or (not active and i < 2):
                continue
            contribute(cur, gid, mid, "hisa", hisa, d)
            contribute(cur, gid, mid, "jamii", jamii, d)


def add_loan(cur, gid, mid, principal, start, status, repayments):
    t = loan_terms(principal, 0.10, start)
    cur.execute("""INSERT INTO loans (group_id, member_id, principal, interest, total, net_amount,
                                      start_date, due_date, months, status)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                (gid, mid, t["principal"], t["interest"], t["total"], t["net_amount"],
                 t["start_date"], t["due_date"], t["months"], status))
    lid = cur.fetchone()[0]
    for amount, d in repayments:
        cur.execute("INSERT INTO rejesho (group_id, loan_id, amount, date) VALUES (%s,%s,%s,%s)",
                    (gid, lid, amount, iso(d)))
    return lid


def penalty(cur, gid, mid, amount, desc, d, paid=0, forgiven=0, frozen_reason=None):
    cur.execute("""INSERT INTO penalties (group_id, member_id, type, amount, amount_paid, forgiven_amount,
                                          is_frozen, freeze_reason, description, date)
                   VALUES (%s,%s,'manual',%s,%s,%s,%s,%s,%s,%s)""",
                (gid, mid, amount, paid, forgiven, 1 if frozen_reason else 0, frozen_reason, desc, iso(d)))
    if paid:
        # the API records every penalty payment as a contribution too
        contribute(cur, gid, mid, "penalty_payment", paid, d + timedelta(days=3))


def expense(cur, gid, by_id, by_name, by_role, d, category, amount, paid_to, desc, approval=None, voided=False):
    cur.execute("""INSERT INTO expenses (group_id, spent_on, category, amount, paid_to, description, approval,
                                         recorded_by, recorded_by_name, recorded_by_role, voided)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (gid, iso(d), category, amount, paid_to, desc, approval, by_id, by_name, by_role, voided))


def audit(cur, gid, actor_id, name, role, action, summary):
    cur.execute("""INSERT INTO audit_log (group_id, actor_id, actor_name, actor_role, action, summary)
                   VALUES (%s,%s,%s,%s,%s,%s)""", (gid, actor_id, name, role, action, summary))


def seed_sql(conn):
    cur = conn.cursor()
    wipe(cur)

    a = GROUPS["A"]
    ga, ia = insert_group(cur, a)
    seed_contributions(cur, ga, ia, a, months_back=5, jamii=2000)

    # Loans (group A)
    add_loan(cur, ga, ia["juma"], 300000, TODAY - timedelta(days=120), "Cleared",
             [(300000, TODAY - timedelta(days=95))])
    add_loan(cur, ga, ia["neema"], 800000, TODAY - timedelta(days=75), "Active",
             [(266667, TODAY - timedelta(days=44)), (150000, TODAY - timedelta(days=10))])
    add_loan(cur, ga, ia["rehema"], 1000000, TODAY - timedelta(days=130), "Overdue",
             [(250000, TODAY - timedelta(days=100)), (150000, TODAY - timedelta(days=60))])
    add_loan(cur, ga, ia["baraka"], 200000, TODAY - timedelta(days=10), "Active", [])

    # Manual penalties (group A)
    penalty(cur, ga, ia["juma"], 5000, "Alichelewa kikao (late to meeting)", TODAY - timedelta(days=50), paid=5000)
    penalty(cur, ga, ia["rehema"], 10000, "Hakuhudhuria kikao (missed meeting)", TODAY - timedelta(days=40),
            paid=4000, forgiven=2000)
    penalty(cur, ga, ia["daudi"], 5000, "Hakuhudhuria kikao (missed meeting)", TODAY - timedelta(days=35),
            frozen_reason="Mgonjwa hospitalini (in hospital)")
    penalty(cur, ga, ia["neema"], 3000, "Simu kikaoni (phone during meeting)", TODAY - timedelta(days=5))

    # Expenses + jamii deduction (group A)
    by = (ia["baraka"], "Baraka Mushi", "treasurer")
    expense(cur, ga, *by, TODAY - timedelta(days=60), "meeting", 30000, "Mama Neema Cafe", "Chai na maandazi kikao cha mwezi")
    expense(cur, ga, *by, TODAY - timedelta(days=45), "stationery", 15000, "Duka la Vitabu", "Daftari na kalamu za kumbukumbu")
    expense(cur, ga, *by, TODAY - timedelta(days=30), "leadership_pay", 50000, "Asha Mwakyusa",
            "Posho ya uongozi robo ya kwanza", approval="Kikao cha 12 Okt kiliidhinisha")
    expense(cur, ga, *by, TODAY - timedelta(days=20), "charges", 3500, "M-Koba", "Makato ya benki (imerekodiwa mara mbili)",
            voided=True)
    contribute(cur, ga, ia["asha"], "jamii_deduction", -20000, TODAY - timedelta(days=25))

    audit(cur, ga, ia["asha"], "Asha Mwakyusa", "admin", "add_penalty",
          "Added a manual penalty of 3,000 TZS to Neema Kileo: Simu kikaoni")
    audit(cur, ga, ia["asha"], "Asha Mwakyusa", "admin", "forgive_penalty_amount",
          "Forgave 2,000 TZS of a penalty (Rehema Ally). Reason: group decision")
    audit(cur, ga, ia["baraka"], "Baraka Mushi", "treasurer", "freeze_penalty",
          "Froze a penalty (Daudi Mrema). Reason: Mgonjwa hospitalini")

    # Group B
    b = GROUPS["B"]
    gb, ib = insert_group(cur, b)
    seed_contributions(cur, gb, ib, b, months_back=2, jamii=1000)
    add_loan(cur, gb, ib["grace"], 400000, TODAY - timedelta(days=20), "Active",
             [(100000, TODAY - timedelta(days=5))])

    conn.commit()
    cur.close()
    return ga, gb


def seed_money_checks_via_api():
    """Record two Money Checks through the real API so the server computes 'expected'."""
    sys.path.insert(0, str(BACKEND))
    os.chdir(BACKEND)
    from app import app  # noqa: E402  (needs DATABASE_URL, set by load_env)

    app.config["TESTING"] = True
    client = app.test_client()
    r = client.post("/login", data={"identifier": "255700000002", "password": PASSWORD, "group_id": "1"})
    assert r.status_code == 302, f"login failed: {r.status_code}"
    client.get("/api/loans")  # let the server create its automatic late penalties
    summary = client.get("/api/reconciliation").get_json()
    expected = summary["now"]["expected_balance"]
    checks = [
        {"actual_balance": expected - 150000, "as_of": iso(TODAY - timedelta(days=31)),
         "statement_ref": "MKB-DEV-001", "note": "Taarifa ya mwezi uliopita"},
        {"actual_balance": expected - 500, "statement_ref": "MKB-DEV-002", "note": "Salio la leo"},
    ]
    for body in checks:
        r = client.post("/api/reconciliation/check", json=body)
        assert r.status_code == 200, r.get_json()
    return expected


def main():
    global PASSWORD
    url = load_env()
    PASSWORD = os.environ.get("DEV_SEED_PASSWORD", "change-me-dev-password")
    import psycopg2
    conn = psycopg2.connect(url)
    try:
        ga, gb = seed_sql(conn)
    finally:
        conn.close()
    print(f"Seeded group A id={ga}, group B id={gb}")
    expected = seed_money_checks_via_api()
    print(f"Recorded 2 Money Checks (server expected balance today: {expected:,.0f} TZS)")
    print("Done. Log in at /login with phone 255700000001 (admin A), 255700000002 (treasurer A), "
          "255700000003 (member in both groups), 255700000011 (admin B).")


if __name__ == "__main__":
    main()
