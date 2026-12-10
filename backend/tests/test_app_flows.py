"""
The exact requests the Loopay leader screens send (loopay/src/api/actions.ts), end to end
against loopay-dev. If the app or the server changes shape, this breaks first.
"""


def post(client, headers, path, body, key):
    return client.post(path, json=body, headers={**headers, "Idempotency-Key": key})


def test_contribution_with_transaction_date_only(client, asha, sql):
    r = post(client, asha, "/api/contributions", {"member_id": 4, "type": "hisa", "amount": 25000, "transaction_date": "2026-11-18"}, "flow-c1")
    assert r.status_code == 200 and r.get_json()["status"] == "success"
    row = sql("SELECT date, transaction_date FROM contributions WHERE member_id = 4 AND amount = 25000 ORDER BY id DESC LIMIT 1")[0]
    assert row["transaction_date"] == "2026-11-18"
    assert row["date"]  # server fills the entry date


def test_repayment(client, asha, sql):
    loan = sql("SELECT id FROM loans WHERE group_id = 1 AND status <> 'Cleared' ORDER BY id LIMIT 1")[0]["id"]
    r = post(client, asha, "/api/rejesho", {"loan_id": loan, "amount": 10000}, "flow-r1")
    assert r.status_code == 200 and r.get_json() == {"status": "success"}


def test_loan_preview_then_create_match(client, asha):
    preview = client.post("/api/loans/preview", json={"principal": 300000}, headers=asha)
    assert preview.status_code == 200
    terms = preview.get_json()
    assert {"start_date", "principal", "interest", "net_amount", "months", "monthly_rejesho", "due_date", "warning"} <= set(terms)
    created = post(client, asha, "/api/loans", {"member_id": 5, "principal": 300000}, "flow-l1").get_json()
    assert created["status"] == "success"
    for k in ("principal", "interest", "net_amount", "months", "due_date"):
        assert created[k] == terms[k], k


def test_penalty_pay_freeze_forgive(client, asha, sql):
    p = sql("SELECT id FROM penalties WHERE group_id = 1 AND type = 'manual' AND COALESCE(amount_paid,0) = 0 AND COALESCE(is_frozen,0) = 0 ORDER BY id LIMIT 1")[0]["id"]
    r = post(client, asha, f"/api/record_penalty_payment/{p}", {"amount": 1000}, "flow-p1")
    assert r.status_code == 200 and "message" in r.get_json()
    r = post(client, asha, f"/api/penalties/{p}/freeze", {"freeze": True, "reason": "Mgonjwa"}, "flow-p2")
    assert r.status_code == 200 and r.get_json()["status"] == "success"
    r = post(client, asha, f"/api/penalties/{p}/freeze", {"freeze": False, "reason": ""}, "flow-p3")
    assert r.status_code == 200
    r = post(client, asha, f"/api/penalties/{p}/forgive-amount", {"forgiven_amount": 500, "reason": "Uamuzi wa kikao"}, "flow-p4")
    assert r.status_code == 200 and r.get_json()["status"] == "success"


def test_expense_then_void(client, asha):
    body = {"category": "meeting", "amount": 12000, "paid_to": "Mama Neema", "description": "Chai ya kikao cha mwezi", "spent_on": "2026-11-18"}
    r = post(client, asha, "/api/expenses", body, "flow-e1")
    assert r.status_code == 200
    eid = r.get_json()["id"]
    r = post(client, asha, f"/api/expenses/{eid}/void", {"reason": "Imerekodiwa mara mbili"}, "flow-e2")
    assert r.status_code == 200 and r.get_json() == {"status": "success"}
    listed = client.get("/api/expenses", headers=asha).get_json()["expenses"]
    row = next(x for x in listed if x["source"] == "expense" and x["id"] == eid)
    assert row["voided"] is True and row["void_reason"] == "Imerekodiwa mara mbili"


def test_member_is_refused_every_leader_action(client, neema):
    for path, body in [
        ("/api/contributions", {"member_id": 3, "type": "hisa", "amount": 1, "transaction_date": "2026-11-18"}),
        ("/api/rejesho", {"loan_id": 1, "amount": 1}),
        ("/api/loans", {"member_id": 3, "principal": 1000}),
        ("/api/expenses", {"category": "other", "amount": 1, "paid_to": "x", "description": "xxxxx"}),
    ]:
        assert post(client, neema, path, body, f"m-{path}").status_code == 403, path


def test_add_manual_penalty(client, asha, sql):
    q = "SELECT count(*) AS n FROM penalties WHERE member_id = 4 AND type = 'manual' AND amount = 2500"
    before = sql(q)[0]["n"]
    h = "flow-pen-add-1"
    body = {"member_id": 4, "type": "manual", "amount": 2500, "description": "Alichelewa kikao"}
    assert post(client, asha, "/api/penalties", body, h).status_code == 200
    assert post(client, asha, "/api/penalties", body, h).headers.get("Idempotent-Replayed") == "true"
    assert sql(q)[0]["n"] == before + 1


def test_record_money_check_once(client, asha, sql):
    q = "SELECT count(*) AS n FROM balance_checks WHERE group_id = 1 AND statement_ref = 'APP-TEST-1'"
    before = sql(q)[0]["n"]
    body = {"actual_balance": 250000, "as_of": "2026-11-18", "statement_ref": "APP-TEST-1", "note": "Kutoka kwenye app"}
    r1 = post(client, asha, "/api/reconciliation/check", body, "flow-check-1")
    r2 = post(client, asha, "/api/reconciliation/check", body, "flow-check-1")
    assert r1.status_code == 200 and r1.get_json()["check"]["status"] in ("matched", "short", "over")
    assert r2.headers.get("Idempotent-Replayed") == "true"
    assert sql(q)[0]["n"] == before + 1


def test_member_details_has_next_installment(client, neema):
    d = client.get("/api/member/me", headers=neema).get_json()
    open_loans = [l for l in d["loans"] if l["status"] not in ("Cleared", "Forgiven")]
    assert open_loans, "seed gives Neema an active loan"
    nxt = open_loans[0]["next_installment"]
    assert set(nxt) == {"number", "due_date", "amount_due", "overdue"}
    assert len(open_loans[0]["schedule"]) == open_loans[0]["months"]


def test_loans_list_has_member_id(client, neema):
    rows = client.get("/api/loans", headers=neema).get_json()
    assert rows and all(isinstance(r["member_id"], int) for r in rows)


def test_profits_summary_respects_lock(client, asha, neema, sql):
    sql("UPDATE groups SET profits_unlocked = 0 WHERE id = 1")
    r = client.get("/api/profits/summary", headers=asha)
    assert r.status_code == 403 and r.get_json()["code"] == "PROFITS_LOCKED"
    assert client.get("/api/profits/summary", headers=neema).status_code == 403  # members never
    sql("UPDATE groups SET profits_unlocked = 1 WHERE id = 1")
    body = client.get("/api/profits/summary", headers=asha).get_json()
    assert {"net_profit_to_distribute", "total_hisa_units", "profit_per_unit", "breakdown"} <= set(body)
    assert body["breakdown"] and {"member_name", "profit_share", "total_payout"} <= set(body["breakdown"][0])
    sql("UPDATE groups SET profits_unlocked = 0 WHERE id = 1")


def test_settings_read_and_admin_write(client, asha, neema):
    s = client.get("/api/settings", headers=asha).get_json()
    assert s["interest_rate"] and s["loan_tier1_amount"]
    assert client.get("/api/settings", headers=neema).status_code == 403  # treasurer+ only
    h = {**asha, "Idempotency-Key": "settings-1"}
    r = client.post("/api/settings", json={"daily_penalty_amount": "1500"}, headers=h)
    assert r.status_code == 200
    assert client.get("/api/settings", headers=asha).get_json()["daily_penalty_amount"] == "1500"
    client.post("/api/settings", json={"daily_penalty_amount": "1000"}, headers={**asha, "Idempotency-Key": "settings-2"})


def test_full_report(client, asha):
    rows = client.get("/api/reports", headers=asha).get_json()["report"]
    assert rows and {"member_name", "total_savings", "remaining_loans", "total_penalties", "net_contribution_position"} <= set(rows[0])


def test_profits_follow_debts_first_rule(client, asha, sql):
    """Tamar's rule: debts paid from Hisa, then Hisa Anzia, then Jamii; only Hisa left earns profit."""
    sql("UPDATE groups SET profits_unlocked = 1 WHERE id = 1")
    try:
        body = client.get("/api/profits/summary", headers=asha).get_json()
        rows = {r["member_name"]: r for r in body["breakdown"]}
        for r in rows.values():
            assert {"hisa_anzia", "hisa_contributed", "jamii", "net_savings", "units_lost_to_debt"} <= set(r)
            # debts come out of Hisa first; only the Hisa left earns profit
            debts = r["loan_balance_due"] + r["penalties_due"]
            assert abs(r["qualifying_hisa"] - max(r["hisa_contributed"] - debts, 0)) < 1
            covered = r["debt_from_hisa"] + r["debt_from_hisa_anzia"] + r["debt_from_jamii"] + r["debt_uncovered"]
            assert abs(covered - debts) < 1
        rehema = rows["Rehema Ally"]  # 1,000,000 loan, 600,000 still owed in the seed
        assert rehema["debt_from_hisa"] == rehema["hisa_contributed"]  # all her Hisa went to the debt
        assert rehema["hisa_units"] == 0
        assert rehema["units_lost_to_debt"] > 0
        assert rehema["total_payout"] < 0  # owes the group more than she has saved
        pdf = client.get("/profits/download", headers=asha)
        assert pdf.status_code == 200 and pdf.mimetype == "application/pdf"
    finally:
        sql("UPDATE groups SET profits_unlocked = 0 WHERE id = 1")


def test_member_management(client, asha, neema, sql):
    h = lambda k: {**asha, "Idempotency-Key": k}
    r = client.post("/api/members", json={"name": "Mwanachama Mpya", "phone": "255711000111"}, headers=h("mm-add"))
    assert r.status_code == 200
    mid = r.get_json()["id"]
    # edit name / phone
    assert client.put(f"/api/members/{mid}", json={"name": "Mwanachama Mpya Kabisa", "phone": "255711000112"}, headers=h("mm-edit")).status_code == 200
    # login email (admin only, unique in the group, validated)
    assert client.put(f"/api/members/{mid}/contact", json={"email": "Mpya@Example.com"}, headers=h("mm-mail")).status_code == 200
    c = client.get(f"/api/members/{mid}/contact", headers=asha).get_json()
    assert c["email"] == "mpya@example.com" and c["linked"] is False
    assert client.put(f"/api/members/{mid}/contact", json={"email": "not-an-email"}, headers=h("mm-mail2")).status_code == 400
    assert client.put(f"/api/members/3/contact", json={"email": "mpya@example.com"}, headers=h("mm-mail3")).get_json()["code"] == "EMAIL_TAKEN"
    assert client.get(f"/api/members/{mid}/contact", headers=neema).status_code == 403
    # role + active
    assert client.post("/api/member/set-role", json={"member_id": mid, "role": "treasurer"}, headers=h("mm-role")).status_code == 200
    assert client.post("/api/member/toggle-active", json={"member_id": mid, "is_active": False}, headers=h("mm-off")).status_code == 200
    row = sql("SELECT role, is_active FROM members WHERE id = %s", (mid,))[0]
    assert row["role"] == "treasurer" and row["is_active"] == 0
    # delete works only without records
    assert client.delete(f"/api/members/{mid}", headers=h("mm-del")).status_code == 200
    assert client.delete("/api/members/4", headers=h("mm-del2")).status_code == 400  # Juma has records


def test_money_check_statement_upload_and_view(client, asha, neema, sql):
    from io import BytesIO
    r = post(client, asha, "/api/reconciliation/check", {"actual_balance": 300000, "statement_ref": "STMT-TEST"}, "flow-stmt-check")
    check_id = r.get_json()["check"]["id"]
    pdf = b"%PDF-1.4\n% fake M-Koba statement\n"
    up = lambda h: client.post(f"/api/reconciliation/{check_id}/statement", headers=h,
                               data={"file": (BytesIO(pdf), "mkoba-nov.pdf", "application/pdf")}, content_type="multipart/form-data")
    assert up(neema).status_code == 403                      # members can't upload
    first = up(asha)
    assert first.status_code == 200
    assert up(asha).get_json()["code"] == "STATEMENT_EXISTS"  # retry never stores twice
    listed = client.get("/api/reconciliation/statements", headers=neema).get_json()["statements"]
    assert any(s["check_id"] == check_id and s["filename"] == "mkoba-nov.pdf" for s in listed)
    got = client.get(f"/api/reconciliation/{check_id}/statement", headers=neema)  # members can view
    assert got.status_code == 200 and got.data == pdf
    bad = client.post(f"/api/reconciliation/{check_id}/statement", headers=asha,
                      data={"file": (BytesIO(b"MZ"), "virus.exe", "application/x-msdownload")}, content_type="multipart/form-data")
    assert bad.status_code in (400, 409)


def test_debts_first_rule_order():
    from app import profit_units_after_debts as rule
    # Hisa covers the debt: what is left of Hisa earns profit
    r = rule(100000, 50000, 20000, 30000, 0, 5000)
    assert (r["debt_from_hisa"], r["debt_from_hisa_anzia"], r["debt_from_jamii"]) == (30000, 0, 0)
    assert r["qualifying"] == 70000 and r["units"] == 14
    # Hisa is not enough: Hisa Anzia next, then Jamii; no units at all
    r = rule(100000, 50000, 20000, 130000, 10000, 5000)
    assert (r["debt_from_hisa"], r["debt_from_hisa_anzia"], r["debt_from_jamii"], r["debt_uncovered"]) == (100000, 40000, 0, 0)
    assert r["units"] == 0
    r = rule(100000, 50000, 20000, 200000, 0, 5000)
    assert (r["debt_from_jamii"], r["debt_uncovered"]) == (20000, 30000)
    # no debts: all Hisa earns
    assert rule(25000, 10000, 5000, 0, 0, 5000)["units"] == 5


def test_repayment_with_chosen_date_is_logged(client, asha, sql):
    loan = sql("SELECT id FROM loans WHERE group_id = 1 AND status <> 'Cleared' ORDER BY id LIMIT 1")[0]["id"]
    r = post(client, asha, "/api/rejesho", {"loan_id": loan, "amount": 7000, "date": "2026-11-03"}, "flow-r-date")
    assert r.status_code == 200
    row = sql("SELECT date FROM rejesho WHERE loan_id = %s AND amount = 7000 ORDER BY id DESC LIMIT 1", (loan,))[0]
    assert row["date"] == "2026-11-03"
    log = sql("SELECT summary, created_at FROM audit_log WHERE group_id = 1 AND action = 'add_rejesho' ORDER BY id DESC LIMIT 1")[0]
    assert "paid on 2026-11-03" in log["summary"] and log["created_at"] is not None
    assert post(client, asha, "/api/rejesho", {"loan_id": loan, "amount": 7000, "date": "2099-01-01"}, "flow-r-future").status_code == 400
    assert post(client, asha, "/api/rejesho", {"loan_id": loan, "amount": 7000, "date": "03/11/2026"}, "flow-r-bad").status_code == 400


def test_money_out_notifies_members_once(client, asha, users, sql, monkeypatch):
    import mobile_routes
    import push

    sent = []

    class Resp:
        def json(self):
            return {"data": [{"status": "ok"}]}

    monkeypatch.setattr(mobile_routes, "PUSH_IN_BACKGROUND", False)
    monkeypatch.setattr(push.requests, "post", lambda url, json=None, headers=None, timeout=None: sent.append(json) or Resp())
    sql("UPDATE members SET user_id = %s WHERE email = 'neema.dev@example.com' AND group_id = 1", (users["neema"],))
    sql("INSERT INTO device_tokens (auth_user_id, expo_token, platform) VALUES (%s, 'ExponentPushToken[moneyout1234567]', 'android') ON CONFLICT DO NOTHING", (users["neema"],))
    try:
        r = post(client, asha, "/api/loans", {"member_id": 5, "principal": 200000}, "flow-push-loan")
        assert r.status_code == 200
        msgs = [m for batch in sent for m in batch]
        assert any(m["title"] == "Mkopo umetolewa" and "TZS 200,000" in m["body"] for m in msgs)
        n = len(sent)
        post(client, asha, "/api/loans", {"member_id": 5, "principal": 200000}, "flow-push-loan")  # retry
        assert len(sent) == n  # a replayed request never notifies twice
        post(client, asha, "/api/contributions", {"member_id": 4, "type": "hisa", "amount": 5000, "transaction_date": "2026-11-18"}, "flow-push-c")
        assert len(sent) == n  # a receipt for another member does not reach Neema
    finally:
        sql("DELETE FROM device_tokens WHERE expo_token = 'ExponentPushToken[moneyout1234567]'")


def test_subscription_pricing_minimum_then_per_member():
    from app import subscription_amount
    assert subscription_amount(0) == 30000
    assert subscription_amount(12) == 30000      # under 30 members: the minimum
    assert subscription_amount(30) == 30000
    assert subscription_amount(45) == 45000      # above 30: 1,000 per member


def test_premium_opens_profit_sharing_and_summary_shows_it(client, asha, neema, sql):
    sql("UPDATE groups SET profits_unlocked = 0 WHERE id = 1")
    sql("DELETE FROM group_addons WHERE group_id = 1")
    try:
        assert client.get("/api/profits/summary", headers=asha).get_json()["code"] == "PROFITS_LOCKED"
        summary = client.get("/api/subscription/summary", headers=neema).get_json()
        assert summary["premium"]["active"] is False
        assert summary["monthly_amount"] == (0 if summary["is_free"] else 30000) and summary["pricing"] == {"min_tzs": 30000, "per_member_tzs": 1000}
        sql("INSERT INTO group_addons (group_id, addon, active_from, active_until, amount_paid) "
            "VALUES (1, 'sms_reminders', CURRENT_DATE - 1, CURRENT_DATE + 29, 0)")
        assert client.get("/api/subscription/summary", headers=neema).get_json()["premium"]["active"] is True
        assert client.get("/api/profits/summary", headers=asha).status_code == 200
        assert client.get("/profits/download", headers=asha).status_code == 200
    finally:
        sql("DELETE FROM group_addons WHERE group_id = 1")


def test_contribution_sends_receipt_to_member_and_leaders(client, asha, users, sql, monkeypatch):
    import mobile_routes
    import push

    sent = []

    class Resp:
        def json(self):
            return {"data": [{"status": "ok"}]}

    monkeypatch.setattr(mobile_routes, "PUSH_IN_BACKGROUND", False)
    monkeypatch.setattr(push.requests, "post", lambda url, json=None, headers=None, timeout=None: sent.append(json) or Resp())
    calls = []
    real = push.send_push
    monkeypatch.setattr(push, "send_push", lambda db, ids, *a, **k: calls.append(sorted(ids)) or real(db, ids, *a, **k))
    neema_id = sql("SELECT id FROM members WHERE email = 'neema.dev@example.com' AND group_id = 1")[0]["id"]
    asha_id = sql("SELECT id FROM members WHERE email = 'asha.dev@example.com' AND group_id = 1")[0]["id"]
    r = post(client, asha, "/api/contributions", {"member_id": neema_id, "type": "hisa", "amount": 15000, "transaction_date": "2026-11-18"}, "flow-receipt-c")
    assert r.status_code == 200
    assert calls, "a receipt should be sent"
    ids = calls[-1]
    assert neema_id in ids and asha_id not in ids   # the member gets it; the person who recorded it does not
    leaders = {r["id"] for r in sql("SELECT id FROM members WHERE group_id = 1 AND role IN ('admin','treasurer') AND is_active = 1")}
    assert (leaders - {asha_id}) <= set(ids)


def test_jamii_policy_return_or_keep(client, asha, sql):
    """'return': Jamii comes back (minus the share spent) and counts in savings; 'keep': it is a group fund."""
    sql("UPDATE groups SET profits_unlocked = 1 WHERE id = 1")
    sql("DELETE FROM settings WHERE group_id = 1 AND key = 'jamii_policy'")
    try:
        legacy = client.get("/api/profits/summary", headers=asha).get_json()
        for r in legacy["breakdown"]:  # no setting chosen: original rule, full Jamii counted
            assert r["jamii_returned"] == round(r["jamii"])
        assert client.post("/api/settings", json={"jamii_policy": "return"}, headers=asha).status_code == 200
        ret = client.get("/api/profits/summary", headers=asha).get_json()
        assert ret["jamii_policy"] == "return" and ret["jamii_group_fund"] == 0
        for r in ret["breakdown"]:
            assert abs(r["savings"] - (r["hisa_anzia"] + r["hisa_contributed"] + r["jamii_returned"])) < 1
            assert r["jamii_returned"] <= r["jamii"] + 0.5
            assert abs(r["total_payout"] - (r["savings"] + r["profit_share"] - r["loan_balance_due"] - r["penalties_due"])) < 1
        assert client.post("/api/settings", json={"jamii_policy": "keep"}, headers=asha).status_code == 200
        keep = client.get("/api/profits/summary", headers=asha).get_json()
        assert keep["jamii_policy"] == "keep" and keep["jamii_group_fund"] == round(keep["jamii_collected"] - keep["jamii_spent"])
        for r in keep["breakdown"]:
            assert r["jamii_returned"] == 0 and r["debt_from_jamii"] == 0
            assert abs(r["savings"] - (r["hisa_anzia"] + r["hisa_contributed"])) < 1
        # nonsense values are ignored
        client.post("/api/settings", json={"jamii_policy": "steal"}, headers=asha)
        assert client.get("/api/settings", headers=asha).get_json()["jamii_policy"] == "keep"
    finally:
        sql("DELETE FROM settings WHERE group_id = 1 AND key = 'jamii_policy'")
