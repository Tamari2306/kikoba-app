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


def test_profits_follow_net_savings_rule(client, asha, sql):
    """Tamar's rule: only Hisa left after loans + penalties earns profit; payout may be negative."""
    sql("UPDATE groups SET profits_unlocked = 1 WHERE id = 1")
    try:
        body = client.get("/api/profits/summary", headers=asha).get_json()
        rows = {r["member_name"]: r for r in body["breakdown"]}
        for r in rows.values():
            assert {"hisa_anzia", "hisa_contributed", "jamii", "net_savings", "units_lost_to_debt"} <= set(r)
            # qualifying Hisa never exceeds what is left after debts
            unit = 5000
            assert r["hisa_units"] * unit <= max(r["net_savings"], 0) + 1
        rehema = rows["Rehema Ally"]  # 1,000,000 loan, 600,000 still owed in the seed
        assert rehema["net_savings"] < rehema["hisa_contributed"]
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
