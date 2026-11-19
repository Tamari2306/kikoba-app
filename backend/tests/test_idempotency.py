"""Idempotency-Key: a retried money POST must never create a second row."""


def count(sql, q, params=()):
    return sql(q, params)[0]["n"]


def test_same_key_twice_creates_one_contribution(client, asha, sql):
    body = {"member_id": 4, "type": "hisa", "amount": 7777, "date": "2026-11-19"}
    q = "SELECT count(*) AS n FROM contributions WHERE member_id = 4 AND amount = 7777"
    before = count(sql, q)
    h = {**asha, "Idempotency-Key": "contrib-retry-1"}
    r1 = client.post("/api/contributions", json=body, headers=h)
    r2 = client.post("/api/contributions", json=body, headers=h)
    assert r1.status_code == r2.status_code == 200
    assert r2.headers.get("Idempotent-Replayed") == "true"
    assert r2.get_json() == r1.get_json()
    assert count(sql, q) == before + 1


def test_key_reused_for_different_request_is_422(client, asha):
    h = {**asha, "Idempotency-Key": "contrib-retry-2"}
    assert client.post("/api/contributions", json={"member_id": 4, "type": "hisa", "amount": 100}, headers=h).status_code == 200
    r = client.post("/api/contributions", json={"member_id": 4, "type": "hisa", "amount": 200}, headers=h)
    assert r.status_code == 422
    assert r.get_json()["code"] == "IDEMPOTENCY_KEY_REUSED"


def test_without_key_web_behaviour_is_unchanged(client, asha, sql):
    body = {"member_id": 5, "type": "jamii", "amount": 3333}
    q = "SELECT count(*) AS n FROM contributions WHERE member_id = 5 AND amount = 3333"
    before = count(sql, q)
    client.post("/api/contributions", json=body, headers=asha)
    client.post("/api/contributions", json=body, headers=asha)
    assert count(sql, q) == before + 2


def test_rejesho_retry(client, asha, sql):
    loan = sql("SELECT id FROM loans WHERE group_id = 1 AND status <> 'Cleared' ORDER BY id LIMIT 1")[0]["id"]
    q = "SELECT count(*) AS n FROM rejesho WHERE loan_id = %s AND amount = 4321"
    before = count(sql, q, (loan,))
    h = {**asha, "Idempotency-Key": "rejesho-retry-1"}
    for _ in range(3):
        assert client.post("/api/rejesho", json={"loan_id": loan, "amount": 4321}, headers=h).status_code == 200
    assert count(sql, q, (loan,)) == before + 1


def test_penalty_payment_retry(client, asha, sql):
    p = sql("SELECT id FROM penalties WHERE group_id = 1 AND type = 'manual' AND amount > COALESCE(amount_paid,0) ORDER BY id LIMIT 1")[0]["id"]
    paid_before = sql("SELECT COALESCE(amount_paid,0) AS a FROM penalties WHERE id = %s", (p,))[0]["a"]
    h = {**asha, "Idempotency-Key": "penalty-pay-retry-1"}
    for _ in range(2):
        assert client.post(f"/api/record_penalty_payment/{p}", json={"amount": 500}, headers=h).status_code == 200
    assert sql("SELECT COALESCE(amount_paid,0) AS a FROM penalties WHERE id = %s", (p,))[0]["a"] == paid_before + 500


def test_loan_retry(client, asha, sql):
    q = "SELECT count(*) AS n FROM loans WHERE member_id = 6 AND principal = 123000"
    before = count(sql, q)
    h = {**asha, "Idempotency-Key": "loan-retry-1"}
    r1 = client.post("/api/loans", json={"member_id": 6, "principal": 123000}, headers=h)
    r2 = client.post("/api/loans", json={"member_id": 6, "principal": 123000}, headers=h)
    assert r1.status_code == 200 and r2.headers.get("Idempotent-Replayed") == "true"
    assert count(sql, q) == before + 1


def test_expense_retry(client, asha, sql):
    body = {"category": "transport", "amount": 2500, "paid_to": "Boda boda", "description": "Kupeleka nyaraka benki"}
    q = "SELECT count(*) AS n FROM expenses WHERE group_id = 1 AND amount = 2500 AND category = 'transport'"
    before = count(sql, q)
    h = {**asha, "Idempotency-Key": "expense-retry-1"}
    assert client.post("/api/expenses", json=body, headers=h).status_code == 200
    assert client.post("/api/expenses", json=body, headers=h).status_code == 200
    assert count(sql, q) == before + 1


def test_keys_are_scoped_per_user(client, asha, neema, sql):
    """The same key from another person is a different request, not a replay."""
    h1 = {**asha, "Idempotency-Key": "shared-key"}
    h2 = {**neema, "Idempotency-Key": "shared-key"}
    assert client.post("/api/contributions", json={"member_id": 4, "type": "hisa", "amount": 1}, headers=h1).status_code == 200
    r = client.post("/api/contributions", json={"member_id": 4, "type": "hisa", "amount": 1}, headers=h2)
    assert r.status_code == 403  # neema is a member: her own request is judged on its own


def test_validation_errors_are_not_retried_into_success(client, asha):
    h = {**asha, "Idempotency-Key": "bad-expense-1"}
    r1 = client.post("/api/expenses", json={"category": "nope", "amount": 1}, headers=h)
    r2 = client.post("/api/expenses", json={"category": "nope", "amount": 1}, headers=h)
    assert r1.status_code == r2.status_code == 400
