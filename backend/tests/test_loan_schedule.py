"""loan_schedule must match the penalty slot rules in app.py exactly."""
from datetime import date

from loan_schedule import installment_due_dates, schedule


def test_due_dates_walk_back_from_final_due():
    d = installment_due_dates(date(2026, 12, 4), 3)
    assert d == {1: date(2026, 10, 4), 2: date(2026, 11, 4), 3: date(2026, 12, 4)}


def test_due_dates_cross_the_year_and_clamp_month_end():
    d = installment_due_dates(date(2027, 2, 28), 3)
    assert d[1] == date(2026, 12, 28) and d[2] == date(2027, 1, 28) and d[3] == date(2027, 2, 28)
    d = installment_due_dates(date(2026, 4, 30), 2)  # base 2026-02-30 -> clamped per month
    assert d[1] == date(2026, 3, 30) and d[2] == date(2026, 4, 30)


def test_next_installment_after_partial_payment():
    items, nxt = schedule(800000, 3, "2026-12-04", 416667, today=date(2026, 11, 19))
    assert [i["status"] for i in items] == ["paid", "overdue", "upcoming"]
    assert nxt == {"number": 2, "due_date": "2026-11-04", "amount_due": 116666.33, "overdue": True}


def test_next_installment_not_yet_due():
    items, nxt = schedule(300000, 3, "2027-02-10", 0, today=date(2026, 11, 19))
    assert nxt["number"] == 1 and nxt["due_date"] == "2026-12-10" and nxt["overdue"] is False
    assert nxt["amount_due"] == 100000.0
    assert items[0]["status"] == "due" and items[1]["status"] == "upcoming"


def test_fully_paid_has_no_next():
    _, nxt = schedule(300000, 1, "2026-08-21", 300000, today=date(2026, 11, 19))
    assert nxt is None


def test_one_shilling_tolerance_like_penalties():
    _, nxt = schedule(800000, 3, "2026-12-04", 266666.0, today=date(2026, 10, 1))
    assert nxt["number"] == 2  # 266,666 covers the 266,666.67 target within 1 TZS


def test_bad_input_is_empty():
    assert schedule(1000, 0, "2026-01-01", 0, today=date(2026, 1, 1)) == ([], None)
