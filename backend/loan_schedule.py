"""
loan_schedule.py: a loan's monthly installments, using EXACTLY the slot rules of
auto_insert_loan_penalties() in app.py, so the app's "next installment" can never disagree
with how penalties are charged:

  * monthly_rejesho = principal / months
  * installment k (1..months) is due on: (final due_date shifted back `months` months) + k months,
    day clamped to the month's length
  * installment k is covered when cumulative rejesho >= monthly_rejesho * k  (1 TZS tolerance)

Read-only and additive: used to add `next_installment` / `schedule` to API responses.
"""
import calendar
from datetime import date, datetime

TOLERANCE = 1.0


def installment_due_dates(final_due: date, months: int) -> dict:
    """Same arithmetic as auto_insert_loan_penalties."""
    base_day = final_due.day
    base_month = final_due.month - months
    base_year = final_due.year
    while base_month <= 0:  # (app.py handles one wrap; loop also covers months > 12)
        base_month += 12
        base_year -= 1
    due = {}
    for mn in range(1, months + 1):
        dm = base_month + mn
        dy = base_year
        while dm > 12:
            dm -= 12
            dy += 1
        due[mn] = date(dy, dm, min(base_day, calendar.monthrange(dy, dm)[1]))
    return due


def schedule(principal: float, months: int, final_due_str: str, total_repaid: float, today: date):
    """
    Returns (installments, next_installment).
      installments: [{"number", "due_date", "amount", "cumulative", "status": paid|overdue|due|upcoming}]
      next_installment: the first not-yet-covered installment
        {"number", "due_date", "amount_due", "overdue"} or None when fully covered.
    `amount_due` = what still has to be paid to cover that installment (cumulative target - repaid).
    """
    months = int(months or 0)
    if months <= 0 or not final_due_str:
        return [], None
    final_due = datetime.strptime(final_due_str[:10], "%Y-%m-%d").date()
    monthly = float(principal) / months
    dues = installment_due_dates(final_due, months)
    repaid = float(total_repaid or 0)

    items, nxt = [], None
    for k in range(1, months + 1):
        target = monthly * k
        covered = repaid >= target - TOLERANCE
        if covered:
            status = "paid"
        elif today > dues[k]:
            status = "overdue"
        elif nxt is None:
            status = "due"
        else:
            status = "upcoming"
        items.append({
            "number": k,
            "due_date": dues[k].isoformat(),
            "amount": round(monthly, 2),
            "cumulative": round(target, 2),
            "status": status,
        })
        if not covered and nxt is None:
            nxt = {
                "number": k,
                "due_date": dues[k].isoformat(),
                "amount_due": round(max(target - repaid, 0.0), 2),
                "overdue": today > dues[k],
            }
    return items, nxt
