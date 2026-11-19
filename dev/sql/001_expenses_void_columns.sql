-- 001_expenses_void_columns.sql
-- Fixes: GET /api/expenses and POST /api/expenses/<id>/void fail on live with
--   psycopg2.errors.UndefinedColumn: column "void_reason" does not exist
-- because the live `expenses` table was created before these columns existed
-- (app.py's CREATE TABLE IF NOT EXISTS never adds columns to an existing table).
--
-- Purely additive: adds three nullable columns. No data changes, no locks of note
-- (expenses has 0 rows on live as of 2026-11-18). Safe to run more than once.
--
-- Status: applied to loopay-dev (wdbgsgvfnmgrfayprikn) 2026-11-19.
--         NOT applied to live kikoba-app. Run it there yourself in the SQL editor when approved.

ALTER TABLE public.expenses ADD COLUMN IF NOT EXISTS void_reason    TEXT;
ALTER TABLE public.expenses ADD COLUMN IF NOT EXISTS voided_by_name TEXT;
ALTER TABLE public.expenses ADD COLUMN IF NOT EXISTS voided_at      TIMESTAMP;
