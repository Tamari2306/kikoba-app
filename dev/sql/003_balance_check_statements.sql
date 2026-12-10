-- 003_balance_check_statements.sql: M-Koba statements attached to Money Checks.
-- Purely additive: one NEW table. Files are stored in the database (not on Render's disk, which is
-- wiped on every deploy). Max 5 MB per file is enforced by the backend. Safe to run more than once.
--
-- Status: applied to loopay-dev (wdbgsgvfnmgrfayprikn) 2026-12-10. NOT applied to live.

CREATE TABLE IF NOT EXISTS public.balance_check_statements (
    id               BIGSERIAL PRIMARY KEY,
    group_id         INTEGER     NOT NULL,
    check_id         INTEGER     NOT NULL REFERENCES public.balance_checks(id) ON DELETE CASCADE,
    filename         TEXT        NOT NULL,
    mime_type        TEXT        NOT NULL,
    size_bytes       INTEGER     NOT NULL CHECK (size_bytes > 0 AND size_bytes <= 5242880),
    data             BYTEA       NOT NULL,
    uploaded_by      INTEGER,
    uploaded_by_name TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_statement_per_check UNIQUE (check_id)
);
CREATE INDEX IF NOT EXISTS idx_statements_group ON public.balance_check_statements (group_id, check_id);

ALTER TABLE public.balance_check_statements ENABLE ROW LEVEL SECURITY;
