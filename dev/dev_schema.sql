-- dev_schema.sql: recreate the Kikoba schema on an EMPTY dev database (loopay-dev).
-- Mirrors the live public schema as of 2026-11-18 (structure read from the catalog, no data).
-- Safe to re-run: every statement is IF NOT EXISTS / idempotent.
-- NOT for production. Legacy backup tables (penalties_backup, penalties_monthly_backup_*) are omitted.

-- ── core ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS groups (
    id                   SERIAL PRIMARY KEY,
    name                 TEXT NOT NULL,
    created_at           TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    owner_email          TEXT,
    is_active            INTEGER DEFAULT 1,
    subscription_status  TEXT DEFAULT 'active',
    subscription_expires DATE,
    grace_until          DATE,
    is_free              INTEGER DEFAULT 0,
    profits_unlocked     INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS settings (
    id       SERIAL PRIMARY KEY,
    group_id INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    key      TEXT NOT NULL,
    value    TEXT,
    CONSTRAINT settings_group_id_key_key UNIQUE (group_id, key)
);

CREATE TABLE IF NOT EXISTS loan_rules (
    id            SERIAL PRIMARY KEY,
    group_id      INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    min_principal REAL NOT NULL,
    max_principal REAL NOT NULL,
    days          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS members (
    id          SERIAL PRIMARY KEY,
    name        TEXT NOT NULL,
    phone       TEXT,
    email       TEXT,
    password    TEXT,
    joined_date TEXT NOT NULL,
    group_id    INTEGER REFERENCES groups(id) ON DELETE SET NULL,
    is_system   INTEGER DEFAULT 0,
    role        TEXT DEFAULT 'member',
    is_active   INTEGER DEFAULT 1,
    user_id     UUID REFERENCES auth.users(id)
);

CREATE TABLE IF NOT EXISTS contributions (
    id               SERIAL PRIMARY KEY,
    member_id        INTEGER NOT NULL REFERENCES members(id) ON DELETE CASCADE,
    group_id         INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    type             TEXT NOT NULL,
    amount           REAL NOT NULL,
    date             TEXT NOT NULL,
    transaction_date TEXT
);

CREATE TABLE IF NOT EXISTS loans (
    id                 SERIAL PRIMARY KEY,
    member_id          INTEGER NOT NULL REFERENCES members(id) ON DELETE CASCADE,
    group_id           INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    principal          REAL NOT NULL,
    interest           REAL NOT NULL,
    total              REAL NOT NULL,
    net_amount         REAL NOT NULL,
    start_date         TEXT NOT NULL,
    due_date           TEXT NOT NULL,
    months             INTEGER NOT NULL,
    status             TEXT NOT NULL DEFAULT 'Active',
    forgiven           INTEGER DEFAULT 0,
    forgiveness_reason TEXT,
    forgiven_by        TEXT,
    forgiven_at        TEXT
);

CREATE TABLE IF NOT EXISTS rejesho (
    id                 SERIAL PRIMARY KEY,
    loan_id            INTEGER NOT NULL REFERENCES loans(id) ON DELETE CASCADE,
    group_id           INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    amount             REAL NOT NULL,
    date               TEXT NOT NULL,
    due_date           TEXT,
    is_monthly_payment INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS penalties (
    id              SERIAL PRIMARY KEY,
    member_id       INTEGER NOT NULL REFERENCES members(id) ON DELETE CASCADE,
    group_id        INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    loan_id         INTEGER REFERENCES loans(id) ON DELETE SET NULL,
    rejesho_id      INTEGER REFERENCES rejesho(id) ON DELETE SET NULL,
    type            TEXT NOT NULL,
    amount          REAL NOT NULL,
    amount_paid     REAL DEFAULT 0,
    description     TEXT,
    date            TEXT NOT NULL,
    forgiven_amount REAL DEFAULT 0,
    is_frozen       INTEGER DEFAULT 0,
    freeze_reason   TEXT,
    month_num       INTEGER,
    CONSTRAINT uq_penalty_loan_month UNIQUE (loan_id, month_num, type)
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id                SERIAL PRIMARY KEY,
    group_id          INTEGER NOT NULL REFERENCES groups(id),
    period_start      DATE NOT NULL,
    period_end        DATE NOT NULL,
    member_count      INTEGER NOT NULL DEFAULT 0,
    amount_due        INTEGER NOT NULL DEFAULT 0,
    amount_paid       INTEGER NOT NULL DEFAULT 0,
    status            TEXT NOT NULL DEFAULT 'unpaid',
    payment_reference TEXT,
    paid_at           TIMESTAMPTZ,
    notes             TEXT,
    created_at        TIMESTAMPTZ DEFAULT now()
);

-- ── accountability / SMS (created lazily by app.py on live) ───────────
CREATE TABLE IF NOT EXISTS balance_checks (
    id               SERIAL PRIMARY KEY,
    group_id         INTEGER NOT NULL,
    as_of            TEXT NOT NULL,
    actual_balance   NUMERIC NOT NULL,
    expected_balance NUMERIC NOT NULL,
    difference       NUMERIC NOT NULL,
    tolerance        NUMERIC NOT NULL,
    status           TEXT NOT NULL,
    components       TEXT,
    statement_ref    TEXT,
    note             TEXT,
    entered_by       INTEGER,
    entered_by_name  TEXT,
    entered_by_role  TEXT,
    created_at       TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit_log (
    id         SERIAL PRIMARY KEY,
    group_id   INTEGER NOT NULL,
    actor_id   INTEGER,
    actor_name TEXT,
    actor_role TEXT,
    action     TEXT NOT NULL,
    summary    TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT now()
);

-- NOTE: live `expenses` differs from what app.py's _acc_ensure() would create:
-- spent_on is DATE (code: TEXT), recorded_by NOT NULL, and the void columns
-- (void_reason, voided_by_name, voided_at) are MISSING. Mirrored as-is here;
-- see pending_prod_fixes.sql.
CREATE TABLE IF NOT EXISTS expenses (
    id               SERIAL PRIMARY KEY,
    group_id         INTEGER NOT NULL,
    spent_on         DATE NOT NULL,
    category         TEXT NOT NULL,
    amount           NUMERIC NOT NULL,
    paid_to          TEXT,
    description      TEXT,
    approval         TEXT,
    receipt_ref      TEXT,
    recorded_by      INTEGER NOT NULL,
    recorded_by_name TEXT,
    recorded_by_role TEXT,
    created_at       TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    voided           BOOLEAN NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS sms_log (
    id         SERIAL PRIMARY KEY,
    group_id   INTEGER NOT NULL,
    member_id  INTEGER,
    loan_id    INTEGER,
    month_num  INTEGER,
    kind       TEXT NOT NULL,
    phone      TEXT,
    message    TEXT,
    status     TEXT NOT NULL,
    request_id TEXT,
    error      TEXT,
    sent_by    INTEGER,
    created_at TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS group_addons (
    id                SERIAL PRIMARY KEY,
    group_id          INTEGER NOT NULL,
    addon             TEXT NOT NULL,
    active_from       DATE NOT NULL,
    active_until      DATE NOT NULL,
    amount_paid       NUMERIC DEFAULT 0,
    payment_reference TEXT,
    note              TEXT,
    created_at        TIMESTAMP DEFAULT now()
);

-- ── indexes ───────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_members_group_id          ON members (group_id);
CREATE INDEX IF NOT EXISTS idx_members_user_id           ON members (user_id);
CREATE INDEX IF NOT EXISTS idx_contributions_group_id    ON contributions (group_id);
CREATE INDEX IF NOT EXISTS idx_contributions_member_id   ON contributions (member_id);
CREATE INDEX IF NOT EXISTS idx_loans_group_id            ON loans (group_id);
CREATE INDEX IF NOT EXISTS idx_loans_member_id           ON loans (member_id);
CREATE INDEX IF NOT EXISTS idx_penalties_group_id        ON penalties (group_id);
CREATE INDEX IF NOT EXISTS idx_penalties_member_id       ON penalties (member_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_penalties_loan_month ON penalties (loan_id, month_num, type)
    WHERE type = 'monthly_rejesho_late';
CREATE UNIQUE INDEX IF NOT EXISTS uq_subscriptions_group_period ON subscriptions (group_id, period_start);
CREATE INDEX IF NOT EXISTS idx_subscriptions_group_id    ON subscriptions (group_id);
CREATE INDEX IF NOT EXISTS idx_balance_checks_group      ON balance_checks (group_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_audit_log_group           ON audit_log (group_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_expenses_group            ON expenses (group_id, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS uq_sms_log_sent_once    ON sms_log (loan_id, month_num, kind)
    WHERE status = 'sent';
CREATE INDEX IF NOT EXISTS idx_group_addons              ON group_addons (group_id, addon, active_until);

-- ── RLS: same as live. The Flask backend connects as the table owner and
-- bypasses RLS; the Supabase anon/authenticated keys get nothing. ────────
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['groups','settings','loan_rules','members','contributions','loans','rejesho',
                           'penalties','subscriptions','balance_checks','audit_log','expenses','sms_log','group_addons']
  LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
  END LOOP;
  FOREACH t IN ARRAY ARRAY['groups','settings','loan_rules','members','contributions','loans','rejesho','penalties']
  LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname='public' AND tablename=t AND policyname='deny_all_'||t) THEN
      EXECUTE format('CREATE POLICY %I ON %I AS RESTRICTIVE FOR ALL TO anon, authenticated USING (false)', 'deny_all_'||t, t);
    END IF;
  END LOOP;
END $$;
