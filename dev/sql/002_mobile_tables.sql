-- 002_mobile_tables.sql: new tables for the Loopay mobile app (Stage 2).
-- Purely additive: two NEW tables, nothing existing is changed. Safe to run more than once.
-- RLS on with no policies: only the backend (table owner) can read/write them; the public
-- Supabase keys get nothing, same as the other tables.
--
-- Status: applied to loopay-dev (wdbgsgvfnmgrfayprikn) 2026-11-19. NOT applied to live.

-- Idempotency-Key records for money-creating POSTs (see backend/idempotency.py)
CREATE TABLE IF NOT EXISTS public.idempotency_keys (
    id            BIGSERIAL PRIMARY KEY,
    scope         TEXT        NOT NULL,          -- "user:<uuid>|group:<id>" or "member:<id>|group:<id>"
    key           TEXT        NOT NULL CHECK (char_length(key) <= 200),
    method        TEXT        NOT NULL,
    path          TEXT        NOT NULL,
    request_hash  TEXT        NOT NULL,          -- sha256 of method + path + body
    state         TEXT        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done')),
    status_code   INTEGER,
    response_body TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at  TIMESTAMPTZ,
    CONSTRAINT uq_idempotency_scope_key UNIQUE (scope, key)
);
CREATE INDEX IF NOT EXISTS idx_idempotency_created ON public.idempotency_keys (created_at);

-- Expo push tokens, one row per device. Linked either to the Supabase user (email login) or,
-- for phone/email + password logins (members.password), to that person's member rows.
CREATE TABLE IF NOT EXISTS public.device_tokens (
    id            BIGSERIAL PRIMARY KEY,
    auth_user_id  UUID        REFERENCES auth.users(id) ON DELETE CASCADE,
    member_ids    INTEGER[],
    expo_token    TEXT        NOT NULL UNIQUE,
    platform      TEXT        NOT NULL CHECK (platform IN ('ios', 'android')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_device_tokens_user ON public.device_tokens (auth_user_id);
-- (safe to re-run on a database that already has the older device_tokens table)
ALTER TABLE public.device_tokens ALTER COLUMN auth_user_id DROP NOT NULL;
ALTER TABLE public.device_tokens ADD COLUMN IF NOT EXISTS member_ids INTEGER[];
CREATE INDEX IF NOT EXISTS idx_device_tokens_members ON public.device_tokens USING GIN (member_ids);

ALTER TABLE public.idempotency_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.device_tokens    ENABLE ROW LEVEL SECURITY;
