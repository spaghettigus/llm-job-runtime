-- Schema for llm-job-runtime. All tables live in the default public schema.
-- Safe to run on a fresh database and to re-run on one that already has it.

CREATE TABLE IF NOT EXISTS org (
  id text PRIMARY KEY,
  max_running integer NOT NULL CHECK (max_running >= 0)
);

CREATE TABLE IF NOT EXISTS member (
  id text PRIMARY KEY,
  org_id text REFERENCES org (id),
  max_running integer NOT NULL CHECK (max_running >= 0)
);

CREATE TABLE IF NOT EXISTS wallet (
  member_id text PRIMARY KEY REFERENCES member (id),
  balance_micro bigint NOT NULL DEFAULT 0 CHECK (balance_micro >= 0),
  held_micro bigint NOT NULL DEFAULT 0 CHECK (held_micro >= 0),
  CHECK (held_micro <= balance_micro)
);

CREATE TABLE IF NOT EXISTS job (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  member_id text NOT NULL REFERENCES member (id),
  org_id text REFERENCES org (id),
  state text NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed')),
  hold_micro bigint NOT NULL CHECK (hold_micro >= 0),
  attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
  lease_until timestamptz,
  result jsonb,
  failure text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  CHECK (attempt <= max_attempts),
  CHECK ((state IN ('succeeded', 'failed')) = (finished_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS job_active_member_idx
  ON job (member_id)
  WHERE state IN ('queued', 'running');

CREATE INDEX IF NOT EXISTS job_active_org_idx
  ON job (org_id)
  WHERE org_id IS NOT NULL AND state IN ('queued', 'running');

CREATE INDEX IF NOT EXISTS job_claimable_idx
  ON job (created_at, id)
  WHERE state IN ('queued', 'running');

CREATE TABLE IF NOT EXISTS usage (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  call_id text NOT NULL UNIQUE,
  job_id bigint NOT NULL REFERENCES job (id),
  attempt integer NOT NULL CHECK (attempt >= 1),
  cost_micro bigint NOT NULL CHECK (cost_micro >= 0),
  charged_micro bigint CHECK (charged_micro IS NULL OR (charged_micro >= 0 AND charged_micro <= cost_micro)),
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS usage_job_attempt_idx
  ON usage (job_id, attempt, id);

CREATE TABLE IF NOT EXISTS ledger_entry (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  member_id text NOT NULL REFERENCES member (id),
  job_id bigint REFERENCES job (id),
  kind text NOT NULL CHECK (kind IN ('grant', 'charge')),
  amount_micro bigint NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CHECK (
    (kind = 'grant' AND job_id IS NULL AND amount_micro > 0)
    OR (kind = 'charge' AND job_id IS NOT NULL AND amount_micro < 0)
  )
);

CREATE UNIQUE INDEX IF NOT EXISTS ledger_entry_one_charge_per_job_idx
  ON ledger_entry (job_id)
  WHERE kind = 'charge';

CREATE INDEX IF NOT EXISTS ledger_entry_member_idx
  ON ledger_entry (member_id, id);
