# Ledger and Dispatch Specification

This document specifies the PostgreSQL schema, transaction functions, error and refusal contracts,
broken-on-purpose test variants, and TypeScript client wrapper for `llm-job-runtime`.

## 1. Units and Invariants

- Money is represented as integer millionths of a dollar (`bigint`), named `*_micro`.
- A job counts against concurrency caps while its `state` is `queued` or `running`.
- Terminal states are `succeeded` and `failed`. A terminal job never changes state again.
- Four invariants must hold at every committed state:
  1. For every `member`, active jobs (`queued` or `running`) `<= member.max_running`.
     For every `org`, active jobs (`queued` or `running`) `<= org.max_running`.
  2. For every `wallet`, `0 <= held_micro <= balance_micro`,
     `balance_micro = COALESCE(SUM(ledger_entry.amount_micro), 0)`, and
     `held_micro = COALESCE(SUM(active job.hold_micro), 0)`.
  3. Every job reaches at most one terminal state and releases its hold at most once.
  4. On `succeeded`, the member pays once for the winning attempt's usage up to
     `(balance_micro - held_micro) + job.hold_micro`, absorbing the remainder and all usage from
     non-winning attempts. On `failed`, the member pays `0` and all usage is absorbed. Every usage
     row of a terminal job has `charged_micro IS NOT NULL`, and every usage row of a non-terminal
     job has `charged_micro IS NULL`.

Canonical SQL checks for all invariants live in `sql/invariants.sql` (0 rows returned = pass).

## 2. Schema (`sql/schema.sql`)

All tables live in the default `public` schema.

### `org`
- `id text PRIMARY KEY`
- `max_running integer NOT NULL CHECK (max_running >= 0)`

### `member`
- `id text PRIMARY KEY`
- `org_id text REFERENCES org(id)` (nullable)
- `max_running integer NOT NULL CHECK (max_running >= 0)`

### `wallet`
- `member_id text PRIMARY KEY REFERENCES member(id)`
- `balance_micro bigint NOT NULL DEFAULT 0 CHECK (balance_micro >= 0)`
- `held_micro bigint NOT NULL DEFAULT 0 CHECK (held_micro >= 0)`
- `CHECK (held_micro <= balance_micro)`

### `job`
- `id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY`
- `member_id text NOT NULL REFERENCES member(id)`
- `org_id text REFERENCES org(id)`
- `state text NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed'))`
- `hold_micro bigint NOT NULL CHECK (hold_micro >= 0)`
- `attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0)`
- `max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts >= 1)`
- `lease_until timestamptz`
- `result jsonb`
- `failure text`
- `created_at timestamptz NOT NULL DEFAULT now()`
- `updated_at timestamptz NOT NULL DEFAULT now()`
- `finished_at timestamptz`
- Constraints:
  - `CHECK (attempt <= max_attempts)`
  - `CHECK ((state IN ('succeeded', 'failed')) = (finished_at IS NOT NULL))`
- Indexes:
  - `job_active_member_idx ON job (member_id) WHERE state IN ('queued', 'running')`
  - `job_active_org_idx ON job (org_id) WHERE org_id IS NOT NULL AND state IN ('queued', 'running')`
  - `job_claimable_idx ON job (created_at, id) WHERE state IN ('queued', 'running')`

### `usage`
- `id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY`
- `call_id text NOT NULL UNIQUE`
- `job_id bigint NOT NULL REFERENCES job(id)`
- `attempt integer NOT NULL CHECK (attempt >= 1)`
- `cost_micro bigint NOT NULL CHECK (cost_micro >= 0)`
- `charged_micro bigint CHECK (charged_micro IS NULL OR (charged_micro >= 0 AND charged_micro <= cost_micro))`
- `created_at timestamptz NOT NULL DEFAULT now()`
- Index:
  - `usage_job_attempt_idx ON usage (job_id, attempt, id)`

### `ledger_entry`
- `id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY`
- `member_id text NOT NULL REFERENCES member(id)`
- `job_id bigint REFERENCES job(id)`
- `kind text NOT NULL CHECK (kind IN ('grant', 'charge'))`
- `amount_micro bigint NOT NULL`
- `created_at timestamptz NOT NULL DEFAULT now()`
- Constraints:
  - `CHECK ((kind = 'grant' AND job_id IS NULL AND amount_micro > 0) OR (kind = 'charge' AND job_id IS NOT NULL AND amount_micro < 0))`
- Unique index:
  - `ledger_entry_one_charge_per_job_idx ON ledger_entry (job_id) WHERE kind = 'charge'`
- Index:
  - `ledger_entry_member_idx ON ledger_entry (member_id, id)`

## 3. Global Lock Order

Every SQL function acquires locks strictly in this order so no two functions can deadlock:

1. Member transaction-level advisory lock: `pg_advisory_xact_lock(hashtextextended(p_member_id, 0))`
2. `org` row: `FOR NO KEY UPDATE`
3. `job` row: `FOR UPDATE` (or `FOR SHARE` in `record_usage`)
4. `wallet` row: `FOR UPDATE`

No function locks more than one job row per transaction.

## 4. SQL Functions (`sql/functions.sql`)

Each function runs inside one transaction and assumes `READ COMMITTED` isolation.

### `grant_credit(p_member_id text, p_amount_micro bigint) RETURNS bigint`
- Raises an exception if `p_amount_micro <= 0` or if `wallet` for `p_member_id` does not exist.
- Locks `wallet` row `FOR UPDATE` (lock 4).
- Adds `p_amount_micro` to `wallet.balance_micro`.
- Inserts a `ledger_entry` with `kind = 'grant'`, `job_id = NULL`, `amount_micro = p_amount_micro`.
- Returns the updated `balance_micro`.

### `admit_job(p_member_id text, p_hold_micro bigint, p_max_attempts integer DEFAULT 3) RETURNS TABLE (status text, job_id bigint)`
- Checks `current_setting('transaction_isolation') = 'read committed'`; raises an exception under
  any other isolation level.
- Raises an exception if `p_hold_micro < 0` or `p_max_attempts < 1`.
- Acquires member advisory lock (lock 1).
- Reads `member.org_id` and `member.max_running` (raises if member not found).
- Counts member's jobs with `state IN ('queued', 'running')`. If `>= member.max_running`, returns
  `('member_cap', NULL)` without modifying any row.
- If `member.org_id IS NOT NULL`:
  - Locks `org` row `FOR NO KEY UPDATE` (lock 2) and reads `org.max_running`.
  - Counts org's jobs with `state IN ('queued', 'running')`. If `>= org.max_running`, returns
    `('org_cap', NULL)` without modifying any row.
- Locks `wallet` row `FOR UPDATE` (lock 4) and reads `balance_micro`, `held_micro`.
  - If `balance_micro - held_micro < p_hold_micro`, returns `('insufficient_balance', NULL)`
    without modifying any row.
  - Otherwise updates `wallet.held_micro = held_micro + p_hold_micro`.
- Inserts into `job` with `state = 'queued'`, `attempt = 0`, `hold_micro = p_hold_micro`,
  `max_attempts = p_max_attempts`, `org_id = member.org_id`.
- Returns `('admitted', new_job_id)`.

### `claim_job(p_lease interval, p_now timestamptz DEFAULT now()) RETURNS TABLE (job_id bigint, member_id text, org_id text, hold_micro bigint, attempt integer, max_attempts integer, lease_until timestamptz)`
- Raises an exception if `p_lease <= interval '0'`.
- Selects the oldest claimable job using `FOR UPDATE SKIP LOCKED` (lock 3):
  - `attempt < max_attempts`
  - AND (`state = 'queued'` OR (`state = 'running'` AND `lease_until <= p_now`))
  - `ORDER BY created_at ASC, id ASC LIMIT 1`
- If none found, returns 0 rows.
- Updates that job: `state = 'running'`, `attempt = attempt + 1`, `lease_until = p_now + p_lease`,
  `updated_at = p_now`.
- Returns the single claimed job row.

### `renew_lease(p_job_id bigint, p_attempt integer, p_lease interval, p_now timestamptz DEFAULT now()) RETURNS TABLE (status text, lease_until timestamptz)`
- Raises an exception if `p_lease <= interval '0'`.
- Locks `job` row `FOR UPDATE` (lock 3).
- If the job does not exist, or `state <> 'running'`, or `attempt <> p_attempt`:
  returns `('stale', NULL)` and changes nothing.
- Otherwise updates `lease_until = p_now + p_lease`, `updated_at = p_now`, and returns
  `('ok', new_lease_until)`.

### `record_usage(p_job_id bigint, p_attempt integer, p_call_id text, p_cost_micro bigint) RETURNS text`
- Raises an exception if `p_cost_micro < 0`, `p_attempt < 1`, or `p_call_id = ''`.
- Locks `job` row `FOR SHARE` (lock 3). Raises if the job does not exist or if `p_attempt > job.attempt`.
- Sets `v_charged = 0` when `job.state IN ('succeeded', 'failed')`, otherwise `NULL`.
- Inserts into `usage (call_id, job_id, attempt, cost_micro, charged_micro)` with
  `ON CONFLICT (call_id) DO NOTHING`.
- Returns `'recorded'` if inserted. If `call_id` already exists with identical `(job_id, attempt, cost_micro)`,
  returns `'duplicate'`; if it exists with a different `job_id`, `attempt`, or `cost_micro`, raises an exception.

### `finish_job(p_job_id bigint, p_attempt integer, p_succeeded boolean, p_result jsonb DEFAULT NULL, p_failure text DEFAULT NULL, p_now timestamptz DEFAULT now()) RETURNS TABLE (status text, charged_micro bigint, absorbed_micro bigint)`
- Checks `current_setting('transaction_isolation') = 'read committed'`; raises an exception under
  any other isolation level.
- Raises an exception if `p_succeeded IS NULL` or `p_now IS NULL`.
- Locks `job` row `FOR UPDATE` (lock 3).
- If the job does not exist, or `state <> 'running'`, or `attempt IS DISTINCT FROM p_attempt`:
  returns `('stale', 0, 0)` and changes nothing.
- Locks `wallet` row `FOR UPDATE` (lock 4).
- Computes:
  - `v_total_cost = COALESCE(SUM(cost_micro), 0)` over all `usage` rows of `p_job_id`.
  - If `p_succeeded`: `v_owed = COALESCE(SUM(cost_micro), 0)` over `usage` rows of `p_job_id` where
    `attempt = p_attempt`.
  - If NOT `p_succeeded`: `v_owed = 0`.
  - `v_available = (wallet.balance_micro - wallet.held_micro) + job.hold_micro`.
  - `v_charge = LEAST(v_owed, v_available)`.
- Updates `wallet`:
  - `held_micro = held_micro - job.hold_micro`
  - `balance_micro = balance_micro - v_charge`
- If `v_charge > 0`:
  - Inserts one `ledger_entry` with `kind = 'charge'`, `job_id = p_job_id`,
    `amount_micro = -v_charge`.
- Settles `usage`:
  - If `p_succeeded`: allocates `v_charge` across `usage` rows where `job_id = p_job_id AND attempt = p_attempt`
    ordered by `id ASC` (each row gets `LEAST(cost_micro, remaining)`), and sets `charged_micro = 0`
    on every `usage` row of `p_job_id` where `attempt <> p_attempt`.
  - If NOT `p_succeeded`: sets `charged_micro = 0` on every `usage` row of `p_job_id`.
- Updates `job`:
  - `state = 'succeeded'` (with `result = p_result`, `failure = NULL`) or
    `state = 'failed'` (with `result = NULL`, `failure = COALESCE(p_failure, 'failed')`)
  - `finished_at = p_now`, `updated_at = p_now`.
- Returns `('ok', v_charge, v_total_cost - v_charge)`.

### `sweep_job(p_now timestamptz DEFAULT now()) RETURNS bigint`
- Checks `current_setting('transaction_isolation') = 'read committed'`; raises an exception under
  any other isolation level.
- Raises an exception if `p_now IS NULL`.
- Picks at most ONE expired job that is out of attempts:
  `state = 'running' AND attempt >= max_attempts AND lease_until <= p_now`,
  ordered by `lease_until ASC, id ASC LIMIT 1`, using `FOR UPDATE SKIP LOCKED` (lock 3), which
  locks and re-checks both conditions atomically under `READ COMMITTED`.
- If none found, returns `NULL`.
- Locks `wallet` row `FOR UPDATE` (lock 4) and decreases `held_micro` by `job.hold_micro`.
- Sets `usage.charged_micro = 0` on every `usage` row of that job where `charged_micro IS NULL`.
- Sets `job.state = 'failed'`, `job.failure = 'lease_expired'`, `job.finished_at = p_now`,
  `job.updated_at = p_now`.
- Returns the swept `job.id`.

## 5. Broken-on-Purpose Variants (`sql/broken/`)

Each file contains one `CREATE OR REPLACE FUNCTION` that removes exactly one concurrency guard so
CI can verify that the hammer catches its removal:

| File | Guard removed | Caught by scenario |
|---|---|---|
| `sql/broken/admit_no_advisory_lock.sql` | `admit_job` without `pg_advisory_xact_lock` | `cap_race` |
| `sql/broken/admit_no_org_lock.sql` | `admit_job` reading `org` without `FOR NO KEY UPDATE` | `cap_race` |
| `sql/broken/finish_no_wallet_lock.sql` | `finish_job` reading `wallet` without `FOR UPDATE` | `last_dollar` |
| `sql/broken/usage_no_job_lock.sql` | `record_usage` reading `job` without `FOR SHARE` | `late_usage` |
| `sql/broken/finish_no_attempt_check.sql` | `finish_job` without checking `attempt = p_attempt` | `late_finisher` |
| `sql/broken/sweep_no_recheck.sql` | `sweep_job` selecting without lock and updating unconditionally | `sweep_race` |

## 6. TypeScript Runtime Client (`typescript/`)

- Uses `pg` (`Pool` / `PoolClient`) with `bigint` values parsed as JavaScript `bigint` (never lossy `number`).
- Exports typed wrappers in `src/store.ts` (re-exported from `src/index.ts`):
  - `RuntimeStore` class wrapping a `pg.Pool`:
    - `createOrg(id: string, maxRunning: number): Promise<void>`
    - `createMember(id: string, maxRunning: number, orgId?: string | null): Promise<void>` (also creates its zero-balance `wallet`)
    - `grantCredit(memberId: string, amountMicro: bigint): Promise<bigint>`
    - `admitJob(memberId: string, holdMicro: bigint, maxAttempts?: number): Promise<AdmitResult>`
    - `claimJob(leaseMs: number, now?: Date): Promise<ClaimedJob | null>`
    - `renewLease(jobId: bigint, attempt: number, leaseMs: number, now?: Date): Promise<RenewResult>`
    - `recordUsage(jobId: bigint, attempt: number, callId: string, costMicro: bigint): Promise<'recorded' | 'duplicate'>`
    - `finishJob(jobId: bigint, attempt: number, outcome: FinishInput, now?: Date): Promise<FinishResult>`
    - `sweepJob(now?: Date): Promise<bigint | null>`
    - `checkInvariants(): Promise<InvariantViolation[]>` (runs `sql/invariants.sql`)
    - `close(): Promise<void>`
- Discriminated union return types:
  - `AdmitResult = { status: 'admitted'; jobId: bigint } | { status: 'member_cap' | 'org_cap' | 'insufficient_balance' }`
  - `RenewResult = { status: 'ok'; leaseUntil: Date } | { status: 'stale' }`
  - `FinishInput = { succeeded: true; result?: unknown } | { succeeded: false; failure: string }`
  - `FinishResult = { status: 'ok'; chargedMicro: bigint; absorbedMicro: bigint } | { status: 'stale' }`
  - `InvariantViolation = { invariant: string; detail: string }`
- Helper `applySchema(pool: Pool, sqlDir?: string)` loads `sql/schema.sql` and `sql/functions.sql`.
