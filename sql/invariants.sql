-- Canonical invariant check for llm-job-runtime.
-- Returns 0 rows when every invariant holds. Any returned row names a violated
-- invariant and the offending row(s).

WITH violations(invariant, detail) AS (
  -- 1a. Per-member concurrency cap
  SELECT
    'member_cap_exceeded',
    format('member=%s active=%s max_running=%s', m.id, count(j.id), m.max_running)
  FROM member m
  JOIN job j ON j.member_id = m.id AND j.state IN ('queued', 'running')
  GROUP BY m.id, m.max_running
  HAVING count(j.id) > m.max_running

  UNION ALL

  -- 1b. Per-org concurrency cap
  SELECT
    'org_cap_exceeded',
    format('org=%s active=%s max_running=%s', o.id, count(j.id), o.max_running)
  FROM org o
  JOIN job j ON j.org_id = o.id AND j.state IN ('queued', 'running')
  GROUP BY o.id, o.max_running
  HAVING count(j.id) > o.max_running

  UNION ALL

  -- 2a. Wallet balance and hold bounds
  SELECT
    'wallet_bounds_violated',
    format('member=%s balance=%s held=%s', w.member_id, w.balance_micro, w.held_micro)
  FROM wallet w
  WHERE w.balance_micro < 0 OR w.held_micro < 0 OR w.held_micro > w.balance_micro

  UNION ALL

  -- 2b. Wallet balance equals sum of ledger entries
  SELECT
    'wallet_balance_ledger_mismatch',
    format('member=%s wallet=%s ledger=%s', w.member_id, w.balance_micro, COALESCE(l.total, 0))
  FROM wallet w
  LEFT JOIN (
    SELECT member_id, SUM(amount_micro) AS total
    FROM ledger_entry
    GROUP BY member_id
  ) l ON l.member_id = w.member_id
  WHERE w.balance_micro <> COALESCE(l.total, 0)

  UNION ALL

  -- 2c. Wallet held equals sum of holds on active jobs
  SELECT
    'wallet_held_jobs_mismatch',
    format('member=%s wallet_held=%s active_holds=%s', w.member_id, w.held_micro, COALESCE(a.total, 0))
  FROM wallet w
  LEFT JOIN (
    SELECT member_id, SUM(hold_micro) AS total
    FROM job
    WHERE state IN ('queued', 'running')
    GROUP BY member_id
  ) a ON a.member_id = w.member_id
  WHERE w.held_micro <> COALESCE(a.total, 0)

  UNION ALL

  -- 3a. Every usage row of a terminal job is settled (charged_micro IS NOT NULL)
  SELECT
    'usage_unsettled_on_terminal_job',
    format('usage_id=%s job_id=%s state=%s', u.id, j.id, j.state)
  FROM usage u
  JOIN job j ON j.id = u.job_id
  WHERE j.state IN ('succeeded', 'failed') AND u.charged_micro IS NULL

  UNION ALL

  -- 3b. Every usage row of a non-terminal job is unsettled (charged_micro IS NULL)
  SELECT
    'usage_settled_on_active_job',
    format('usage_id=%s job_id=%s state=%s', u.id, j.id, j.state)
  FROM usage u
  JOIN job j ON j.id = u.job_id
  WHERE j.state IN ('queued', 'running') AND u.charged_micro IS NOT NULL

  UNION ALL

  -- 4a. Failed jobs charge nothing
  SELECT
    'usage_charged_on_failed_job',
    format('usage_id=%s job_id=%s charged=%s', u.id, j.id, u.charged_micro)
  FROM usage u
  JOIN job j ON j.id = u.job_id
  WHERE j.state = 'failed' AND COALESCE(u.charged_micro, 0) <> 0

  UNION ALL

  -- 4b. Non-winning attempts on succeeded jobs charge nothing
  SELECT
    'usage_charged_on_non_winning_attempt',
    format(
      'usage_id=%s job_id=%s usage_attempt=%s job_attempt=%s charged=%s',
      u.id, j.id, u.attempt, j.attempt, u.charged_micro
    )
  FROM usage u
  JOIN job j ON j.id = u.job_id
  WHERE j.state = 'succeeded'
    AND u.attempt <> j.attempt
    AND COALESCE(u.charged_micro, 0) <> 0

  UNION ALL

  -- 4c. Charge ledger entries exist only for succeeded jobs
  SELECT
    'charge_entry_on_non_succeeded_job',
    format('ledger_id=%s job_id=%s state=%s amount=%s', l.id, j.id, j.state, l.amount_micro)
  FROM ledger_entry l
  JOIN job j ON j.id = l.job_id
  WHERE l.kind = 'charge' AND j.state <> 'succeeded'

  UNION ALL

  -- 4d. Sum of charged usage matches the charge ledger entry for every terminal job
  SELECT
    'usage_charge_ledger_mismatch',
    format(
      'job_id=%s usage_charged=%s ledger_charged=%s',
      j.id, COALESCE(u.total_charged, 0), COALESCE(-l.total_ledger, 0)
    )
  FROM job j
  LEFT JOIN (
    SELECT job_id, SUM(charged_micro) AS total_charged
    FROM usage
    GROUP BY job_id
  ) u ON u.job_id = j.id
  LEFT JOIN (
    SELECT job_id, SUM(amount_micro) AS total_ledger
    FROM ledger_entry
    WHERE kind = 'charge'
    GROUP BY job_id
  ) l ON l.job_id = j.id
  WHERE j.state IN ('succeeded', 'failed')
    AND COALESCE(u.total_charged, 0) <> COALESCE(-l.total_ledger, 0)

  UNION ALL

  -- 4e. Allocation across the winning attempt's calls is in creation (id) order
  SELECT
    'usage_allocation_out_of_order',
    format(
      'job_id=%s u1=%s(%s/%s) u2=%s(%s/%s)',
      j.id, u1.id, u1.charged_micro, u1.cost_micro, u2.id, u2.charged_micro, u2.cost_micro
    )
  FROM job j
  JOIN usage u1 ON u1.job_id = j.id AND u1.attempt = j.attempt
  JOIN usage u2 ON u2.job_id = j.id AND u2.attempt = j.attempt AND u2.id > u1.id
  WHERE j.state = 'succeeded'
    AND u1.charged_micro < u1.cost_micro
    AND u2.charged_micro > 0

  UNION ALL

  -- 5. Job state machine consistency
  SELECT
    'job_state_consistency',
    format(
      'job_id=%s state=%s attempt=%s max=%s lease=%s finished=%s',
      j.id, j.state, j.attempt, j.max_attempts, j.lease_until, j.finished_at
    )
  FROM job j
  WHERE (j.state = 'queued' AND (j.attempt <> 0 OR j.lease_until IS NOT NULL OR j.finished_at IS NOT NULL))
     OR (j.state = 'running' AND (j.attempt < 1 OR j.lease_until IS NULL OR j.finished_at IS NOT NULL))
     OR (j.state = 'succeeded' AND (j.attempt < 1 OR j.finished_at IS NULL OR j.failure IS NOT NULL))
     OR (j.state = 'failed' AND (j.attempt < 1 OR j.finished_at IS NULL OR j.result IS NOT NULL))
     OR j.attempt > j.max_attempts
     OR j.max_attempts < 1

  UNION ALL

  -- 6. Usage attempt cannot exceed job attempt
  SELECT
    'usage_attempt_exceeds_job',
    format('usage_id=%s job_id=%s usage_attempt=%s job_attempt=%s', u.id, j.id, u.attempt, j.attempt)
  FROM usage u
  JOIN job j ON j.id = u.job_id
  WHERE u.attempt > j.attempt

  UNION ALL

  -- 7. Charge ledger entry member matches job member
  SELECT
    'charge_entry_member_mismatch',
    format('ledger_id=%s job_id=%s ledger_member=%s job_member=%s', l.id, j.id, l.member_id, j.member_id)
  FROM ledger_entry l
  JOIN job j ON j.id = l.job_id
  WHERE l.kind = 'charge' AND l.member_id <> j.member_id

  UNION ALL

  -- 8. Every member has a wallet and job org matches member org
  SELECT
    'member_missing_wallet',
    format('member=%s', m.id)
  FROM member m
  LEFT JOIN wallet w ON w.member_id = m.id
  WHERE w.member_id IS NULL

  UNION ALL

  SELECT
    'job_org_mismatch',
    format('job_id=%s job_org=%s member_org=%s', j.id, j.org_id, m.org_id)
  FROM job j
  JOIN member m ON m.id = j.member_id
  WHERE j.org_id IS DISTINCT FROM m.org_id
)
SELECT invariant, detail
FROM violations
ORDER BY invariant, detail;
