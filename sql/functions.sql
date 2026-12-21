-- Transaction functions for llm-job-runtime. Every function is one transaction and assumes
-- READ COMMITTED. Global lock order, the same in every function:
--   1. member advisory lock  2. org row (FOR NO KEY UPDATE)  3. job row  4. wallet row (FOR UPDATE)
-- Safe to re-run: every function is CREATE OR REPLACE.

-- grant_credit: adds credit to a member's wallet and appends a 'grant' ledger entry.
CREATE OR REPLACE FUNCTION grant_credit(p_member_id text, p_amount_micro bigint)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
  v_balance bigint;
BEGIN
  IF p_amount_micro IS NULL OR p_amount_micro <= 0 THEN
    RAISE EXCEPTION 'grant_credit: amount must be positive, got %', p_amount_micro;
  END IF;

  PERFORM 1 FROM wallet w WHERE w.member_id = p_member_id FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'grant_credit: no wallet for member %', p_member_id;
  END IF;

  UPDATE wallet w
  SET balance_micro = w.balance_micro + p_amount_micro
  WHERE w.member_id = p_member_id
  RETURNING w.balance_micro INTO v_balance;

  INSERT INTO ledger_entry (member_id, job_id, kind, amount_micro)
  VALUES (p_member_id, NULL, 'grant', p_amount_micro);

  RETURN v_balance;
END;
$$;

-- admit_job: admits a queued job unless a cap or the balance refuses it. A refusal is a returned
-- value and changes nothing.
CREATE OR REPLACE FUNCTION admit_job(
  p_member_id text,
  p_hold_micro bigint,
  p_max_attempts integer DEFAULT 3
)
RETURNS TABLE (status text, job_id bigint)
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
  v_org_id text;
  v_member_max integer;
  v_org_max integer;
  v_count bigint;
  v_balance bigint;
  v_held bigint;
  v_job_id bigint;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'admit_job requires READ COMMITTED, got %', current_setting('transaction_isolation');
  END IF;
  IF p_hold_micro IS NULL OR p_hold_micro < 0 THEN
    RAISE EXCEPTION 'admit_job: hold must be >= 0, got %', p_hold_micro;
  END IF;
  IF p_max_attempts IS NULL OR p_max_attempts < 1 THEN
    RAISE EXCEPTION 'admit_job: max_attempts must be >= 1, got %', p_max_attempts;
  END IF;

  PERFORM pg_advisory_xact_lock(hashtextextended(p_member_id, 0));

  SELECT m.org_id, m.max_running INTO v_org_id, v_member_max
  FROM member m
  WHERE m.id = p_member_id;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'admit_job: unknown member %', p_member_id;
  END IF;

  SELECT count(*) INTO v_count
  FROM job j
  WHERE j.member_id = p_member_id AND j.state IN ('queued', 'running');
  IF v_count >= v_member_max THEN
    RETURN QUERY SELECT 'member_cap'::text, NULL::bigint;
    RETURN;
  END IF;

  IF v_org_id IS NOT NULL THEN
    SELECT o.max_running INTO v_org_max
    FROM org o
    WHERE o.id = v_org_id
    FOR NO KEY UPDATE;

    SELECT count(*) INTO v_count
    FROM job j
    WHERE j.org_id = v_org_id AND j.state IN ('queued', 'running');
    IF v_count >= v_org_max THEN
      RETURN QUERY SELECT 'org_cap'::text, NULL::bigint;
      RETURN;
    END IF;
  END IF;

  SELECT w.balance_micro, w.held_micro INTO v_balance, v_held
  FROM wallet w
  WHERE w.member_id = p_member_id
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'admit_job: no wallet for member %', p_member_id;
  END IF;

  IF v_balance - v_held < p_hold_micro THEN
    RETURN QUERY SELECT 'insufficient_balance'::text, NULL::bigint;
    RETURN;
  END IF;

  UPDATE wallet w
  SET held_micro = w.held_micro + p_hold_micro
  WHERE w.member_id = p_member_id;

  INSERT INTO job (member_id, org_id, state, hold_micro, attempt, max_attempts)
  VALUES (p_member_id, v_org_id, 'queued', p_hold_micro, 0, p_max_attempts)
  RETURNING id INTO v_job_id;

  RETURN QUERY SELECT 'admitted'::text, v_job_id;
END;
$$;

-- claim_job: claims the oldest queued job, or running job whose lease expired, that still has
-- attempts left. The new attempt number is the fencing token for every later write.
CREATE OR REPLACE FUNCTION claim_job(p_lease interval, p_now timestamptz DEFAULT now())
RETURNS TABLE (
  job_id bigint,
  member_id text,
  org_id text,
  hold_micro bigint,
  attempt integer,
  max_attempts integer,
  lease_until timestamptz
)
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
  v_id bigint;
  v_job job%ROWTYPE;
BEGIN
  IF p_lease IS NULL OR p_lease <= interval '0' THEN
    RAISE EXCEPTION 'claim_job: lease must be positive, got %', p_lease;
  END IF;
  IF p_now IS NULL THEN
    RAISE EXCEPTION 'claim_job: now must not be null';
  END IF;

  SELECT j.id INTO v_id
  FROM job j
  WHERE j.attempt < j.max_attempts
    AND (j.state = 'queued' OR (j.state = 'running' AND j.lease_until <= p_now))
  ORDER BY j.created_at ASC, j.id ASC
  LIMIT 1
  FOR UPDATE SKIP LOCKED;

  IF NOT FOUND THEN
    RETURN;
  END IF;

  UPDATE job j
  SET state = 'running',
      attempt = j.attempt + 1,
      lease_until = p_now + p_lease,
      updated_at = p_now
  WHERE j.id = v_id
  RETURNING j.* INTO v_job;

  RETURN QUERY SELECT
    v_job.id, v_job.member_id, v_job.org_id, v_job.hold_micro,
    v_job.attempt, v_job.max_attempts, v_job.lease_until;
END;
$$;

-- renew_lease: extends the lease when the attempt is current and the job is running.
CREATE OR REPLACE FUNCTION renew_lease(
  p_job_id bigint,
  p_attempt integer,
  p_lease interval,
  p_now timestamptz DEFAULT now()
)
RETURNS TABLE (status text, lease_until timestamptz)
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
  v_state text;
  v_attempt integer;
  v_lease_until timestamptz;
BEGIN
  IF p_lease IS NULL OR p_lease <= interval '0' THEN
    RAISE EXCEPTION 'renew_lease: lease must be positive, got %', p_lease;
  END IF;
  IF p_now IS NULL THEN
    RAISE EXCEPTION 'renew_lease: now must not be null';
  END IF;

  SELECT j.state, j.attempt INTO v_state, v_attempt
  FROM job j
  WHERE j.id = p_job_id
  FOR UPDATE;

  IF NOT FOUND OR v_state <> 'running' OR v_attempt IS DISTINCT FROM p_attempt THEN
    RETURN QUERY SELECT 'stale'::text, NULL::timestamptz;
    RETURN;
  END IF;

  UPDATE job j
  SET lease_until = p_now + p_lease,
      updated_at = p_now
  WHERE j.id = p_job_id
  RETURNING j.lease_until INTO v_lease_until;

  RETURN QUERY SELECT 'ok'::text, v_lease_until;
END;
$$;

-- record_usage: records one model call's cost. Usage is recorded even for a stale attempt,
-- because the money was spent. A repeated call_id with identical fields is a no-op; a conflicting one raises.
CREATE OR REPLACE FUNCTION record_usage(
  p_job_id bigint,
  p_attempt integer,
  p_call_id text,
  p_cost_micro bigint
)
RETURNS text
LANGUAGE plpgsql
AS $$
DECLARE
  v_state text;
  v_attempt integer;
  v_charged bigint;
  v_rows integer;
  v_existing_job_id bigint;
  v_existing_attempt integer;
  v_existing_cost bigint;
BEGIN
  IF p_cost_micro IS NULL OR p_cost_micro < 0 THEN
    RAISE EXCEPTION 'record_usage: cost must be >= 0, got %', p_cost_micro;
  END IF;
  IF p_attempt IS NULL OR p_attempt < 1 THEN
    RAISE EXCEPTION 'record_usage: attempt must be >= 1, got %', p_attempt;
  END IF;
  IF p_call_id IS NULL OR p_call_id = '' THEN
    RAISE EXCEPTION 'record_usage: call_id must not be empty';
  END IF;

  SELECT j.state, j.attempt INTO v_state, v_attempt
  FROM job j
  WHERE j.id = p_job_id
  FOR SHARE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'record_usage: unknown job %', p_job_id;
  END IF;
  IF p_attempt > v_attempt THEN
    RAISE EXCEPTION 'record_usage: attempt % is ahead of job attempt %', p_attempt, v_attempt;
  END IF;

  IF v_state IN ('succeeded', 'failed') THEN
    v_charged := 0;
  ELSE
    v_charged := NULL;
  END IF;

  INSERT INTO usage (call_id, job_id, attempt, cost_micro, charged_micro)
  VALUES (p_call_id, p_job_id, p_attempt, p_cost_micro, v_charged)
  ON CONFLICT (call_id) DO NOTHING;
  GET DIAGNOSTICS v_rows = ROW_COUNT;

  IF v_rows = 1 THEN
    RETURN 'recorded';
  END IF;

  SELECT u.job_id, u.attempt, u.cost_micro
  INTO v_existing_job_id, v_existing_attempt, v_existing_cost
  FROM usage u
  WHERE u.call_id = p_call_id;

  IF v_existing_job_id IS DISTINCT FROM p_job_id
     OR v_existing_attempt IS DISTINCT FROM p_attempt
     OR v_existing_cost IS DISTINCT FROM p_cost_micro THEN
    RAISE EXCEPTION
      'record_usage: call_id % already recorded with different (job_id=%, attempt=%, cost_micro=%)',
      p_call_id, v_existing_job_id, v_existing_attempt, v_existing_cost;
  END IF;

  RETURN 'duplicate';
END;
$$;

-- finish_job: ends a running job exactly once. The winning attempt pays, up to the free balance
-- plus the job's own hold; everything else is absorbed.
CREATE OR REPLACE FUNCTION finish_job(
  p_job_id bigint,
  p_attempt integer,
  p_succeeded boolean,
  p_result jsonb DEFAULT NULL,
  p_failure text DEFAULT NULL,
  p_now timestamptz DEFAULT now()
)
RETURNS TABLE (status text, charged_micro bigint, absorbed_micro bigint)
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
  v_job job%ROWTYPE;
  v_member_id text;
  v_balance bigint;
  v_held bigint;
  v_total_cost numeric;
  v_owed numeric;
  v_available bigint;
  v_charge bigint;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'finish_job requires READ COMMITTED, got %', current_setting('transaction_isolation');
  END IF;
  IF p_succeeded IS NULL THEN
    RAISE EXCEPTION 'finish_job: succeeded must not be null';
  END IF;
  IF p_now IS NULL THEN
    RAISE EXCEPTION 'finish_job: now must not be null';
  END IF;

  SELECT j.* INTO v_job
  FROM job j
  WHERE j.id = p_job_id
  FOR UPDATE;

  IF NOT FOUND OR v_job.state <> 'running' OR v_job.attempt IS DISTINCT FROM p_attempt THEN
    RETURN QUERY SELECT 'stale'::text, 0::bigint, 0::bigint;
    RETURN;
  END IF;

  SELECT w.member_id, w.balance_micro, w.held_micro INTO v_member_id, v_balance, v_held
  FROM wallet w
  WHERE w.member_id = v_job.member_id
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'finish_job: no wallet for member %', v_job.member_id;
  END IF;

  SELECT COALESCE(sum(u.cost_micro), 0) INTO v_total_cost
  FROM usage u
  WHERE u.job_id = p_job_id;

  IF p_succeeded THEN
    SELECT COALESCE(sum(u.cost_micro), 0) INTO v_owed
    FROM usage u
    WHERE u.job_id = p_job_id AND u.attempt = p_attempt;
  ELSE
    v_owed := 0;
  END IF;

  v_available := (v_balance - v_held) + v_job.hold_micro;
  v_charge := LEAST(v_owed, v_available)::bigint;

  UPDATE wallet w
  SET held_micro = w.held_micro - v_job.hold_micro,
      balance_micro = w.balance_micro - v_charge
  WHERE w.member_id = v_member_id;

  IF v_charge > 0 THEN
    INSERT INTO ledger_entry (member_id, job_id, kind, amount_micro)
    VALUES (v_member_id, p_job_id, 'charge', -v_charge);
  END IF;

  IF p_succeeded THEN
    UPDATE usage u
    SET charged_micro = a.amount
    FROM (
      SELECT
        x.id,
        LEAST(
          x.cost_micro,
          GREATEST(
            v_charge - COALESCE(
              sum(x.cost_micro) OVER (
                ORDER BY x.id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
              ),
              0
            ),
            0
          )
        )::bigint AS amount
      FROM usage x
      WHERE x.job_id = p_job_id AND x.attempt = p_attempt
    ) a
    WHERE u.id = a.id;

    UPDATE usage u
    SET charged_micro = 0
    WHERE u.job_id = p_job_id AND u.attempt <> p_attempt;

    UPDATE job j
    SET state = 'succeeded',
        result = p_result,
        failure = NULL,
        finished_at = p_now,
        updated_at = p_now
    WHERE j.id = p_job_id;
  ELSE
    UPDATE usage u
    SET charged_micro = 0
    WHERE u.job_id = p_job_id;

    UPDATE job j
    SET state = 'failed',
        result = NULL,
        failure = COALESCE(p_failure, 'failed'),
        finished_at = p_now,
        updated_at = p_now
    WHERE j.id = p_job_id;
  END IF;

  RETURN QUERY SELECT 'ok'::text, v_charge, (v_total_cost - v_charge)::bigint;
END;
$$;

-- sweep_job: fails at most one expired job that is out of attempts, releasing its hold and
-- settling its usage to 0.
CREATE OR REPLACE FUNCTION sweep_job(p_now timestamptz DEFAULT now())
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
  v_job job%ROWTYPE;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'sweep_job requires READ COMMITTED, got %', current_setting('transaction_isolation');
  END IF;
  IF p_now IS NULL THEN
    RAISE EXCEPTION 'sweep_job: now must not be null';
  END IF;

  SELECT j.* INTO v_job
  FROM job j
  WHERE j.state = 'running' AND j.attempt >= j.max_attempts AND j.lease_until <= p_now
  ORDER BY j.lease_until ASC, j.id ASC
  LIMIT 1
  FOR UPDATE SKIP LOCKED;

  IF NOT FOUND THEN
    RETURN NULL;
  END IF;

  UPDATE job j
  SET state = 'failed',
      failure = 'lease_expired',
      finished_at = p_now,
      updated_at = p_now
  WHERE j.id = v_job.id;

  PERFORM 1 FROM wallet w WHERE w.member_id = v_job.member_id FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'sweep_job: no wallet for member %', v_job.member_id;
  END IF;

  UPDATE wallet w
  SET held_micro = w.held_micro - v_job.hold_micro
  WHERE w.member_id = v_job.member_id;

  UPDATE usage u
  SET charged_micro = 0
  WHERE u.job_id = v_job.id AND u.charged_micro IS NULL;

  RETURN v_job.id;
END;
$$;
