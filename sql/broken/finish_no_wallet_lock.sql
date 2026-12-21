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
  WHERE w.member_id = v_job.member_id;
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
