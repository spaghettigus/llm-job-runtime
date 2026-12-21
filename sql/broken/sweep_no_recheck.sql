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
  LIMIT 1;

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
