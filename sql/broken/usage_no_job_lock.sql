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
  WHERE j.id = p_job_id;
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
