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
    WHERE o.id = v_org_id;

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
