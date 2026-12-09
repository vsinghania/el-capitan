DO $$
BEGIN
    RAISE EXCEPTION 'workflow orchestration migration cannot be reversed while preserving Phase 5 state';
END
$$;
