DO $$
BEGIN
    RAISE EXCEPTION 'workflow run migration cannot be reversed without removing potentially persisted workflow state';
END
$$;
