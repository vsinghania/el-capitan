DO $$
BEGIN
    RAISE EXCEPTION 'task suspension migration cannot be reversed without removing potentially persisted task state';
END
$$;
