DO $$
BEGIN
    RAISE EXCEPTION 'workflow definition migration cannot be reversed without removing potentially persisted contracts';
END
$$;
