DO $$
BEGIN
    RAISE EXCEPTION 'workflow schedule migration cannot be reversed without removing schedules and scheduled run provenance';
END
$$;
