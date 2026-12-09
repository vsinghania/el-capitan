DO $$ BEGIN
    RAISE EXCEPTION 'destructive downgrade is unsupported for the tenant execution baseline';
END $$;
