DO $$
BEGIN
    RAISE EXCEPTION 'migration 4 is irreversible: Phase 3 cannot preserve lifecycle state';
END $$;
