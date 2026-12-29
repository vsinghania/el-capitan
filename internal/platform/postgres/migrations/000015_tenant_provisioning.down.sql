DO $$
BEGIN
    RAISE EXCEPTION 'tenant provisioning migration cannot be reversed without removing tenant status, broker accounts and creation records';
END
$$;
