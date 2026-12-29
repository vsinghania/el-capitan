BEGIN;

-- One attempt at a time changes a tenant's broker user, so an account needs only
-- its issued user and the user of the last attempt that did not finish.
ALTER TABLE tenant_broker_accounts RENAME COLUMN username TO current_username;
ALTER TABLE tenant_broker_accounts
    -- Recorded before the first write to RabbitMQ and cleared after the user was
    -- issued or deleted.
    ADD COLUMN pending_username TEXT COLLATE "C" UNIQUE CHECK (octet_length(pending_username) BETWEEN 1 AND 255);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM tenant_broker_users u
        JOIN tenant_broker_accounts a ON a.tenant_id = u.tenant_id
        WHERE u.username IS DISTINCT FROM a.current_username
        GROUP BY u.tenant_id
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'a tenant has more than one unfinished broker user';
    END IF;
END
$$;

UPDATE tenant_broker_accounts a
SET pending_username = u.username
FROM tenant_broker_users u
WHERE u.tenant_id = a.tenant_id
  AND u.username IS DISTINCT FROM a.current_username;

ALTER TABLE tenant_broker_accounts
    ADD CONSTRAINT broker_candidate CHECK (
        pending_username IS NULL OR (change_pending AND pending_username IS DISTINCT FROM current_username)
    );

DROP TABLE tenant_broker_users;

COMMIT;
