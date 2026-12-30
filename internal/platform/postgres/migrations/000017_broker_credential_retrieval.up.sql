BEGIN;

-- Existing keys gain no right.
ALTER TABLE api_keys
    ADD COLUMN can_read_broker_credentials BOOLEAN NOT NULL DEFAULT false;

-- The password of current_username, encrypted by the engine and bound to the
-- tenant and username. NULL for a user that was issued before this migration,
-- until its next rotation.
ALTER TABLE tenant_broker_accounts
    ADD COLUMN current_password_ciphertext BYTEA,
    ADD CONSTRAINT broker_password CHECK (current_password_ciphertext IS NULL OR current_username IS NOT NULL);

COMMIT;
