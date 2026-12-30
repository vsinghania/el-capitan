BEGIN;

ALTER TABLE tenant_broker_accounts DROP CONSTRAINT broker_password, DROP COLUMN current_password_ciphertext;
ALTER TABLE api_keys DROP COLUMN can_read_broker_credentials;

COMMIT;
