BEGIN;

CREATE TABLE tenant_broker_users (
    username TEXT COLLATE "C" PRIMARY KEY CHECK (octet_length(username) BETWEEN 1 AND 255),
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenant_broker_accounts(tenant_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX tenant_broker_users_tenant ON tenant_broker_users (tenant_id);

INSERT INTO tenant_broker_users (username, tenant_id)
SELECT current_username, tenant_id FROM tenant_broker_accounts WHERE current_username IS NOT NULL
UNION ALL
SELECT pending_username, tenant_id FROM tenant_broker_accounts WHERE pending_username IS NOT NULL;

ALTER TABLE tenant_broker_accounts DROP CONSTRAINT broker_candidate, DROP COLUMN pending_username;
ALTER TABLE tenant_broker_accounts RENAME COLUMN current_username TO username;

COMMIT;
