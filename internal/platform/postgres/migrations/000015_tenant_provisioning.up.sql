BEGIN;

-- Existing tenants stay active. New rows must state their status, so no insert
-- can admit work before provisioning finishes.
ALTER TABLE tenants
    ADD COLUMN status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('provisioning', 'active', 'suspended')),
    ADD CONSTRAINT system_tenant_status CHECK (id <> 'system' OR status = 'active');
ALTER TABLE tenants ALTER COLUMN status DROP DEFAULT;

-- The engine-managed RabbitMQ user of a tenant. A tenant without a row uses
-- broker credentials that an operator manages by hand.
CREATE TABLE tenant_broker_accounts (
    tenant_id TEXT COLLATE "C" PRIMARY KEY REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    -- The user whose credentials were returned last.
    username TEXT COLLATE "C" UNIQUE,
    credentials_issued_at TIMESTAMPTZ,
    change_pending BOOLEAN NOT NULL DEFAULT false,
    -- The attempt that may write to the broker, until its lease ends.
    attempt_id TEXT COLLATE "C",
    attempt_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT broker_attempt CHECK (
        (attempt_id IS NULL) = (attempt_expires_at IS NULL)
        AND (attempt_id IS NULL OR change_pending)
    ),
    CONSTRAINT broker_credentials CHECK ((credentials_issued_at IS NULL) = (username IS NULL))
);

-- Users that an attempt may have created in RabbitMQ, recorded before the first
-- write. All but the account's current user await deletion.
CREATE TABLE tenant_broker_users (
    username TEXT COLLATE "C" PRIMARY KEY CHECK (octet_length(username) BETWEEN 1 AND 255),
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenant_broker_accounts(tenant_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX tenant_broker_users_tenant ON tenant_broker_users (tenant_id);

-- Idempotency records of tenant creation. They hold no credentials.
CREATE TABLE tenant_creations (
    idempotency_key TEXT COLLATE "C" PRIMARY KEY CHECK (idempotency_key ~ '^[!-~]{1,128}$'),
    fingerprint TEXT NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    tenant_id TEXT COLLATE "C" NOT NULL UNIQUE REFERENCES tenants(id),
    initial_key_id TEXT COLLATE "C" UNIQUE REFERENCES api_keys(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    CONSTRAINT tenant_creation_progress CHECK ((initial_key_id IS NULL) = (completed_at IS NULL))
);

COMMIT;
