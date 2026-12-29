BEGIN;

-- Existing tenants stay active. New rows must state their status, so no insert
-- can admit work before provisioning finishes.
ALTER TABLE tenants
    ADD COLUMN status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('provisioning', 'active', 'suspended')),
    ADD CONSTRAINT system_tenant_status CHECK (id <> 'system' OR status = 'active');
ALTER TABLE tenants ALTER COLUMN status DROP DEFAULT;

-- One engine-managed RabbitMQ user per tenant. A tenant without a row uses
-- broker credentials that an operator manages by hand.
CREATE TABLE tenant_broker_accounts (
    tenant_id TEXT COLLATE "C" PRIMARY KEY REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    username TEXT COLLATE "C" NOT NULL UNIQUE CHECK (username ~ '^wfe-tenant-[A-Za-z0-9_-]{1,128}$'),
    -- Set after the broker reported the username as unused and before the first
    -- write to it, so a retry can tell its own user from an unrelated one.
    claimed_at TIMESTAMPTZ,
    credentials_issued_at TIMESTAMPTZ,
    -- Encrypted password of an unfinished change. Never set once it completes.
    pending_password BYTEA CHECK (octet_length(pending_password) BETWEEN 1 AND 1024),
    -- The attempt that may write to the broker, until its lease ends.
    attempt_id TEXT COLLATE "C",
    attempt_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT broker_attempt CHECK (
        (attempt_id IS NULL) = (attempt_expires_at IS NULL)
        AND (attempt_id IS NULL OR pending_password IS NOT NULL)
    ),
    CONSTRAINT broker_credentials CHECK (credentials_issued_at IS NULL OR claimed_at IS NOT NULL)
);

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
