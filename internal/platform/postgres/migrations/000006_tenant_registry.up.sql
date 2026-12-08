BEGIN;

CREATE TABLE tenants (
    id TEXT COLLATE "C" PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9_-]{1,128}$'),
    name TEXT COLLATE "C" NOT NULL UNIQUE CHECK (name ~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK ((id = 'system') = (name = 'system')),
    CHECK ((id = 'phase1a') = (name = 'phase1a'))
);

INSERT INTO tenants (id, name) VALUES ('system', 'system'), ('phase1a', 'phase1a');

CREATE TABLE api_keys (
    id TEXT COLLATE "C" PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 128),
    secret_hash BYTEA NOT NULL CHECK (octet_length(secret_hash) = 32),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ
);

CREATE INDEX api_keys_tenant_id_id_idx ON api_keys (tenant_id, id);

CREATE TABLE operator_api_keys (
    id TEXT COLLATE "C" PRIMARY KEY,
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 128),
    secret_hash BYTEA NOT NULL CHECK (octet_length(secret_hash) = 32),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ
);

ALTER TABLE task_definitions ADD COLUMN tenant_id TEXT COLLATE "C";
ALTER TABLE task_definition_versions ADD COLUMN tenant_id TEXT COLLATE "C";

UPDATE task_definitions SET tenant_id = 'phase1a';
UPDATE task_definition_versions SET tenant_id = 'phase1a';

ALTER TABLE task_definitions
    ALTER COLUMN tenant_id SET NOT NULL,
    DROP CONSTRAINT task_definitions_name_key,
    ADD FOREIGN KEY (tenant_id) REFERENCES tenants(id),
    ADD UNIQUE (tenant_id, name),
    ADD UNIQUE (tenant_id, id);

ALTER TABLE task_definition_versions
    ALTER COLUMN tenant_id SET NOT NULL,
    DROP CONSTRAINT task_definition_versions_task_definition_id_fkey,
    DROP CONSTRAINT task_definition_versions_task_definition_id_version_key,
    DROP CONSTRAINT task_definition_versions_registration_key_key,
    ADD UNIQUE (tenant_id, registration_key),
    ADD UNIQUE (tenant_id, task_definition_id, version),
    ADD FOREIGN KEY (tenant_id, task_definition_id) REFERENCES task_definitions(tenant_id, id);

COMMIT;
