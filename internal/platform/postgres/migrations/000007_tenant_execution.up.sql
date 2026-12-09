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

CREATE TABLE task_definitions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenants(id),
    name TEXT COLLATE "C" NOT NULL,
    latest_version BIGINT NOT NULL DEFAULT 0 CHECK (latest_version >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, name),
    UNIQUE (tenant_id, id),
    CONSTRAINT task_definition_name_format CHECK (
        length(name) BETWEEN 1 AND 128
        AND name ~ '^[A-Za-z0-9][A-Za-z0-9_.-]*$'
        AND name !~ '\.[vV][0-9]+$'
    )
);

CREATE TABLE task_definition_versions (
    id TEXT PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9_-]{1,100}$'),
    tenant_id TEXT COLLATE "C" NOT NULL,
    task_definition_id TEXT NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    input_schema JSON NOT NULL CHECK (json_typeof(input_schema) IN ('object', 'boolean')),
    output_schema JSON NOT NULL CHECK (json_typeof(output_schema) IN ('object', 'boolean')),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    attempt_timeout_ms BIGINT NOT NULL CHECK (attempt_timeout_ms > 0),
    retry_base_ms BIGINT NOT NULL CHECK (retry_base_ms > 0),
    retry_cap_ms BIGINT NOT NULL CHECK (retry_cap_ms >= retry_base_ms),
    content_hash TEXT NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    registration_key TEXT COLLATE "C" NOT NULL CHECK (registration_key ~ '^[!-~]{1,128}$'),
    registration_fingerprint TEXT NOT NULL CHECK (registration_fingerprint ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, registration_key),
    UNIQUE (tenant_id, task_definition_id, version),
    FOREIGN KEY (tenant_id, task_definition_id) REFERENCES task_definitions(tenant_id, id)
);

CREATE TABLE tasks (
    id TEXT COLLATE "C" PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    definition_owner_id TEXT COLLATE "C" NOT NULL,
    definition_version_id TEXT NOT NULL,
    submission_key TEXT COLLATE "C" NOT NULL CHECK (submission_key ~ '^[!-~]{1,128}$'),
    submission_fingerprint TEXT NOT NULL CHECK (submission_fingerprint ~ '^[0-9a-f]{64}$'),
    correlation_id TEXT NOT NULL,
    input JSON NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'retry_wait', 'succeeded', 'failed')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
    attempt_timeout_ms BIGINT NOT NULL CHECK (attempt_timeout_ms > 0),
    retry_base_ms BIGINT NOT NULL CHECK (retry_base_ms > 0),
    retry_cap_ms BIGINT NOT NULL CHECK (retry_cap_ms >= retry_base_ms),
    current_dispatch_id TEXT NOT NULL,
    next_eligible_at TIMESTAMPTZ,
    result JSON,
    error_code TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (tenant_id, submission_key),
    UNIQUE (tenant_id, id, definition_version_id),
    CONSTRAINT task_definition_owner CHECK (definition_owner_id IN (tenant_id, 'system')),
    FOREIGN KEY (definition_owner_id, definition_version_id) REFERENCES task_definition_versions(tenant_id, id),
    CHECK ((next_eligible_at IS NOT NULL) = (status = 'retry_wait')),
    CHECK (attempt_count <= max_attempts AND (status NOT IN ('queued', 'retry_wait') OR attempt_count < max_attempts)),
    CHECK ((result IS NOT NULL) = (status = 'succeeded')),
    CHECK ((error_code IS NOT NULL) = (status = 'failed'))
);

CREATE INDEX tasks_tenant_page ON tasks(tenant_id, id);
CREATE INDEX tasks_due_retry ON tasks(next_eligible_at, id) WHERE status = 'retry_wait';

CREATE TABLE outbox (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    task_id TEXT COLLATE "C" NOT NULL,
    definition_version_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    reservation_id TEXT,
    reserved_until TIMESTAMPTZ,
    claimed_at TIMESTAMPTZ,
    last_confirmed_at TIMESTAMPTZ,
    replay_count BIGINT NOT NULL DEFAULT 0 CHECK (replay_count >= 0),
    reconciliation_anchor TIMESTAMPTZ,
    UNIQUE (tenant_id, task_id, id),
    FOREIGN KEY (tenant_id, task_id, definition_version_id) REFERENCES tasks(tenant_id, id, definition_version_id),
    CHECK ((reservation_id IS NULL) = (reserved_until IS NULL)),
    CHECK (published_at IS NULL OR (last_confirmed_at IS NOT NULL AND reserved_until IS NULL)),
    CHECK ((reconciliation_anchor IS NULL) = (replay_count = 0))
);

CREATE INDEX outbox_unpublished ON outbox(created_at, id) WHERE published_at IS NULL;
CREATE INDEX outbox_due_reconciliation ON outbox(GREATEST(published_at, reconciliation_anchor), id)
    WHERE published_at IS NOT NULL AND claimed_at IS NULL;

-- Admission inserts a task before its first dispatch. Both must exist at commit.
ALTER TABLE tasks ADD CONSTRAINT task_current_dispatch FOREIGN KEY (tenant_id, id, current_dispatch_id)
    REFERENCES outbox(tenant_id, task_id, id) DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    task_id TEXT COLLATE "C" NOT NULL,
    dispatch_id TEXT NOT NULL UNIQUE,
    worker_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    number INTEGER NOT NULL CHECK (number > 0),
    fencing_token BIGINT NOT NULL CHECK (fencing_token = number),
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    deadline_at TIMESTAMPTZ NOT NULL CHECK (deadline_at > started_at),
    lease_expires_at TIMESTAMPTZ NOT NULL,
    last_heartbeat_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    error_code TEXT,
    completion_fingerprint TEXT,
    UNIQUE (tenant_id, task_id, number),
    FOREIGN KEY (tenant_id, task_id, dispatch_id) REFERENCES outbox(tenant_id, task_id, id),
    CHECK (lease_expires_at > started_at AND lease_expires_at <= deadline_at
        AND (last_heartbeat_at IS NULL OR (last_heartbeat_at >= started_at AND last_heartbeat_at < lease_expires_at))),
    CHECK (
        (status = 'running' AND finished_at IS NULL AND completion_fingerprint IS NULL AND error_code IS NULL)
        OR (status = 'succeeded' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL AND error_code IS NULL)
        OR (status = 'failed' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL AND error_code IS NOT NULL)
        OR (status = 'lease_expired' AND finished_at IS NOT NULL AND completion_fingerprint IS NULL
            AND error_code IS NOT DISTINCT FROM 'lease_expired')
        OR (status = 'timed_out' AND finished_at IS NOT NULL AND completion_fingerprint IS NULL
            AND error_code IS NOT DISTINCT FROM 'timed_out')
    )
);

CREATE INDEX attempts_due_recovery ON attempts(lease_expires_at, task_id) WHERE status = 'running';
CREATE UNIQUE INDEX attempts_one_running_per_task ON attempts(task_id) WHERE status = 'running';

COMMIT;
