BEGIN;

-- Phase 1 compatibility: existing execution foreign keys follow the rename.
ALTER TABLE task_definitions RENAME TO legacy_task_definitions;

CREATE TABLE task_definitions (
    id TEXT PRIMARY KEY,
    name TEXT COLLATE "C" NOT NULL UNIQUE,
    latest_version BIGINT NOT NULL DEFAULT 0 CHECK (latest_version >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT task_definition_name_format CHECK (
        length(name) BETWEEN 1 AND 128
        AND name ~ '^[A-Za-z0-9][A-Za-z0-9_.-]*$'
        AND name !~ '\.[vV][0-9]+$'
    )
);

CREATE TABLE task_definition_versions (
    id TEXT PRIMARY KEY,
    task_definition_id TEXT NOT NULL REFERENCES task_definitions(id),
    version BIGINT NOT NULL CHECK (version > 0),
    input_schema JSON NOT NULL CHECK (json_typeof(input_schema) IN ('object', 'boolean')),
    output_schema JSON NOT NULL CHECK (json_typeof(output_schema) IN ('object', 'boolean')),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    attempt_timeout_ms BIGINT NOT NULL CHECK (attempt_timeout_ms > 0),
    retry_base_ms BIGINT NOT NULL CHECK (retry_base_ms > 0),
    retry_cap_ms BIGINT NOT NULL CHECK (retry_cap_ms >= retry_base_ms),
    content_hash TEXT NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    registration_key TEXT COLLATE "C" NOT NULL UNIQUE CHECK (registration_key ~ '^[!-~]{1,128}$'),
    registration_fingerprint TEXT NOT NULL CHECK (registration_fingerprint ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (task_definition_id, version)
);

COMMIT;
