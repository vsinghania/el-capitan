CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    submission_key TEXT NOT NULL UNIQUE,
    fingerprint TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT submission_key_length CHECK (length(submission_key) BETWEEN 1 AND 128),
    CONSTRAINT submission_fingerprint CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    CONSTRAINT job_status CHECK (status IN ('queued', 'running', 'retry_wait', 'succeeded', 'failed'))
);

CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs(id),
    type TEXT NOT NULL REFERENCES task_definitions(type),
    input JSONB NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    attempt_timeout_ms BIGINT NOT NULL,
    retry_base_ms BIGINT NOT NULL,
    retry_cap_ms BIGINT NOT NULL,
    CONSTRAINT task_status CHECK (status IN ('queued', 'running', 'retry_wait', 'succeeded', 'failed')),
    CONSTRAINT task_attempt_count CHECK (attempt_count >= 0),
    CONSTRAINT task_max_attempts CHECK (max_attempts BETWEEN 1 AND 100),
    CONSTRAINT task_attempt_timeout CHECK (attempt_timeout_ms > 0),
    CONSTRAINT task_retry_policy CHECK (retry_base_ms > 0 AND retry_cap_ms >= retry_base_ms)
);

-- These identifiers are sufficient to reconstruct a notification. Publication
-- leases and confirmed delivery bookkeeping are introduced with phase 3.
CREATE TABLE outbox (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    task_type TEXT NOT NULL REFERENCES task_definitions(type),
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_unpublished ON outbox(created_at, id) WHERE published_at IS NULL;
