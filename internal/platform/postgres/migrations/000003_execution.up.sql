BEGIN;

ALTER TABLE outbox
    ADD COLUMN reservation_id TEXT,
    ADD COLUMN reserved_until TIMESTAMPTZ,
    ADD CONSTRAINT outbox_reservation CHECK ((reservation_id IS NULL) = (reserved_until IS NULL)),
    ADD CONSTRAINT outbox_task_dispatch UNIQUE (task_id, id);

ALTER TABLE tasks
    ADD COLUMN result JSON,
    ADD COLUMN error_code TEXT;

CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    dispatch_id TEXT NOT NULL UNIQUE,
    worker_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    number INTEGER NOT NULL CHECK (number > 0),
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    started_at TIMESTAMPTZ NOT NULL,
    deadline_at TIMESTAMPTZ NOT NULL CHECK (deadline_at > started_at),
    finished_at TIMESTAMPTZ,
    error_code TEXT,
    completion_fingerprint TEXT,
    UNIQUE (task_id, number),
    UNIQUE (task_id, fencing_token),
    FOREIGN KEY (task_id, dispatch_id) REFERENCES outbox(task_id, id),
    CHECK (
        (status = 'running' AND finished_at IS NULL AND completion_fingerprint IS NULL AND error_code IS NULL)
        OR (status = 'succeeded' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL AND error_code IS NULL)
        OR (status = 'failed' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL AND error_code IS NOT NULL)
    )
);

COMMIT;
