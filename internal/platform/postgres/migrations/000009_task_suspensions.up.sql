BEGIN;

ALTER TABLE task_definition_versions
    ADD COLUMN max_suspensions INTEGER NOT NULL DEFAULT 10 CHECK (max_suspensions BETWEEN 0 AND 100),
    ADD COLUMN checkpoint_schema JSON CHECK (json_typeof(checkpoint_schema) IN ('object','boolean')),
    ADD COLUMN suspension_request_schema JSON CHECK (json_typeof(suspension_request_schema) IN ('object','boolean')),
    ADD COLUMN resume_input_schema JSON CHECK (json_typeof(resume_input_schema) IN ('object','boolean'));

ALTER TABLE tasks
    DROP CONSTRAINT tasks_status_check,
    DROP CONSTRAINT tasks_check2,
    ADD COLUMN failure_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN suspension_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN max_suspensions INTEGER NOT NULL DEFAULT 10 CHECK (max_suspensions BETWEEN 0 AND 100),
    ADD COLUMN checkpoint_revision BIGINT NOT NULL DEFAULT 0 CHECK (checkpoint_revision >= 0),
    ADD COLUMN checkpoint_state JSON,
    ADD COLUMN checkpoint_operation_id TEXT,
    ADD COLUMN checkpoint_operation_fingerprint TEXT,
    ADD COLUMN checkpoint_attempt_id TEXT,
    ADD COLUMN checkpoint_updated_at TIMESTAMPTZ,
    ADD COLUMN active_suspension_id TEXT,
    ADD COLUMN pending_resume_suspension_id TEXT,
    ADD CONSTRAINT task_suspension_status CHECK (status IN ('queued','running','retry_wait','succeeded','failed','suspended')),
    ADD CONSTRAINT task_suspension_budget CHECK (suspension_count BETWEEN 0 AND max_suspensions),
    ADD CONSTRAINT task_failure_budget CHECK (failure_count BETWEEN 0 AND max_attempts AND failure_count <= attempt_count
        AND (status NOT IN ('queued','running','retry_wait','suspended') OR failure_count < max_attempts)),
    ADD CONSTRAINT task_active_suspension CHECK ((active_suspension_id IS NOT NULL) = (status = 'suspended')),
    ADD CONSTRAINT task_pending_resume CHECK (status <> 'suspended' OR pending_resume_suspension_id IS NULL),
    ADD CONSTRAINT task_checkpoint_metadata CHECK (
        (checkpoint_revision = 0 AND checkpoint_state IS NULL AND checkpoint_operation_id IS NULL
            AND checkpoint_operation_fingerprint IS NULL AND checkpoint_attempt_id IS NULL AND checkpoint_updated_at IS NULL)
        OR (checkpoint_revision > 0 AND checkpoint_state IS NOT NULL AND checkpoint_operation_id IS NOT NULL
            AND checkpoint_operation_fingerprint IS NOT NULL AND checkpoint_attempt_id IS NOT NULL AND checkpoint_updated_at IS NOT NULL)
    ),
    ADD UNIQUE (tenant_id, id);

-- Only failures eligible for execution retry consume the budget. Permanent
-- failures and successes never consume it, including during upgrade.
UPDATE tasks AS t SET failure_count = failure_counts.total
FROM (
    SELECT tenant_id, task_id, count(*)::integer AS total
    FROM attempts
    WHERE status IN ('lease_expired','timed_out') OR (status = 'failed' AND error_code = 'retryable_failure')
    GROUP BY tenant_id, task_id
) AS failure_counts
WHERE t.tenant_id = failure_counts.tenant_id AND t.id = failure_counts.task_id;

ALTER TABLE attempts
    DROP CONSTRAINT attempts_check3,
    ADD UNIQUE (tenant_id, task_id, id),
    ADD COLUMN suspension_operation_id TEXT,
    ADD COLUMN suspension_operation_fingerprint TEXT,
    ADD COLUMN suspension_outcome_id TEXT,
    ADD CONSTRAINT attempt_finalization_metadata CHECK (
        (status = 'running' AND finished_at IS NULL AND completion_fingerprint IS NULL AND error_code IS NULL
            AND suspension_operation_id IS NULL)
        OR (status = 'succeeded' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL
            AND error_code IS NULL AND suspension_operation_id IS NULL)
        OR (status = 'failed' AND finished_at IS NOT NULL AND error_code IS NOT NULL AND (
            (completion_fingerprint IS NOT NULL AND suspension_operation_id IS NULL) OR
            (completion_fingerprint IS NULL AND suspension_operation_id IS NOT NULL
                AND error_code IN ('invalid_suspension', 'suspension_budget_exhausted'))))
        OR (status IN ('timed_out','lease_expired') AND finished_at IS NOT NULL AND completion_fingerprint IS NULL
            AND error_code IS NOT DISTINCT FROM status AND suspension_operation_id IS NULL)
        OR (status = 'suspended' AND finished_at IS NOT NULL AND completion_fingerprint IS NULL AND error_code IS NULL
            AND suspension_operation_id IS NOT NULL)
    ),
    ADD CONSTRAINT attempt_suspension_metadata CHECK (
        (suspension_operation_id IS NULL) = (suspension_operation_fingerprint IS NULL)
        AND (suspension_outcome_id IS NOT NULL) = (status = 'suspended')
    );

CREATE UNIQUE INDEX attempt_suspension_operation
    ON attempts(tenant_id, task_id, suspension_operation_id) WHERE suspension_operation_id IS NOT NULL;

CREATE TABLE task_suspensions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    task_id TEXT COLLATE "C" NOT NULL,
    attempt_id TEXT NOT NULL,
    suspension_number INTEGER NOT NULL CHECK (suspension_number > 0),
    checkpoint_revision BIGINT NOT NULL CHECK (checkpoint_revision > 0),
    checkpoint_snapshot JSON NOT NULL,
    request JSON NOT NULL,
    resume_input_schema JSON CHECK (json_typeof(resume_input_schema) IN ('object','boolean')),
    suspended_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ CHECK (expires_at > suspended_at),
    status TEXT NOT NULL CHECK (status IN ('waiting','resumed','expired','terminated')),
    resume_input JSON,
    resumed_at TIMESTAMPTZ,
    resume_operation_key TEXT,
    resume_operation_fingerprint TEXT,
    resume_dispatch_id TEXT,
    resume_input_acknowledged_at TIMESTAMPTZ,
    terminated_at TIMESTAMPTZ,
    termination_reason TEXT,
    termination_operation_key TEXT,
    termination_operation_fingerprint TEXT,
    expired_at TIMESTAMPTZ,
    UNIQUE (tenant_id, task_id, id),
    UNIQUE (tenant_id, task_id, attempt_id, id),
    UNIQUE (tenant_id, task_id, suspension_number),
    UNIQUE (tenant_id, task_id, attempt_id),
    FOREIGN KEY (tenant_id, task_id) REFERENCES tasks(tenant_id, id),
    FOREIGN KEY (tenant_id, task_id, attempt_id) REFERENCES attempts(tenant_id, task_id, id),
    FOREIGN KEY (tenant_id, task_id, resume_dispatch_id) REFERENCES outbox(tenant_id, task_id, id),
    CHECK ((status = 'resumed') = (resume_input IS NOT NULL)
        AND (status = 'resumed') = (resumed_at IS NOT NULL)
        AND (status = 'resumed') = (resume_operation_key IS NOT NULL)
        AND (status = 'resumed') = (resume_operation_fingerprint IS NOT NULL)
        AND (status = 'resumed') = (resume_dispatch_id IS NOT NULL)),
    CHECK (resume_input_acknowledged_at IS NULL OR (status = 'resumed' AND resume_input_acknowledged_at >= resumed_at)),
    CHECK ((status = 'terminated') = (terminated_at IS NOT NULL)
        AND (status = 'terminated') = (termination_reason IS NOT NULL)
        AND (status = 'terminated') = (termination_operation_key IS NOT NULL)
        AND (status = 'terminated') = (termination_operation_fingerprint IS NOT NULL)),
    CHECK ((status = 'expired') = (expired_at IS NOT NULL))
);

CREATE UNIQUE INDEX task_suspension_one_waiting
    ON task_suspensions(tenant_id, task_id) WHERE status = 'waiting';
CREATE INDEX task_suspension_due ON task_suspensions(expires_at, id)
    WHERE status = 'waiting' AND expires_at IS NOT NULL;
CREATE INDEX tasks_tenant_status_page ON tasks(tenant_id, status, id);

ALTER TABLE tasks
    ADD FOREIGN KEY (tenant_id, id, checkpoint_attempt_id) REFERENCES attempts(tenant_id, task_id, id),
    ADD FOREIGN KEY (tenant_id, id, active_suspension_id) REFERENCES task_suspensions(tenant_id, task_id, id),
    ADD FOREIGN KEY (tenant_id, id, pending_resume_suspension_id) REFERENCES task_suspensions(tenant_id, task_id, id);

ALTER TABLE attempts ADD FOREIGN KEY (tenant_id, task_id, id, suspension_outcome_id)
    REFERENCES task_suspensions(tenant_id, task_id, attempt_id, id);

COMMIT;
