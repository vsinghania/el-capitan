BEGIN;

ALTER TABLE tasks
    ADD COLUMN current_dispatch_id TEXT,
    ADD COLUMN next_eligible_at TIMESTAMPTZ;

ALTER TABLE attempts
    ADD COLUMN lease_expires_at TIMESTAMPTZ,
    ADD COLUMN last_heartbeat_at TIMESTAMPTZ;

ALTER TABLE outbox
    ADD COLUMN claimed_at TIMESTAMPTZ,
    ADD COLUMN last_confirmed_at TIMESTAMPTZ,
    ADD COLUMN replay_count BIGINT NOT NULL DEFAULT 0 CHECK (replay_count >= 0),
    ADD COLUMN reconciliation_anchor TIMESTAMPTZ;

-- Phase 3 created exactly one outbox row per task and at most one attempt.
-- A scalar subquery rejects ambiguous generations, and NOT NULL rejects missing ones.
UPDATE tasks SET current_dispatch_id = (SELECT id FROM outbox WHERE outbox.task_id = tasks.id);
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM tasks AS t
        JOIN jobs AS j ON j.id = t.job_id
        JOIN outbox AS o ON o.id = t.current_dispatch_id
        LEFT JOIN attempts AS a ON a.dispatch_id = o.id
        WHERE t.status <> j.status OR t.type <> o.task_type OR t.status = 'retry_wait'
           OR (t.status = 'queued' AND (a.id IS NOT NULL OR t.attempt_count <> 0))
           OR (t.status <> 'queued' AND (a.id IS NULL OR a.status <> t.status
               OR a.number <> t.attempt_count OR a.fencing_token <> t.attempt_count))
    ) OR EXISTS (SELECT 1 FROM jobs j WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.job_id = j.id)) THEN
        RAISE EXCEPTION 'inconsistent Phase 3 execution state';
    END IF;
END $$;

UPDATE attempts SET lease_expires_at = deadline_at;
UPDATE outbox SET claimed_at = attempts.started_at FROM attempts WHERE attempts.dispatch_id = outbox.id;
UPDATE outbox SET last_confirmed_at = published_at WHERE published_at IS NOT NULL;

-- Admission inserts the task before its outbox row. Both must exist at commit.
ALTER TABLE tasks
    ALTER COLUMN current_dispatch_id SET NOT NULL,
    ADD CONSTRAINT task_current_dispatch FOREIGN KEY (id, current_dispatch_id)
        REFERENCES outbox(task_id, id) DEFERRABLE INITIALLY DEFERRED,
    ADD CONSTRAINT task_retry_eligibility CHECK ((next_eligible_at IS NOT NULL) = (status = 'retry_wait')),
    ADD CONSTRAINT task_dispatch_type UNIQUE (id, type),
    ADD CONSTRAINT task_attempt_budget CHECK (attempt_count <= max_attempts
        AND (status NOT IN ('queued', 'retry_wait') OR attempt_count < max_attempts));

ALTER TABLE outbox
    DROP CONSTRAINT outbox_task_id_fkey,
    ADD CONSTRAINT outbox_task_type FOREIGN KEY (task_id, task_type) REFERENCES tasks(id, type),
    ADD CONSTRAINT outbox_confirmation_state CHECK (published_at IS NULL OR (last_confirmed_at IS NOT NULL AND reserved_until IS NULL)),
    ADD CONSTRAINT outbox_replay_state CHECK ((reconciliation_anchor IS NULL) = (replay_count = 0));

-- The two original checks use the names assigned by PostgreSQL in migration 3.
ALTER TABLE attempts
    DROP CONSTRAINT attempts_status_check,
    DROP CONSTRAINT attempts_check1,
    ALTER COLUMN lease_expires_at SET NOT NULL,
    ADD CONSTRAINT attempt_lease_timing CHECK (lease_expires_at > started_at AND lease_expires_at <= deadline_at
        AND (last_heartbeat_at IS NULL OR (last_heartbeat_at >= started_at AND last_heartbeat_at < lease_expires_at))),
    ADD CONSTRAINT attempt_outcome CHECK (
        (status = 'running' AND finished_at IS NULL AND completion_fingerprint IS NULL AND error_code IS NULL)
        OR (status = 'succeeded' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL AND error_code IS NULL)
        OR (status = 'failed' AND finished_at IS NOT NULL AND completion_fingerprint IS NOT NULL AND error_code IS NOT NULL)
        OR (status = 'lease_expired' AND finished_at IS NOT NULL AND completion_fingerprint IS NULL
            AND error_code IS NOT DISTINCT FROM 'lease_expired')
        OR (status = 'timed_out' AND finished_at IS NOT NULL AND completion_fingerprint IS NULL
            AND error_code IS NOT DISTINCT FROM 'timed_out')
    );

CREATE INDEX tasks_due_retry ON tasks(next_eligible_at, id) WHERE status = 'retry_wait';
-- An attempt lease never exceeds its absolute deadline, so this covers both.
CREATE INDEX attempts_due_recovery ON attempts(lease_expires_at, task_id) WHERE status = 'running';
CREATE UNIQUE INDEX attempts_one_running_per_task ON attempts(task_id) WHERE status = 'running';
CREATE INDEX outbox_due_reconciliation ON outbox(GREATEST(published_at, reconciliation_anchor), id)
    WHERE published_at IS NOT NULL AND claimed_at IS NULL;

COMMIT;
