BEGIN;

ALTER TABLE task_definition_versions
    ADD COLUMN task_timeout_ms BIGINT CHECK (task_timeout_ms BETWEEN 1 AND 86400000);

ALTER TABLE tasks
    ADD COLUMN task_timeout_ms BIGINT CHECK (task_timeout_ms BETWEEN 1 AND 86400000),
    ADD COLUMN task_deadline_at TIMESTAMPTZ,
    ADD CONSTRAINT task_deadline_state CHECK (
        (task_deadline_at IS NOT NULL) = (task_timeout_ms IS NOT NULL AND current_dispatch_id IS NOT NULL)
    );

-- First eligibility is the only point shared by standalone admission,
-- workflow roots and dependent activation. Retries and resumes retain the deadline.
CREATE FUNCTION start_task_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.task_deadline_at := clock_timestamp() + NEW.task_timeout_ms * interval '1 millisecond';
    RETURN NEW;
END
$$;

CREATE TRIGGER task_first_eligibility
    BEFORE INSERT OR UPDATE OF status ON tasks
    FOR EACH ROW
    WHEN (NEW.status = 'queued' AND NEW.task_timeout_ms IS NOT NULL AND NEW.task_deadline_at IS NULL)
    EXECUTE FUNCTION start_task_deadline();

-- Running tasks are already indexed by their capped lease expiry.
CREATE INDEX tasks_due_deadline ON tasks(task_deadline_at, id)
    WHERE task_deadline_at IS NOT NULL AND status IN ('queued', 'retry_wait', 'suspended');

ALTER TABLE outbox ADD COLUMN cancelled_at TIMESTAMPTZ;
DROP INDEX outbox_unpublished;
DROP INDEX outbox_due_reconciliation;
CREATE INDEX outbox_unpublished ON outbox(created_at, id)
    WHERE published_at IS NULL AND cancelled_at IS NULL;
CREATE INDEX outbox_due_reconciliation ON outbox(GREATEST(published_at, reconciliation_anchor), id)
    WHERE published_at IS NOT NULL AND claimed_at IS NULL AND cancelled_at IS NULL;

COMMIT;
