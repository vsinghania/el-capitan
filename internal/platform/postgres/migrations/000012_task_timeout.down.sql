BEGIN;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM tasks WHERE task_timeout_ms IS NOT NULL)
        OR EXISTS (SELECT 1 FROM task_definition_versions WHERE task_timeout_ms IS NOT NULL)
        OR EXISTS (SELECT 1 FROM workflow_definition_nodes WHERE execution_policy_overrides::jsonb ? 'TaskTimeout') THEN
        RAISE EXCEPTION 'cannot remove persisted task timeouts';
    END IF;
END
$$;

DROP TRIGGER task_first_eligibility ON tasks;
DROP FUNCTION start_task_deadline();
ALTER TABLE tasks DROP COLUMN task_deadline_at, DROP COLUMN task_timeout_ms;
ALTER TABLE task_definition_versions DROP COLUMN task_timeout_ms;
ALTER TABLE outbox DROP COLUMN cancelled_at;
CREATE INDEX outbox_unpublished ON outbox(created_at, id) WHERE published_at IS NULL;
CREATE INDEX outbox_due_reconciliation ON outbox(GREATEST(published_at, reconciliation_anchor), id)
    WHERE published_at IS NOT NULL AND claimed_at IS NULL;

COMMIT;
