BEGIN;

DROP INDEX tasks_due_deadline;
CREATE INDEX tasks_due_deadline ON tasks(task_deadline_at, id)
    WHERE task_deadline_at IS NOT NULL AND status IN ('queued', 'retry_wait', 'suspended');

COMMIT;
