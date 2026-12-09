BEGIN;

ALTER TABLE tasks
    DROP CONSTRAINT task_status,
    DROP CONSTRAINT task_preparation_state,
    DROP CONSTRAINT tasks_check4,
    ADD CONSTRAINT task_status CHECK (status IN (
        'blocked', 'queued', 'running', 'retry_wait', 'suspended', 'succeeded', 'failed', 'skipped'
    )),
    ADD CONSTRAINT task_error_metadata CHECK (
        (status IN ('failed', 'skipped')) = (error_code IS NOT NULL)
        AND (status = 'skipped') = (error_code IS NOT DISTINCT FROM 'dependency_failed')
    ),
    ADD CONSTRAINT task_preparation_state CHECK (
        CASE
            WHEN status IN ('blocked', 'skipped') OR current_dispatch_id IS NULL THEN
                workflow_run_id IS NOT NULL AND current_dispatch_id IS NULL
                AND (status IN ('blocked', 'skipped') AND input IS NULL OR status = 'failed')
                AND attempt_count = 0 AND failure_count = 0 AND suspension_count = 0 AND checkpoint_revision = 0
                AND active_suspension_id IS NULL AND pending_resume_suspension_id IS NULL
            ELSE input IS NOT NULL
        END
    );

ALTER TABLE workflow_events ALTER COLUMN processing_attempt_count TYPE BIGINT;

CREATE INDEX workflow_events_pending_created ON workflow_events(created_at, id)
    WHERE processed_at IS NULL;

DROP TRIGGER workflow_task_terminal ON tasks;

CREATE OR REPLACE FUNCTION record_workflow_task_terminal() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.status IN ('succeeded', 'failed', 'skipped') THEN
        RETURN NEW;
    END IF;

    INSERT INTO workflow_events
        (tenant_id, workflow_run_id, runtime_node_id, task_id, event_type, created_at, next_eligible_at)
    VALUES (
        NEW.tenant_id, NEW.workflow_run_id,
        (SELECT id FROM workflow_run_nodes
         WHERE tenant_id = NEW.tenant_id AND workflow_run_id = NEW.workflow_run_id AND task_id = NEW.id),
        NEW.id, 'task_terminal', NEW.updated_at, NEW.updated_at
    );
    RETURN NEW;
END
$$;

CREATE TRIGGER workflow_task_terminal
    AFTER INSERT OR UPDATE OF status ON tasks
    FOR EACH ROW
    WHEN (NEW.workflow_run_id IS NOT NULL AND NEW.status IN ('succeeded', 'failed', 'skipped'))
    EXECUTE FUNCTION record_workflow_task_terminal();

COMMIT;
