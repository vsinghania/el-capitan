BEGIN;

CREATE TABLE workflow_runs (
    id TEXT COLLATE "C" PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    submission_key TEXT COLLATE "C" NOT NULL CHECK (submission_key ~ '^[!-~]{1,128}$'),
    submission_fingerprint TEXT NOT NULL CHECK (submission_fingerprint ~ '^[0-9a-f]{64}$'),
    definition_version_id TEXT,
    definition_content_hash TEXT NOT NULL CHECK (definition_content_hash ~ '^[0-9a-f]{64}$'),
    input JSON NOT NULL,
    input_schema JSON NOT NULL CHECK (json_typeof(input_schema) IN ('object', 'boolean')),
    output_schema JSON NOT NULL CHECK (json_typeof(output_schema) IN ('object', 'boolean')),
    output_mapping JSON NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    result JSON,
    error_code TEXT,
    correlation_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, submission_key),
    FOREIGN KEY (tenant_id, definition_version_id) REFERENCES workflow_definition_versions(tenant_id, id),
    CHECK ((status = 'running') = (finished_at IS NULL)),
    CHECK ((status = 'succeeded') = (result IS NOT NULL)),
    CHECK ((status = 'failed') = (error_code IS NOT NULL))
);

ALTER TABLE tasks
    ADD COLUMN workflow_run_id TEXT COLLATE "C",
    ALTER COLUMN submission_key DROP NOT NULL,
    ALTER COLUMN submission_fingerprint DROP NOT NULL,
    ALTER COLUMN input DROP NOT NULL,
    ALTER COLUMN current_dispatch_id DROP NOT NULL,
    DROP CONSTRAINT task_suspension_status,
    ADD CONSTRAINT task_status CHECK (status IN ('blocked', 'queued', 'running', 'retry_wait', 'suspended', 'succeeded', 'failed')),
    ADD CONSTRAINT task_submission_ownership CHECK (
        (workflow_run_id IS NULL) = (submission_key IS NOT NULL)
        AND (workflow_run_id IS NULL) = (submission_fingerprint IS NOT NULL)
    ),
    ADD CONSTRAINT task_preparation_state CHECK (
        CASE
            WHEN status = 'blocked' OR current_dispatch_id IS NULL THEN
                workflow_run_id IS NOT NULL AND current_dispatch_id IS NULL
                AND (status = 'blocked' AND input IS NULL OR status = 'failed')
                AND attempt_count = 0 AND failure_count = 0 AND suspension_count = 0 AND checkpoint_revision = 0
            ELSE input IS NOT NULL
        END
    ),
    ADD UNIQUE (tenant_id, workflow_run_id, id),
    ADD FOREIGN KEY (tenant_id, workflow_run_id) REFERENCES workflow_runs(tenant_id, id);

CREATE TABLE workflow_run_nodes (
    id TEXT COLLATE "C" PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    workflow_run_id TEXT COLLATE "C" NOT NULL,
    node_key TEXT COLLATE "C" NOT NULL CHECK (node_key ~ '^[A-Za-z0-9_-]{1,128}$'),
    kind TEXT NOT NULL CHECK (kind = 'task'),
    task_id TEXT COLLATE "C" NOT NULL,
    input_mapping JSON NOT NULL,
    UNIQUE (tenant_id, workflow_run_id, node_key),
    UNIQUE (tenant_id, workflow_run_id, id),
    UNIQUE (tenant_id, workflow_run_id, task_id),
    UNIQUE (tenant_id, workflow_run_id, id, task_id),
    FOREIGN KEY (tenant_id, workflow_run_id) REFERENCES workflow_runs(tenant_id, id),
    FOREIGN KEY (tenant_id, workflow_run_id, task_id)
        REFERENCES tasks(tenant_id, workflow_run_id, id) DEFERRABLE INITIALLY DEFERRED
);

-- Nodes precede tasks in the transaction so terminal inserts can find their
-- node immediately. The deferred reverse reference checks completeness at commit.
ALTER TABLE tasks ADD CONSTRAINT task_workflow_node FOREIGN KEY (tenant_id, workflow_run_id, id)
    REFERENCES workflow_run_nodes(tenant_id, workflow_run_id, task_id);

CREATE TABLE workflow_run_edges (
    tenant_id TEXT COLLATE "C" NOT NULL,
    workflow_run_id TEXT COLLATE "C" NOT NULL,
    predecessor_node_id TEXT COLLATE "C" NOT NULL,
    successor_node_id TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant_id, workflow_run_id, predecessor_node_id, successor_node_id),
    CHECK (predecessor_node_id <> successor_node_id),
    FOREIGN KEY (tenant_id, workflow_run_id, predecessor_node_id)
        REFERENCES workflow_run_nodes(tenant_id, workflow_run_id, id),
    FOREIGN KEY (tenant_id, workflow_run_id, successor_node_id)
        REFERENCES workflow_run_nodes(tenant_id, workflow_run_id, id)
);

CREATE INDEX workflow_run_edge_successor
    ON workflow_run_edges(tenant_id, workflow_run_id, successor_node_id, predecessor_node_id);

CREATE TABLE workflow_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    workflow_run_id TEXT COLLATE "C" NOT NULL,
    runtime_node_id TEXT COLLATE "C" NOT NULL,
    task_id TEXT COLLATE "C" NOT NULL UNIQUE,
    event_type TEXT NOT NULL CHECK (event_type = 'task_terminal'),
    created_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ,
    processing_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (processing_attempt_count >= 0),
    next_eligible_at TIMESTAMPTZ NOT NULL,
    last_processing_error TEXT,
    FOREIGN KEY (tenant_id, workflow_run_id, runtime_node_id, task_id)
        REFERENCES workflow_run_nodes(tenant_id, workflow_run_id, id, task_id)
);

CREATE INDEX workflow_events_pending ON workflow_events(next_eligible_at, id) WHERE processed_at IS NULL;
CREATE INDEX workflow_events_run_pending ON workflow_events(tenant_id, workflow_run_id, next_eligible_at, id)
    WHERE processed_at IS NULL;

-- Terminal transitions already serialize on the task row. The only event FK
-- takes a key-share lock on immutable node identity, without locking the run.
CREATE FUNCTION record_workflow_task_terminal() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.status IN ('succeeded', 'failed') THEN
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
    WHEN (NEW.workflow_run_id IS NOT NULL AND NEW.status IN ('succeeded', 'failed'))
    EXECUTE FUNCTION record_workflow_task_terminal();

COMMIT;
