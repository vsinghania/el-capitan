BEGIN;

-- Scheduled runs take their identity from the originating occurrence. The
-- schedule ID has no foreign key so provenance survives schedule deletion.
ALTER TABLE workflow_runs
    ADD COLUMN schedule_id TEXT COLLATE "C",
    ADD COLUMN scheduled_at TIMESTAMPTZ,
    ALTER COLUMN submission_key DROP NOT NULL,
    ALTER COLUMN submission_fingerprint DROP NOT NULL,
    ADD CONSTRAINT workflow_run_origin CHECK (
        (schedule_id IS NULL) = (scheduled_at IS NULL)
        AND (schedule_id IS NULL) = (submission_key IS NOT NULL)
        AND (schedule_id IS NULL) = (submission_fingerprint IS NOT NULL)
    );

CREATE UNIQUE INDEX workflow_runs_schedule_occurrence ON workflow_runs(schedule_id, scheduled_at)
    WHERE schedule_id IS NOT NULL;
CREATE INDEX workflow_runs_schedule_history ON workflow_runs(tenant_id, schedule_id, id)
    WHERE schedule_id IS NOT NULL;
CREATE INDEX workflow_runs_schedule_active ON workflow_runs(tenant_id, schedule_id)
    WHERE schedule_id IS NOT NULL AND status = 'running';

CREATE TABLE workflow_schedules (
    id TEXT COLLATE "C" PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    name TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 128),
    creation_key TEXT COLLATE "C" NOT NULL CHECK (creation_key ~ '^[!-~]{1,128}$'),
    creation_fingerprint TEXT NOT NULL CHECK (creation_fingerprint ~ '^[0-9a-f]{64}$'),
    workflow_definition_id TEXT NOT NULL,
    -- NULL selects the latest version when each run is created.
    workflow_version BIGINT CHECK (workflow_version > 0),
    input JSON NOT NULL,
    schedule_type TEXT NOT NULL CHECK (schedule_type IN ('cron', 'interval')),
    cron_expression TEXT,
    timezone TEXT,
    overlap_policy TEXT CHECK (overlap_policy IN ('skip', 'allow')),
    misfire_policy TEXT CHECK (misfire_policy IN ('skip', 'fire_once')),
    interval_ms BIGINT CHECK (interval_ms >= 1000),
    initial_delay_ms BIGINT CHECK (initial_delay_ms >= 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'expired')),
    starts_at TIMESTAMPTZ,
    ends_at TIMESTAMPTZ,
    -- Start of an interval schedule's first activation. NULL means it was
    -- paused before activating, so resume still owes the initial delay.
    activated_at TIMESTAMPTZ,
    -- NULL on an active interval schedule means last_run_id is in flight.
    next_run_at TIMESTAMPTZ,
    last_run_id TEXT COLLATE "C",
    last_error TEXT,
    -- Durable backoff after a failed or deferred trigger of next_run_at.
    retry_at TIMESTAMPTZ,
    trigger_failure_count BIGINT NOT NULL DEFAULT 0 CHECK (trigger_failure_count >= 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, creation_key),
    FOREIGN KEY (tenant_id, workflow_definition_id) REFERENCES workflow_definitions(tenant_id, id),
    FOREIGN KEY (tenant_id, workflow_definition_id, workflow_version)
        REFERENCES workflow_definition_versions(tenant_id, workflow_definition_id, version),
    -- A future retention job cannot remove the run an interval waits for.
    FOREIGN KEY (tenant_id, last_run_id) REFERENCES workflow_runs(tenant_id, id),
    CONSTRAINT schedule_window CHECK (ends_at > starts_at),
    CONSTRAINT schedule_timing CHECK (
        CASE schedule_type
            WHEN 'cron' THEN
                num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy) = 4
                AND num_nonnulls(interval_ms, initial_delay_ms, activated_at) = 0
            ELSE
                num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy) = 0
                AND num_nonnulls(interval_ms, initial_delay_ms) = 2
        END
    ),
    CONSTRAINT schedule_eligibility CHECK (
        CASE status
            WHEN 'active' THEN
                last_error IS NULL
                AND (next_run_at IS NOT NULL OR schedule_type = 'interval' AND last_run_id IS NOT NULL)
                AND (schedule_type = 'cron' OR activated_at IS NOT NULL)
            ELSE next_run_at IS NULL
        END
    ),
    CONSTRAINT schedule_retry CHECK (
        next_run_at IS NOT NULL OR retry_at IS NULL AND trigger_failure_count = 0
    )
);

CREATE INDEX workflow_schedules_due ON workflow_schedules(GREATEST(next_run_at, retry_at), id)
    WHERE status = 'active' AND next_run_at IS NOT NULL;
CREATE INDEX workflow_schedules_waiting ON workflow_schedules(tenant_id, last_run_id)
    WHERE status = 'active' AND next_run_at IS NULL;
CREATE INDEX workflow_schedules_ending ON workflow_schedules(ends_at, id)
    WHERE status <> 'expired' AND ends_at IS NOT NULL;

COMMIT;
