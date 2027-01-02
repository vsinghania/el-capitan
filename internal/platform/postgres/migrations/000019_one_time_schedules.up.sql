BEGIN;

-- The planned occurrence of a one-time schedule. It stays after the run exists.
ALTER TABLE workflow_schedules
    ADD COLUMN run_at TIMESTAMPTZ,
    DROP CONSTRAINT workflow_schedules_schedule_type_check,
    DROP CONSTRAINT workflow_schedules_status_check,
    DROP CONSTRAINT schedule_timing,
    DROP CONSTRAINT schedule_eligibility,
    ADD CONSTRAINT workflow_schedules_schedule_type_check CHECK (schedule_type IN ('cron', 'interval', 'once')),
    ADD CONSTRAINT workflow_schedules_status_check CHECK (status IN ('active', 'paused', 'expired', 'completed')),
    ADD CONSTRAINT schedule_timing CHECK (
        CASE schedule_type
            WHEN 'cron' THEN
                num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy) = 4
                AND num_nonnulls(interval_ms, initial_delay_ms, activated_at, run_at) = 0
            WHEN 'interval' THEN
                num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy, run_at) = 0
                AND num_nonnulls(interval_ms, initial_delay_ms) = 2
            ELSE
                run_at IS NOT NULL
                AND num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy, interval_ms,
                    initial_delay_ms, activated_at, starts_at, ends_at) = 0
        END
    ),
    -- A one-time schedule has exactly one occurrence. Completion records its run
    -- and no state with a run can become due again.
    ADD CONSTRAINT schedule_eligibility CHECK (
        CASE
            WHEN schedule_type = 'once' THEN
                CASE status
                    WHEN 'active' THEN
                        next_run_at IS NOT DISTINCT FROM run_at AND last_run_id IS NULL AND last_error IS NULL
                    WHEN 'paused' THEN next_run_at IS NULL AND last_run_id IS NULL
                    WHEN 'completed' THEN next_run_at IS NULL AND last_run_id IS NOT NULL AND last_error IS NULL
                    ELSE false
                END
            WHEN status = 'active' THEN
                last_error IS NULL
                AND (next_run_at IS NOT NULL OR schedule_type = 'interval' AND last_run_id IS NOT NULL)
                AND (schedule_type = 'cron' OR activated_at IS NOT NULL)
            ELSE status <> 'completed' AND next_run_at IS NULL
        END
    );

COMMIT;
