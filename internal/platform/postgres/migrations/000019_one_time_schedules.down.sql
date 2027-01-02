BEGIN;

LOCK TABLE workflow_schedules IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM workflow_schedules WHERE schedule_type = 'once') THEN
        RAISE EXCEPTION 'one-time schedule migration cannot be reversed while one-time schedules exist';
    END IF;
END
$$;

ALTER TABLE workflow_schedules
    DROP CONSTRAINT workflow_schedules_schedule_type_check,
    DROP CONSTRAINT workflow_schedules_status_check,
    DROP CONSTRAINT schedule_timing,
    DROP CONSTRAINT schedule_eligibility,
    DROP COLUMN run_at,
    ADD CONSTRAINT workflow_schedules_schedule_type_check CHECK (schedule_type IN ('cron', 'interval')),
    ADD CONSTRAINT workflow_schedules_status_check CHECK (status IN ('active', 'paused', 'expired')),
    ADD CONSTRAINT schedule_timing CHECK (
        CASE schedule_type
            WHEN 'cron' THEN
                num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy) = 4
                AND num_nonnulls(interval_ms, initial_delay_ms, activated_at) = 0
            ELSE
                num_nonnulls(cron_expression, timezone, overlap_policy, misfire_policy) = 0
                AND num_nonnulls(interval_ms, initial_delay_ms) = 2
        END
    ),
    ADD CONSTRAINT schedule_eligibility CHECK (
        CASE status
            WHEN 'active' THEN
                last_error IS NULL
                AND (next_run_at IS NOT NULL OR schedule_type = 'interval' AND last_run_id IS NOT NULL)
                AND (schedule_type = 'cron' OR activated_at IS NOT NULL)
            ELSE next_run_at IS NULL
        END
    );

COMMIT;
