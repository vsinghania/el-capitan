BEGIN;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM attempts) THEN
        RAISE EXCEPTION 'cannot remove execution schema after work has been claimed';
    END IF;
END $$;

DROP TABLE attempts;
ALTER TABLE tasks DROP COLUMN result, DROP COLUMN error_code;
ALTER TABLE outbox
    DROP CONSTRAINT outbox_task_dispatch,
    DROP CONSTRAINT outbox_reservation,
    DROP COLUMN reserved_until,
    DROP COLUMN reservation_id;
UPDATE outbox SET published_at = NULL WHERE published_at IS NOT NULL;

COMMIT;
