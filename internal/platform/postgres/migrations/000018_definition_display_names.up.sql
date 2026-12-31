BEGIN;

-- Presentation metadata of the logical definitions. NULL means that no display
-- name was set. Immutable versions, their hashes and registrations stay as they are.
ALTER TABLE task_definitions
    ADD COLUMN display_name TEXT,
    ADD CONSTRAINT task_definition_display_name CHECK (char_length(display_name) BETWEEN 1 AND 128);

ALTER TABLE workflow_definitions
    ADD COLUMN display_name TEXT,
    ADD CONSTRAINT workflow_definition_display_name CHECK (char_length(display_name) BETWEEN 1 AND 128);

COMMIT;
