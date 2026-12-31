BEGIN;

ALTER TABLE workflow_definitions DROP CONSTRAINT workflow_definition_display_name, DROP COLUMN display_name;
ALTER TABLE task_definitions DROP CONSTRAINT task_definition_display_name, DROP COLUMN display_name;

COMMIT;
