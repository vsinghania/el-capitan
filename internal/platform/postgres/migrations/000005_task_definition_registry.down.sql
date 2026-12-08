-- Deliberate development rollback: drops all dynamic registry definitions.
BEGIN;
DROP TABLE task_definition_versions;
DROP TABLE task_definitions;
ALTER TABLE legacy_task_definitions RENAME TO task_definitions;
COMMIT;
