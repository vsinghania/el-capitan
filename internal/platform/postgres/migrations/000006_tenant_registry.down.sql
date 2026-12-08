-- A development rollback is only safe before tenants or credentials are provisioned.
BEGIN;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM tenants WHERE id NOT IN ('system', 'phase1a'))
       OR EXISTS (SELECT 1 FROM task_definitions WHERE tenant_id <> 'phase1a')
       OR EXISTS (SELECT 1 FROM api_keys)
       OR EXISTS (SELECT 1 FROM operator_api_keys) THEN
        RAISE EXCEPTION 'cannot roll back a provisioned tenant registry';
    END IF;
END $$;

ALTER TABLE task_definition_versions
    DROP COLUMN tenant_id,
    ADD FOREIGN KEY (task_definition_id) REFERENCES task_definitions(id),
    ADD UNIQUE (task_definition_id, version),
    ADD UNIQUE (registration_key);
ALTER TABLE task_definitions DROP COLUMN tenant_id, ADD UNIQUE (name);
DROP TABLE operator_api_keys;
DROP TABLE api_keys;
DROP TABLE tenants;

COMMIT;
