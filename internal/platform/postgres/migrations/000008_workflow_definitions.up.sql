BEGIN;

CREATE TABLE workflow_definitions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL REFERENCES tenants(id) CHECK (tenant_id <> 'system'),
    name TEXT COLLATE "C" NOT NULL CHECK (
        name ~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$' AND name !~ '\.[vV][0-9]+$'
    ),
    latest_version BIGINT NOT NULL DEFAULT 0 CHECK (latest_version >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, name),
    UNIQUE (tenant_id, id)
);

CREATE TABLE workflow_definition_versions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    workflow_definition_id TEXT NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    input_schema JSON NOT NULL CHECK (json_typeof(input_schema) IN ('object', 'boolean')),
    output_schema JSON NOT NULL CHECK (json_typeof(output_schema) IN ('object', 'boolean')),
    output_mapping JSON NOT NULL,
    content_hash TEXT NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    registration_key TEXT COLLATE "C" NOT NULL CHECK (registration_key ~ '^[!-~]{1,128}$'),
    registration_fingerprint TEXT NOT NULL CHECK (registration_fingerprint ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, registration_key),
    UNIQUE (tenant_id, workflow_definition_id, version),
    FOREIGN KEY (tenant_id, workflow_definition_id) REFERENCES workflow_definitions(tenant_id, id)
);

CREATE TABLE workflow_definition_nodes (
    id TEXT PRIMARY KEY,
    tenant_id TEXT COLLATE "C" NOT NULL,
    workflow_definition_version_id TEXT NOT NULL,
    node_key TEXT COLLATE "C" NOT NULL CHECK (node_key ~ '^[A-Za-z0-9_-]{1,128}$'),
    kind TEXT NOT NULL CHECK (kind = 'task'),
    definition_owner_id TEXT COLLATE "C" NOT NULL CHECK (definition_owner_id IN (tenant_id, 'system')),
    task_definition_version_id TEXT NOT NULL,
    input_mapping JSON NOT NULL,
    execution_policy_overrides JSON NOT NULL CHECK (json_typeof(execution_policy_overrides) = 'object'),
    UNIQUE (tenant_id, workflow_definition_version_id, node_key),
    UNIQUE (tenant_id, workflow_definition_version_id, id),
    FOREIGN KEY (tenant_id, workflow_definition_version_id) REFERENCES workflow_definition_versions(tenant_id, id),
    FOREIGN KEY (definition_owner_id, task_definition_version_id) REFERENCES task_definition_versions(tenant_id, id)
);

CREATE TABLE workflow_definition_edges (
    tenant_id TEXT COLLATE "C" NOT NULL,
    workflow_definition_version_id TEXT NOT NULL,
    predecessor_node_id TEXT NOT NULL,
    successor_node_id TEXT NOT NULL,
    PRIMARY KEY (tenant_id, workflow_definition_version_id, predecessor_node_id, successor_node_id),
    CHECK (predecessor_node_id <> successor_node_id),
    FOREIGN KEY (tenant_id, workflow_definition_version_id, predecessor_node_id)
        REFERENCES workflow_definition_nodes(tenant_id, workflow_definition_version_id, id),
    FOREIGN KEY (tenant_id, workflow_definition_version_id, successor_node_id)
        REFERENCES workflow_definition_nodes(tenant_id, workflow_definition_version_id, id)
);

CREATE INDEX workflow_definition_edge_successor
    ON workflow_definition_edges(tenant_id, workflow_definition_version_id, successor_node_id);

COMMIT;
