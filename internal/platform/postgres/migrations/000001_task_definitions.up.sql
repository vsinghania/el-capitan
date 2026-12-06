CREATE TABLE task_definitions (
    type TEXT PRIMARY KEY,
    input_schema JSONB NOT NULL,
    output_schema JSONB NOT NULL,
    schema_hash TEXT NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT task_type_length CHECK (length(type) BETWEEN 1 AND 128),
    CONSTRAINT input_schema_kind CHECK (jsonb_typeof(input_schema) IN ('object', 'boolean')),
    CONSTRAINT output_schema_kind CHECK (jsonb_typeof(output_schema) IN ('object', 'boolean')),
    CONSTRAINT schema_hash_format CHECK (schema_hash ~ '^[0-9a-f]{64}$')
);
