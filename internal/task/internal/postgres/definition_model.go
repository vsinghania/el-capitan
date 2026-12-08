package postgres

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/vsinghania/workflow-engine/internal/task"
)

// definitionRecord is a persistence model, not a domain or transport type.
type definitionRecord struct {
	Type         string `gorm:"column:type;primaryKey"`
	InputSchema  []byte `gorm:"column:input_schema;type:jsonb"`
	OutputSchema []byte `gorm:"column:output_schema;type:jsonb"`
	SchemaHash   string `gorm:"column:schema_hash"`
}

func (definitionRecord) TableName() string {
	return "legacy_task_definitions"
}

func definitionToRecord(definition task.Definition) definitionRecord {
	// Inputs have already been canonicalized by the application schema validator.
	// The separator cannot occur literally in valid JSON, preventing ambiguity.
	hash := sha256.New()
	_, _ = hash.Write(definition.InputSchema)
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(definition.OutputSchema)

	return definitionRecord{
		Type:         definition.Type,
		InputSchema:  definition.InputSchema,
		OutputSchema: definition.OutputSchema,
		SchemaHash:   hex.EncodeToString(hash.Sum(nil)),
	}
}
