package task

import "context"

// IDefinitionRepository atomically registers an entire catalog.
// Existing schema definitions are immutable. A conflict must roll back all new
// definitions. Policies are admission configuration and are not stored in this
// registry.
type IDefinitionRepository interface {
	RegisterDefinitions(context.Context, []Definition) error
}

// SchemaValidator validates a supported schema and returns canonical JSON.
// Implementations must not fetch external resources or mutate the input.
type SchemaValidator func(context.Context, []byte) ([]byte, error)
