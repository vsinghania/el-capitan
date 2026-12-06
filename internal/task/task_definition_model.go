package task

import (
	"errors"
	"fmt"
	"regexp"
)

const MaxSchemaBytes = 64 * 1024

var (
	ErrInvalidDefinition = errors.New("invalid task definition")
	versionedTypePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*\.v[1-9][0-9]*$`)
)

// Definition contains consumer-owned schema documents and effective policy.
// Schemas are opaque here; their JSON Schema dialect is checked at the boundary.
// Callers must not mutate schema bytes while a registration is in progress.
type Definition struct {
	Type         string
	InputSchema  []byte
	OutputSchema []byte
	Policy       Policy
}

func (definition Definition) Validate(limits PolicyLimits) error {
	if err := ValidateType(definition.Type); err != nil {
		return err
	}

	if len(definition.InputSchema) == 0 || len(definition.InputSchema) > MaxSchemaBytes {
		return fmt.Errorf("input schema must contain 1 to %d bytes: %w", MaxSchemaBytes, ErrInvalidDefinition)
	}

	if len(definition.OutputSchema) == 0 || len(definition.OutputSchema) > MaxSchemaBytes {
		return fmt.Errorf("output schema must contain 1 to %d bytes: %w", MaxSchemaBytes, ErrInvalidDefinition)
	}

	if err := definition.Policy.Validate(limits); err != nil {
		return fmt.Errorf("policy for %s: %w", definition.Type, err)
	}

	return nil
}

func ValidateType(value string) error {
	if len(value) > 128 || !versionedTypePattern.MatchString(value) {
		return fmt.Errorf("task type must end in a version such as .v1: %w", ErrInvalidDefinition)
	}

	return nil
}
