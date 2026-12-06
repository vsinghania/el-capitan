// Package task owns task catalog registration.
package task

import (
	"context"
	"errors"
	"fmt"
)

var (
	ErrDefinitionConflict = errors.New("task type already has different schemas")
	ErrInvalidCatalog     = errors.New("invalid task catalog")
	ErrInvalidSchema      = errors.New("invalid JSON Schema")
)

// Service is the task capability's entry point for catalog registration.
// Its dependencies are contracts; it does not own their infrastructure lifetimes.
type Service struct {
	repository IDefinitionRepository
	validator  SchemaValidator
	limits     PolicyLimits
}

func NewService(
	repository IDefinitionRepository,
	validator SchemaValidator,
	limits PolicyLimits,
) (*Service, error) {
	if repository == nil || validator == nil {
		return nil, errors.New("catalog registration requires a repository and schema validator")
	}

	if err := limits.Validate(); err != nil {
		return nil, fmt.Errorf("catalog policy limits: %w", err)
	}

	return &Service{
		repository: repository,
		validator:  validator,
		limits:     limits,
	}, nil
}

// RegisterCatalog validates the whole catalog before opening the atomic
// persistence operation. Compilation must never run while database locks are held.
func (service *Service) RegisterCatalog(ctx context.Context, definitions []Definition) error {
	validated, err := service.validateCatalog(ctx, definitions)
	if err != nil {
		return err
	}
	if err := service.repository.RegisterDefinitions(ctx, validated); err != nil {
		return fmt.Errorf("register task catalog: %w", err)
	}
	return nil
}

func (service *Service) validateCatalog(ctx context.Context, definitions []Definition) ([]Definition, error) {
	if len(definitions) == 0 {
		return nil, fmt.Errorf("catalog must contain a task type: %w", ErrInvalidCatalog)
	}
	validated := make([]Definition, 0, len(definitions))
	seen := make(map[string]struct{}, len(definitions))
	for _, definition := range definitions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, exists := seen[definition.Type]; exists {
			return nil, fmt.Errorf("duplicate type %q: %w", definition.Type, ErrInvalidCatalog)
		}
		seen[definition.Type] = struct{}{}
		canonical, err := service.validateDefinition(ctx, definition)
		if err != nil {
			return nil, err
		}
		validated = append(validated, canonical)
	}
	return validated, nil
}

func (service *Service) validateDefinition(ctx context.Context, definition Definition) (Definition, error) {
	if err := definition.Validate(service.limits); err != nil {
		return Definition{}, err
	}
	inputSchema, err := service.validator(ctx, definition.InputSchema)
	if err != nil {
		return Definition{}, fmt.Errorf("input schema for %s: %w", definition.Type, err)
	}
	outputSchema, err := service.validator(ctx, definition.OutputSchema)
	if err != nil {
		return Definition{}, fmt.Errorf("output schema for %s: %w", definition.Type, err)
	}
	definition.InputSchema = inputSchema
	definition.OutputSchema = outputSchema
	return definition, nil
}
