package factory

import (
	"context"
	"errors"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/execution/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	platformPostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *platformPostgres.Database, definitions execution.IDefinitionResolver, lease execution.LeasePolicy, observer execution.ILifecycleObserver) (execution.IService, error) {
	if err := lease.Validate(); err != nil {
		return nil, err
	}
	return execution.NewService(postgres.NewRepository(database.ORM(), lease), definitions, validateResult, validateInteractionSchema, identity.NewID, observer)
}

func NewPostgresMaintenance(database *platformPostgres.Database, options execution.LifecycleOptions, observer execution.ILifecycleObserver) (*execution.Maintenance, error) {
	return execution.NewMaintenance(postgres.NewLifecycleRepository(database.ORM(), identity.NewID), options, observer)
}

func validateResult(ctx context.Context, schema, result []byte) ([]byte, error) {
	canonical, err := jsonschema.ValidateValue(ctx, schema, result)
	if errors.Is(err, jsonschema.ErrInvalidValue) {
		return nil, execution.ErrInvalidResult
	}
	return canonical, err
}

func validateInteractionSchema(ctx context.Context, schema []byte) error {
	_, err := jsonschema.Validate(ctx, schema)
	if errors.Is(err, jsonschema.ErrInvalidSchema) {
		return execution.ErrInvalidResumeInput
	}
	return err
}
