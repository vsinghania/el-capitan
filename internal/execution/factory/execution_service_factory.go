package factory

import (
	"context"
	"errors"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/execution/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsonschema"
	platformPostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
)

func NewPostgresService(database *platformPostgres.Database, definitions execution.IDefinitionResolver, lease execution.LeasePolicy, observer execution.ILifecycleObserver) (execution.IService, error) {
	if err := lease.Validate(); err != nil {
		return nil, err
	}
	return execution.NewService(postgres.NewRepository(database.ORM(), lease), definitions, validateResult, validateInteractionSchema, identity.NewID, observer)
}

func NewPostgresLifecycleService(database *platformPostgres.Database, options execution.LifecycleOptions, observer execution.ILifecycleObserver) (*execution.LifecycleService, error) {
	return execution.NewLifecycleService(postgres.NewLifecycleRepository(database.ORM(), identity.NewID), options, observer)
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
