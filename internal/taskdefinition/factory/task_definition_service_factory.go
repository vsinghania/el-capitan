// Package factory wires task definition management to PostgreSQL and local schema compilation.
package factory

import (
	"context"
	"errors"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition/internal/postgres"
)

func NewPostgresService(database *platformpostgres.Database, options taskdefinition.Options) (taskdefinition.IService, error) {
	return taskdefinition.NewService(taskdefinition.Dependencies{
		Repository:     postgres.NewRepository(database.ORM()),
		ValidateSchema: validateSchema,
		NewID:          identity.NewID,
	}, options)
}

func validateSchema(ctx context.Context, schema []byte) error {
	_, err := jsonschema.Validate(ctx, schema)
	if errors.Is(err, jsonschema.ErrInvalidSchema) {
		return taskdefinition.ErrInvalidSchema
	}
	return err
}
