// Package factory assembles workflow definition management.
package factory

import (
	"context"
	"errors"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition/internal/postgres"
)

func NewPostgresService(database *platformpostgres.Database, definitions workflowdefinition.ITaskDefinitionReader, limits taskpolicy.PolicyLimits) (workflowdefinition.IService, error) {
	return workflowdefinition.NewService(workflowdefinition.Dependencies{
		Repository:      postgres.NewRepository(database.ORM()),
		TaskDefinitions: definitions,
		ValidateSchema:  validateSchema,
		NewID:           identity.NewID,
	}, limits)
}

func validateSchema(ctx context.Context, raw []byte) error {
	_, err := jsonschema.Validate(ctx, raw)
	if errors.Is(err, jsonschema.ErrInvalidSchema) {
		return workflowdefinition.ErrInvalidSchema
	}
	return err
}
