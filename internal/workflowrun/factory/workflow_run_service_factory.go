// Package factory assembles workflow run admission and inspection.
package factory

import (
	"context"
	"errors"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
	"github.com/vsinghania/workflow-engine/internal/workflowrun/internal/postgres"
)

func NewPostgresService(database *platformpostgres.Database, workflows workflowrun.IWorkflowDefinitionReader, tasks workflowrun.ITaskDefinitionReader, limits taskpolicy.PolicyLimits) (workflowrun.IService, error) {
	return workflowrun.NewService(workflowrun.Dependencies{
		Repository: postgres.NewRepository(database.ORM()), WorkflowDefinitions: workflows,
		TaskDefinitions: tasks, ValidateInput: validateInput, NewID: identity.NewID,
	}, limits)
}

func validateInput(ctx context.Context, schema, input []byte) error {
	_, err := jsonschema.ValidateValue(ctx, schema, input)
	if errors.Is(err, jsonschema.ErrInvalidValue) {
		return workflowrun.ErrInvalidInput
	}
	return err
}
