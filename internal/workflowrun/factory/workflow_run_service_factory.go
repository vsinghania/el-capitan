// Package factory assembles workflow run admission and inspection.
package factory

import (
	"context"
	"errors"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsonschema"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"github.com/vsinghania/el-capitan/internal/workflowrun/internal/postgres"
	"gorm.io/gorm"
)

func NewPostgresService(database *platformpostgres.Database, workflows workflowrun.IWorkflowDefinitionReader, tasks workflowrun.ITaskDefinitionReader, limits taskpolicy.PolicyLimits) (workflowrun.IService, error) {
	return workflowrun.NewService(workflowrun.Dependencies{
		Repository: postgres.NewRepository(database.ORM()), WorkflowDefinitions: workflows,
		TaskDefinitions: tasks, ValidateInput: validateInput, NewID: identity.NewID,
	}, limits)
}

// NewTransactionalWriter admits runs inside a transaction owned by another
// capability's adapter. The caller's commit publishes the run and its dispatches.
func NewTransactionalWriter(tx *gorm.DB) workflowrun.IAdmissionWriter {
	return postgres.NewRepository(tx)
}

func validateInput(ctx context.Context, schema, input []byte) error {
	_, err := jsonschema.ValidateValue(ctx, schema, input)
	if errors.Is(err, jsonschema.ErrInvalidValue) {
		return workflowrun.ErrInvalidInput
	}
	return err
}
