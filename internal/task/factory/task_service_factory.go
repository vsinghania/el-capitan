// Package factory constructs the task catalog service and its input validator.
package factory

import (
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/job"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/task/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/task/internal/schema"
)

// NewPostgresService constructs a catalog service using the caller's database pool.
func NewPostgresService(database *platformpostgres.Database, limits task.PolicyLimits) (*task.Service, error) {
	repository := postgres.NewRepository(database.ORM())
	return task.NewService(repository, schema.Validate, limits)
}

// NewInputValidator compiles the task definitions before requests can use them.
func NewInputValidator(definitions []task.Definition) (job.ITaskInputValidator, error) {
	inputValidator, err := schema.NewInputValidator(definitions)
	if err != nil {
		return nil, err
	}
	return inputValidator, nil
}

func NewResultValidator() execution.IResultValidator {
	return schema.ResultValidator{}
}
