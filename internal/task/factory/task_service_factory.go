package factory

import (
	"context"
	"errors"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsonschema"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
)

func NewPostgresService(database *platformpostgres.Database, definitions task.IDefinitionResolver, observer task.ISubmissionObserver, limits taskpolicy.PolicyLimits) (task.IService, error) {
	return task.NewService(task.Dependencies{
		Repository: postgres.NewRepository(database.ORM()), Definitions: definitions,
		ValidateInput: validateInput, NewID: identity.NewID, Observer: observer,
	}, limits)
}

func validateInput(ctx context.Context, schema, input []byte) error {
	_, err := jsonschema.ValidateValue(ctx, schema, input)
	if errors.Is(err, jsonschema.ErrInvalidValue) {
		return task.ErrInvalidInput
	}
	return err
}
