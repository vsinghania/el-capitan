package factory

import (
	"context"
	"errors"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/orchestration"
	adapter "github.com/vsinghania/workflow-engine/internal/orchestration/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *postgres.Database, observer orchestration.IObserver, options orchestration.Options) (*orchestration.Service, error) {
	if database == nil {
		return nil, errors.New("workflow orchestration requires a database")
	}
	return orchestration.NewService(adapter.NewEventRepository(database.ORM()), validateValue, identity.NewID, observer, options)
}

func validateValue(ctx context.Context, schema, value []byte) error {
	_, err := jsonschema.ValidateValue(ctx, schema, value)
	if errors.Is(err, jsonschema.ErrInvalidValue) {
		return orchestration.ErrInvalidValue
	}
	if err != nil {
		return fmt.Errorf("%w: %w", orchestration.ErrStoredSchema, err)
	}
	return nil
}
