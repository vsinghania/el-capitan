package factory

import (
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/execution/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	platformPostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *platformPostgres.Database, resultValidator execution.IResultValidator) (execution.IService, error) {
	return execution.NewService(postgres.NewRepository(database.ORM()), resultValidator, identity.NewID)
}
