package factory

import (
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/execution/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	database "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(connection *database.Database, results execution.IResultValidator) (execution.IService, error) {
	return execution.NewService(postgres.NewRepository(connection.ORM()), results, identity.NewID)
}
