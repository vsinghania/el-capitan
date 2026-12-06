package factory

import (
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/dispatch/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	database "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(connection *database.Database) (dispatch.IService, error) {
	return dispatch.NewService(postgres.NewRepository(connection.ORM()), identity.NewID)
}
