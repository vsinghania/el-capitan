package factory

import (
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/dispatch/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	platformPostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *platformPostgres.Database) (dispatch.IService, error) {
	return dispatch.NewService(postgres.NewRepository(database.ORM()), identity.NewID)
}
