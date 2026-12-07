package factory

import (
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/execution/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	platformPostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *platformPostgres.Database, resultValidator execution.IResultValidator, lease execution.LeasePolicy, observer execution.ILifecycleObserver) (execution.IService, error) {
	if err := lease.Validate(); err != nil {
		return nil, err
	}
	return execution.NewService(postgres.NewRepository(database.ORM(), lease), resultValidator, identity.NewID, observer)
}

func NewPostgresMaintenance(database *platformPostgres.Database, options execution.LifecycleOptions, observer execution.ILifecycleObserver) (*execution.Maintenance, error) {
	return execution.NewMaintenance(postgres.NewLifecycleRepository(database.ORM(), identity.NewID), options, observer)
}
