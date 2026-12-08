// Package factory composes tenant management with its private storage adapter.
package factory

import (
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/tenant/internal/postgres"
)

func NewPostgresService(database *platformpostgres.Database) (tenant.IService, error) {
	return tenant.NewService(postgres.NewRepository(database.ORM()), identity.NewID)
}
