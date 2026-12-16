// Package factory composes tenant management with its private storage adapter.
package factory

import (
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/internal/postgres"
)

func NewPostgresService(database *platformpostgres.Database) (tenant.IService, error) {
	return tenant.NewService(postgres.NewRepository(database.ORM()), identity.NewID)
}
