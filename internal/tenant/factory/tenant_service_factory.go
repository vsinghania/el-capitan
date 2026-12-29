// Package factory composes tenant management with its private storage adapter.
package factory

import (
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/internal/postgres"
	"gorm.io/gorm"
)

func NewPostgresService(database *platformpostgres.Database) (tenant.IService, error) {
	return tenant.NewService(postgres.NewRepository(database.ORM()))
}

// NewTransactionalReader reads tenants inside a transaction owned by another
// capability's adapter.
func NewTransactionalReader(tx *gorm.DB) (tenant.IService, error) {
	return tenant.NewService(postgres.NewRepository(tx))
}
