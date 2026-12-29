// Package factory composes API key services with PostgreSQL and secure randomness.
package factory

import (
	"crypto/rand"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/authentication/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"gorm.io/gorm"
)

func NewPostgresService(database *platformpostgres.Database) (*authentication.Service, error) {
	return newService(database.ORM())
}

// NewTransactionalKeyService issues keys inside a transaction owned by another
// capability's adapter. The caller's commit publishes them.
func NewTransactionalKeyService(tx *gorm.DB) (authentication.ITenantKeyService, error) {
	return newService(tx)
}

func newService(database *gorm.DB) (*authentication.Service, error) {
	return authentication.NewService(authentication.Dependencies{
		Repository:     postgres.NewRepository(database),
		NewID:          identity.NewID,
		GenerateSecret: generateSecret,
		Now:            time.Now,
	})
}

func generateSecret() ([32]byte, error) {
	var secret [32]byte
	_, err := rand.Read(secret[:])
	return secret, err
}
