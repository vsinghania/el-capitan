// Package factory composes API key services with PostgreSQL and secure randomness.
package factory

import (
	"crypto/rand"
	"time"

	"github.com/vsinghania/workflow-engine/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/authentication/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *platformpostgres.Database) (*authentication.Service, error) {
	return authentication.NewService(authentication.Dependencies{
		Repository:     postgres.NewRepository(database.ORM()),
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
