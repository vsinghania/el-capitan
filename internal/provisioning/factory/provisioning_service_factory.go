// Package factory composes tenant provisioning with PostgreSQL and RabbitMQ.
package factory

import (
	"crypto/rand"
	"encoding/base64"
	"net/url"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/provisioning/internal/credentialcipher"
	"github.com/vsinghania/el-capitan/internal/provisioning/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/provisioning/internal/rabbitmq"
	tenantServiceFactory "github.com/vsinghania/el-capitan/internal/tenant/factory"
	"gorm.io/gorm"
)

// BrokerOptions configures automatic RabbitMQ provisioning.
type BrokerOptions struct {
	ManagementURL      *url.URL
	ManagementUsername string
	ManagementPassword string
	WorkerURL          *url.URL
	VirtualHost        string
	CredentialKey      []byte
	Timeout            time.Duration
	MinimumAckTimeout  time.Duration
}

// NewPostgresService returns a service that rejects new tenants and rotation
// when broker is nil.
func NewPostgresService(database *platformpostgres.Database, broker *BrokerOptions) (provisioning.IService, error) {
	if broker == nil {
		return provisioning.NewService(dependencies(database), provisioning.Options{})
	}
	administrator, err := rabbitmq.NewAdministrator(rabbitmq.Options{
		ManagementURL:      broker.ManagementURL,
		ManagementUsername: broker.ManagementUsername,
		ManagementPassword: broker.ManagementPassword,
		WorkerURL:          broker.WorkerURL,
		VirtualHost:        broker.VirtualHost,
		MinimumAckTimeout:  broker.MinimumAckTimeout,
	})
	if err != nil {
		return nil, err
	}
	return NewPostgresServiceWithBroker(database, administrator, broker.CredentialKey, broker.Timeout)
}

// NewPostgresServiceWithBroker accepts another broker administrator.
func NewPostgresServiceWithBroker(database *platformpostgres.Database, broker provisioning.IBrokerAdministrator, credentialKey []byte, timeout time.Duration) (provisioning.IService, error) {
	cipher, err := credentialcipher.New(credentialKey)
	if err != nil {
		return nil, err
	}
	resolved := dependencies(database)
	resolved.Broker, resolved.Cipher = broker, cipher
	return provisioning.NewService(resolved, provisioning.Options{BrokerTimeout: timeout})
}

func dependencies(database *platformpostgres.Database) provisioning.Dependencies {
	return provisioning.Dependencies{
		Repository:       postgres.NewRepository(database.ORM(), newKeyService, tenantServiceFactory.NewTransactionalReader),
		NewID:            identity.NewID,
		GeneratePassword: generatePassword,
	}
}

func newKeyService(tx *gorm.DB) (authentication.ITenantKeyService, error) {
	return authenticationServiceFactory.NewTransactionalKeyService(tx)
}

// generatePassword returns 256 random bits. crypto/rand never fails.
func generatePassword() string {
	var secret [32]byte
	_, _ = rand.Read(secret[:])
	return base64.RawURLEncoding.EncodeToString(secret[:])
}
