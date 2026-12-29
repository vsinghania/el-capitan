package provisioning

import (
	"context"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type IService interface {
	// CreateTenant returns an active tenant or an error. Repeat a failed request
	// with the same key to resume it.
	CreateTenant(context.Context, CreateRequest) (CreatedTenant, error)
	// RotateBrokerCredentials returns the new broker URL after the old password
	// stopped working and its connections are closed.
	RotateBrokerCredentials(context.Context, tenant.TenantID) (string, error)
}

// IProvisioningRepository keeps each operation in one short transaction.
type IProvisioningRepository interface {
	// FindCreation returns a completed creation with the key.
	FindCreation(ctx context.Context, idempotencyKey, fingerprint string) (CreatedTenant, bool, error)
	// BeginCreation reserves the tenant or resumes its creation. It returns true
	// with the stored result when the creation is already complete.
	BeginCreation(context.Context, CreationReservation) (Attempt, CreatedTenant, bool, error)
	BeginRotation(context.Context, Reservation) (Attempt, error)
	// ClaimUsername records ownership before the first write to the broker user.
	ClaimUsername(context.Context, Attempt) error
	// ReplacePassword discards a pending password that nobody received.
	ReplacePassword(context.Context, Attempt) error
	// CompleteCreation issues the initial key and activates the tenant.
	CompleteCreation(ctx context.Context, attempt Attempt, initialKeyName string) (tenant.Tenant, authentication.IssuedKey, error)
	CompleteRotation(context.Context, Attempt) error
	// ReleaseAttempt ends the lease early and keeps the pending password.
	ReleaseAttempt(context.Context, Attempt) error
}

// IBrokerAdministrator changes RabbitMQ users with a management identity.
type IBrokerAdministrator interface {
	// CheckWorkerQueuePolicy verifies the policy that the tenant's future ready
	// queues will receive.
	CheckWorkerQueuePolicy(context.Context, tenant.TenantID) error
	UserExists(ctx context.Context, username string) (bool, error)
	// ApplyUser writes the user and its permissions, then reads both back.
	ApplyUser(context.Context, BrokerUser) error
	// CloseConnections returns nil only when the user has no open connections.
	CloseConnections(ctx context.Context, username string) error
	WorkerURL(username, password string) string
}

// ICredentialCipher protects a pending password. The ciphertext is bound to
// its tenant.
type ICredentialCipher interface {
	Seal(tenant.TenantID, string) ([]byte, error)
	Open(tenant.TenantID, []byte) (string, error)
}
