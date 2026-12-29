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
	// RotateBrokerCredentials returns the URL of a new broker user after the
	// previous user was deleted and its connections are closed.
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
	// RecordCandidate stores the attempt's username as pending before the first
	// write to it, so a later attempt can delete the user. It fails while another
	// username is pending.
	RecordCandidate(context.Context, Attempt) error
	// ForgetCandidate clears the attempt's PendingUsername after that user was
	// deleted.
	ForgetCandidate(context.Context, Attempt) error
	// CompleteCreation makes the attempt's pending user current, issues the
	// initial key and activates the tenant.
	CompleteCreation(ctx context.Context, attempt Attempt, initialKeyName string) (tenant.Tenant, authentication.IssuedKey, error)
	// CompleteRotation makes the attempt's pending user current. The previous one
	// must be revoked.
	CompleteRotation(context.Context, Attempt) error
	// ReleaseAttempt ends the lease early. The change stays pending.
	ReleaseAttempt(context.Context, Attempt) error
}

// IBrokerAdministrator changes RabbitMQ users with a management identity.
type IBrokerAdministrator interface {
	// CheckWorkerQueuePolicy verifies that the deployment's policy applies to every
	// ready queue, including those that tenants declare later.
	CheckWorkerQueuePolicy(context.Context) error
	// CreateUser writes a new user and its permissions, then reads both back. It
	// returns nil only when every write was confirmed, and fails if the user
	// already exists.
	CreateUser(context.Context, BrokerUser) error
	// DeleteUser succeeds when the user does not exist. It ignores connections,
	// so use it only for a user whose password nobody received.
	DeleteUser(ctx context.Context, username string) error
	// RevokeUser deletes the user and returns nil only when no connection of it
	// remains.
	RevokeUser(ctx context.Context, username string) error
	WorkerURL(username, password string) string
}
