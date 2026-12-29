// Package provisioning creates tenants together with their RabbitMQ user and
// first API key, and rotates the RabbitMQ credentials.
package provisioning

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/vsinghania/el-capitan/internal/tenant"
)

// DefaultInitialKeyName names a tenant's first API key when a request omits it.
const DefaultInitialKeyName = "initial"

const brokerUsernamePrefix = "wfe-tenant-"

var (
	ErrInvalid             = errors.New("invalid provisioning request")
	ErrIdempotencyConflict = errors.New("idempotency key already has different content")
	ErrUnavailable         = errors.New("provisioning storage unavailable")

	// ErrInProgress means another attempt still holds the tenant's lease.
	ErrInProgress = errors.New("provisioning is already in progress")
	// ErrAttemptLost means the attempt's lease ended before it could commit.
	ErrAttemptLost = errors.New("provisioning attempt lost its lease")

	ErrBrokerNotConfigured = errors.New("broker provisioning is not configured")
	ErrBrokerUnavailable   = errors.New("broker management is unavailable")
	// ErrBrokerUserConflict means the broker already has an unrelated user with
	// the tenant's username.
	ErrBrokerUserConflict = errors.New("broker username belongs to an unrelated user")
	// ErrWorkerQueuePolicy means new ready queues would use an acknowledgement
	// timeout that is too short for the longest attempt.
	ErrWorkerQueuePolicy = errors.New("broker policy for worker ready queues is missing or too short")

	// ErrUnreadableCredential means the pending password was encrypted with
	// another key.
	ErrUnreadableCredential = errors.New("pending broker credential cannot be decrypted")
)

// IncompleteError reports a failed attempt on a reserved tenant. Repeating the
// request resumes it.
type IncompleteError struct {
	TenantID tenant.TenantID
	Cause    error
}

func (failure *IncompleteError) Error() string {
	return "tenant " + string(failure.TenantID) + ": " + failure.Cause.Error()
}

func (failure *IncompleteError) Unwrap() error { return failure.Cause }

type CreateRequest struct {
	IdempotencyKey string
	Name           string
	// InitialKeyName defaults to DefaultInitialKeyName.
	InitialKeyName string
}

func (request CreateRequest) fingerprint() string {
	digest := sha256.New()
	for _, field := range []string{request.Name, request.InitialKeyName} {
		digest.Write([]byte(field))
		digest.Write([]byte{0})
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// CreatedTenant carries the credentials only when this call activated the
// tenant. A replay returns the tenant and the initial key's ID.
type CreatedTenant struct {
	Tenant       tenant.Tenant
	Created      bool
	InitialKeyID string
	APIKey       string
	BrokerURL    string
}

// Attempt is the right to change one tenant's broker user until its lease ends.
type Attempt struct {
	ID       string
	TenantID tenant.TenantID
	Username string
	// Claimed means an earlier attempt already owned the username.
	Claimed bool
	// SealedPassword is shared by every attempt at the same change, so a late
	// write from a lost attempt cannot invalidate the returned password.
	SealedPassword []byte
}

// Reservation proposes an attempt. Storage keeps the username and password of
// an unfinished change instead of the proposed ones.
type Reservation struct {
	Attempt Attempt
	Lease   time.Duration
}

type CreationReservation struct {
	Reservation
	IdempotencyKey string
	Fingerprint    string
	Name           string
}

// BrokerUser is the complete desired state of a tenant's broker user.
type BrokerUser struct {
	TenantID tenant.TenantID
	Username string
	Password string
}

func brokerUsername(id tenant.TenantID) string {
	return brokerUsernamePrefix + string(id)
}
