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
	// ErrWorkerQueuePolicy means new ready queues would use an acknowledgement
	// timeout that is too short for the longest attempt.
	ErrWorkerQueuePolicy = errors.New("broker policy for worker ready queues is missing or too short")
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
//
// RabbitMQ cannot reject an outdated write, and a request that failed here may
// still take effect there. So each attempt creates its own user, and only an
// attempt whose writes were all confirmed returns credentials. A late write from
// any other attempt reaches a user whose password nobody received.
type Attempt struct {
	ID       string
	TenantID tenant.TenantID
	// CurrentUsername is the user issued last, or empty.
	CurrentUsername string
	// PendingUsername is the user of an earlier attempt that did not finish, or
	// empty.
	PendingUsername string
}

// Username is unique to the attempt and never used again. RabbitMQ checks a
// login's permissions by name when it opens the connection, so a login that
// started before its user was deleted cannot finish.
func (attempt Attempt) Username() string {
	return brokerUsernamePrefix + string(attempt.TenantID) + "." + attempt.ID
}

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

// BrokerUser is a broker user to create for a tenant.
type BrokerUser struct {
	TenantID tenant.TenantID
	Username string
	Password string
}
