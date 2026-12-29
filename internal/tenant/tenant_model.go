// Package tenant owns stable tenant identities, their lifecycle and
// administrative discovery.
package tenant

import (
	"errors"
	"regexp"
	"time"
)

var (
	ErrInvalid     = errors.New("invalid tenant request")
	ErrNameTaken   = errors.New("tenant name already exists")
	ErrNotFound    = errors.New("tenant not found")
	ErrUnavailable = errors.New("tenant storage unavailable")
	// ErrProvisioning rejects an operation until the tenant is active.
	ErrProvisioning = errors.New("tenant provisioning is incomplete")
	// ErrSuspended rejects new work. Work accepted earlier still settles.
	ErrSuspended = errors.New("tenant is suspended")
)

var tenantName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type Status string

const (
	StatusProvisioning Status = "provisioning"
	StatusActive       Status = "active"
	StatusSuspended    Status = "suspended"
)

// RequireActive reports why a tenant with this status cannot start new work.
func (status Status) RequireActive() error {
	switch status {
	case StatusActive:
		return nil
	case StatusSuspended:
		return ErrSuspended
	default:
		return ErrProvisioning
	}
}

type Tenant struct {
	ID        TenantID
	Name      string
	Status    Status
	CreatedAt time.Time
	// Broker is nil when an operator manages the broker user by hand.
	Broker *BrokerAccount
}

// BrokerAccount describes a tenant's RabbitMQ user without its credentials.
type BrokerAccount struct {
	// Username and CredentialsIssuedAt are nil until the engine first issues credentials.
	Username            *string
	CredentialsIssuedAt *time.Time
	// ChangePending means a change started and did not finish. It may have
	// revoked the current user.
	ChangePending bool
}

type Query struct {
	After TenantID
	Limit int
}

type Page struct {
	Items     []Tenant
	NextAfter TenantID
}

// ValidName reports whether a new tenant can use the name.
func ValidName(name string) bool {
	return tenantName.MatchString(name) && name != string(SystemID) && name != string(MigrationID)
}
