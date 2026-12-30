// Package authentication owns independent tenant and operator API credentials.
package authentication

import (
	"crypto/sha256"
	"errors"
	"time"

	"github.com/vsinghania/el-capitan/internal/tenant"
)

type OperatorKeyID string

type OperatorIdentity struct {
	APIKeyID OperatorKeyID
}

// TenantIdentity is an authenticated tenant with its status at that moment.
// A key of a suspended tenant stays valid so accepted work can settle.
type TenantIdentity struct {
	tenant.TenantContext
	Status tenant.Status
	// CanReadBrokerCredentials is a right of the key, not of the tenant.
	CanReadBrokerCredentials bool
}

type KeyClass string

const (
	TenantKey   KeyClass = "wfe_tnt_"
	OperatorKey KeyClass = "wfe_adm_"
)

var (
	ErrUnauthorized = errors.New("invalid credentials")
	ErrInvalid      = errors.New("invalid credential request")
	ErrNotFound     = errors.New("credential or tenant not found")
	ErrUnavailable  = errors.New("credential storage unavailable")
)

type KeyMetadata struct {
	ID        string
	TenantID  tenant.TenantID
	Name      string
	CreatedAt time.Time
	ExpiresAt *time.Time
	RevokedAt *time.Time
	// CanReadBrokerCredentials is always false for operator keys.
	CanReadBrokerCredentials bool
}

// IssuedKey carries a one-time credential response. Metadata reads never return it.
type IssuedKey struct {
	Metadata KeyMetadata
	Token    string
}

type StoredKey struct {
	KeyMetadata
	SecretHash   [sha256.Size]byte
	Active       bool
	TenantStatus tenant.Status
}

type CreateKeyRequest struct {
	Name      string
	ExpiresAt *time.Time
	// CanReadBrokerCredentials lets a tenant key read the tenant's current broker
	// credentials. Operator keys cannot have it.
	CanReadBrokerCredentials bool
}

type KeyQuery struct {
	After string
	Limit int
}

type KeyPage struct {
	Items     []KeyMetadata
	NextAfter string
}
