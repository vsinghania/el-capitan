// Package tenant owns stable tenant identities and administrative discovery.
package tenant

import (
	"errors"
	"time"
)

var (
	ErrInvalid     = errors.New("invalid tenant request")
	ErrNameTaken   = errors.New("tenant name already exists")
	ErrNotFound    = errors.New("tenant not found")
	ErrUnavailable = errors.New("tenant storage unavailable")
)

type Tenant struct {
	ID        TenantID
	Name      string
	CreatedAt time.Time
}

type Query struct {
	After TenantID
	Limit int
}

type Page struct {
	Items     []Tenant
	NextAfter TenantID
}
