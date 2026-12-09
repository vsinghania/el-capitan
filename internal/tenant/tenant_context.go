package tenant

import "github.com/vsinghania/workflow-engine/internal/platform/identity"

type TenantID string
type APIKeyID string

const (
	SystemID    TenantID = "system"
	MigrationID TenantID = "phase1a"
)

// TenantContext identifies the owner and the credential that authenticated a
// tenant request. Trusted internal callers may leave APIKeyID empty.
type TenantContext struct {
	TenantID TenantID
	APIKeyID APIKeyID
}

func (id TenantID) Valid() bool {
	return identity.ValidDurableIdentifier(string(id))
}

func (scope TenantContext) Valid() bool {
	return scope.TenantID.Valid() &&
		(scope.APIKeyID == "" || identity.ValidDurableIdentifier(string(scope.APIKeyID))) &&
		(scope.TenantID != SystemID || scope.APIKeyID == "")
}

func (scope TenantContext) ValidExecutionTenant() bool {
	return scope.Valid() && scope.TenantID != SystemID
}
