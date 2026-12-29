package workflow

type TenantStatus string

const (
	TenantActive TenantStatus = "active"
	// TenantSuspended rejects every client operation except GetCurrentTenant
	// with tenant_suspended. Workers keep settling accepted tasks.
	TenantSuspended TenantStatus = "suspended"
)

type CurrentTenant struct {
	ID     string       `json:"id"`
	Status TenantStatus `json:"status"`
}
