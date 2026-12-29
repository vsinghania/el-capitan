package tenant

import "context"

// IService reads tenants and controls their access. The provisioning capability
// creates them.
type IService interface {
	Get(context.Context, TenantID) (Tenant, error)
	List(context.Context, Query) (Page, error)
	// ChangeStatus suspends or reactivates a tenant and can be repeated.
	ChangeStatus(context.Context, TenantID, Status) (Tenant, error)
}

type ITenantRepository interface {
	Get(context.Context, TenantID) (Tenant, error)
	List(context.Context, Query) ([]Tenant, error)
	// ChangeStatus waits for admissions that already checked the status.
	ChangeStatus(context.Context, TenantID, Status) (Tenant, error)
}
