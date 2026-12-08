package tenant

import "context"

type IService interface {
	Create(context.Context, string) (Tenant, error)
	Get(context.Context, TenantID) (Tenant, error)
	List(context.Context, Query) (Page, error)
}

type ITenantRepository interface {
	Create(context.Context, Tenant) (Tenant, error)
	Get(context.Context, TenantID) (Tenant, error)
	List(context.Context, Query) ([]Tenant, error)
}
