package tenant

import (
	"context"
	"errors"
)

type tenantService struct {
	repository ITenantRepository
}

func NewService(repository ITenantRepository) (IService, error) {
	if repository == nil {
		return nil, errors.New("tenant service requires storage")
	}
	return &tenantService{repository: repository}, nil
}

func (service *tenantService) Get(ctx context.Context, id TenantID) (Tenant, error) {
	if !id.Valid() {
		return Tenant{}, ErrInvalid
	}
	return service.repository.Get(ctx, id)
}

func (service *tenantService) List(ctx context.Context, query Query) (Page, error) {
	if query.Limit < 0 || query.Limit > 100 || query.After != "" && !query.After.Valid() {
		return Page{}, ErrInvalid
	}
	if query.Limit == 0 {
		query.Limit = 25
	}
	limit := query.Limit
	query.Limit++
	items, err := service.repository.List(ctx, query)
	if err != nil {
		return Page{}, err
	}
	page := Page{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfter = items[limit-1].ID
	}
	return page, nil
}

func (service *tenantService) ChangeStatus(ctx context.Context, id TenantID, status Status) (Tenant, error) {
	if !id.Valid() || id == SystemID || status != StatusActive && status != StatusSuspended {
		return Tenant{}, ErrInvalid
	}
	return service.repository.ChangeStatus(ctx, id, status)
}
