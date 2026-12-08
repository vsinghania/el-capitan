package tenant

import (
	"context"
	"errors"
	"regexp"
)

var tenantName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type tenantService struct {
	repository ITenantRepository
	newID      func() string
}

func NewService(repository ITenantRepository, newID func() string) (IService, error) {
	if repository == nil || newID == nil {
		return nil, errors.New("tenant service requires storage and an ID generator")
	}
	return &tenantService{repository: repository, newID: newID}, nil
}

func (service *tenantService) Create(ctx context.Context, name string) (Tenant, error) {
	if !tenantName.MatchString(name) || name == string(SystemID) || name == string(MigrationID) {
		return Tenant{}, ErrInvalid
	}
	id := TenantID(service.newID())
	if !id.Valid() || id == SystemID || id == MigrationID {
		return Tenant{}, errors.New("tenant ID generator returned an invalid ID")
	}
	return service.repository.Create(ctx, Tenant{ID: id, Name: name})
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
