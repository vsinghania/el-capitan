// Package postgres persists administrative tenant identities.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type tenantRecord struct {
	ID        string `gorm:"primaryKey"`
	Name      string
	CreatedAt time.Time `gorm:"default:clock_timestamp()"`
}

func (tenantRecord) TableName() string { return "tenants" }

func (record tenantRecord) value() tenant.Tenant {
	return tenant.Tenant{ID: tenant.TenantID(record.ID), Name: record.Name, CreatedAt: record.CreatedAt.UTC()}
}

type repository struct{ database *gorm.DB }

func NewRepository(database *gorm.DB) *repository {
	return &repository{database: database}
}

func (repository *repository) Create(ctx context.Context, requested tenant.Tenant) (tenant.Tenant, error) {
	record := tenantRecord{ID: string(requested.ID), Name: requested.Name}
	result := repository.database.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "name"}}, DoNothing: true,
	}).Create(&record)
	if result.Error != nil {
		return tenant.Tenant{}, storageError("create tenant", result.Error)
	}
	if result.RowsAffected == 0 {
		return tenant.Tenant{}, tenant.ErrNameTaken
	}
	return record.value(), nil
}

func (repository *repository) Get(ctx context.Context, id tenant.TenantID) (tenant.Tenant, error) {
	var record tenantRecord
	err := repository.database.WithContext(ctx).Where("id = ?", id).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return tenant.Tenant{}, tenant.ErrNotFound
	}
	if err != nil {
		return tenant.Tenant{}, storageError("get tenant", err)
	}
	return record.value(), nil
}

func (repository *repository) List(ctx context.Context, query tenant.Query) ([]tenant.Tenant, error) {
	var records []tenantRecord
	err := repository.database.WithContext(ctx).Where("id > ?", query.After).Order("id").Limit(query.Limit).Find(&records).Error
	if err != nil {
		return nil, storageError("list tenants", err)
	}
	items := make([]tenant.Tenant, 0, len(records))
	for _, record := range records {
		items = append(items, record.value())
	}
	return items, nil
}

func storageError(operation string, err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, tenant.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
