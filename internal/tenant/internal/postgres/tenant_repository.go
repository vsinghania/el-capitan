// Package postgres persists administrative tenant identities.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

type tenantRecord struct {
	ID                  string
	Name                string
	Status              string
	CreatedAt           time.Time
	BrokerManaged       bool
	BrokerUsername      *string
	CredentialsIssuedAt *time.Time
	ChangePending       bool
}

func (record tenantRecord) value() tenant.Tenant {
	value := tenant.Tenant{
		ID:        tenant.TenantID(record.ID),
		Name:      record.Name,
		Status:    tenant.Status(record.Status),
		CreatedAt: record.CreatedAt.UTC(),
	}
	if !record.BrokerManaged {
		return value
	}
	value.Broker = &tenant.BrokerAccount{Username: record.BrokerUsername, ChangePending: record.ChangePending}
	if record.CredentialsIssuedAt != nil {
		value.Broker.CredentialsIssuedAt = new(record.CredentialsIssuedAt.UTC())
	}
	return value
}

type repository struct{ database *gorm.DB }

func NewRepository(database *gorm.DB) *repository {
	return &repository{database: database}
}

var _ tenant.ITenantRepository = (*repository)(nil)

func (repository *repository) Get(ctx context.Context, id tenant.TenantID) (tenant.Tenant, error) {
	return getTenant(repository.database.WithContext(ctx), id)
}

func getTenant(database *gorm.DB, id tenant.TenantID) (tenant.Tenant, error) {
	var record tenantRecord
	err := tenants(database).Where("t.id = ?", id).Take(&record).Error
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
	err := tenants(repository.database.WithContext(ctx)).
		Where("t.id > ?", query.After).Order("t.id").Limit(query.Limit).Find(&records).Error
	if err != nil {
		return nil, storageError("list tenants", err)
	}
	items := make([]tenant.Tenant, 0, len(records))
	for _, record := range records {
		items = append(items, record.value())
	}
	return items, nil
}

func (repository *repository) ChangeStatus(ctx context.Context, id tenant.TenantID, status tenant.Status) (tenant.Tenant, error) {
	var changed tenant.Tenant
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// This lock conflicts with the share lock that every admission holds, so
		// a committed suspension has no admission still in progress.
		var current tenant.Status
		err := tx.Raw("SELECT status FROM tenants WHERE id = ? FOR NO KEY UPDATE", id).Row().Scan(&current)
		if errors.Is(err, sql.ErrNoRows) {
			return tenant.ErrNotFound
		}
		if err != nil {
			return err
		}
		if current == tenant.StatusProvisioning {
			return tenant.ErrProvisioning
		}
		if current != status {
			if err := tx.Exec("UPDATE tenants SET status = ? WHERE id = ?", status, id).Error; err != nil {
				return err
			}
		}
		changed, err = getTenant(tx, id)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return tenant.Tenant{}, storageError("change tenant status", err)
	}
	return changed, nil
}

func tenants(database *gorm.DB) *gorm.DB {
	return database.Table("tenants t").
		Select(`t.id, t.name, t.status, t.created_at, b.tenant_id IS NOT NULL AS broker_managed,
			b.current_username AS broker_username, b.credentials_issued_at, COALESCE(b.change_pending, false) AS change_pending`).
		Joins("LEFT JOIN tenant_broker_accounts b ON b.tenant_id = t.id")
}

func storageError(operation string, err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, tenant.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
