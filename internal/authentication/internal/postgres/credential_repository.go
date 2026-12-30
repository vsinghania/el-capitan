// Package postgres persists credential metadata and one-way secret hashes.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

type credentialRecord struct {
	ID         string `gorm:"primaryKey"`
	TenantID   string
	Name       string
	SecretHash []byte
	CreatedAt  time.Time `gorm:"default:clock_timestamp()"`
	ExpiresAt  *time.Time
	RevokedAt  *time.Time
	// Only api_keys has this column.
	CanReadBrokerCredentials bool

	Active bool `gorm:"->;-:migration"`

	TenantStatus string `gorm:"->;-:migration"`
}

func (record credentialRecord) metadata() authentication.KeyMetadata {
	return authentication.KeyMetadata{
		ID: record.ID, TenantID: tenant.TenantID(record.TenantID), Name: record.Name,
		CreatedAt: record.CreatedAt.UTC(), ExpiresAt: utc(record.ExpiresAt), RevokedAt: utc(record.RevokedAt),
		CanReadBrokerCredentials: record.CanReadBrokerCredentials,
	}
}

func utc(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	return new(value.UTC())
}

type repository struct{ database *gorm.DB }

func NewRepository(database *gorm.DB) *repository {
	return &repository{database: database}
}

var _ authentication.ICredentialRepository = (*repository)(nil)

func (repository *repository) FindForAuthentication(ctx context.Context, class authentication.KeyClass, id string) (authentication.StoredKey, error) {
	var record credentialRecord
	columns := "*, revoked_at IS NULL AND (expires_at IS NULL OR expires_at > statement_timestamp()) AS active"
	if class == authentication.TenantKey {
		columns += ", (SELECT t.status FROM tenants t WHERE t.id = tenant_id) AS tenant_status"
	}
	err := repository.table(ctx, class).Where("id = ?", id).Select(columns).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return authentication.StoredKey{}, authentication.ErrNotFound
	}
	if err != nil {
		return authentication.StoredKey{}, storageError("read credential", err)
	}
	key := authentication.StoredKey{
		KeyMetadata: record.metadata(), Active: record.Active, TenantStatus: tenant.Status(record.TenantStatus),
	}
	if len(record.SecretHash) != len(key.SecretHash) {
		return authentication.StoredKey{}, errors.New("stored credential has an invalid hash")
	}
	copy(key.SecretHash[:], record.SecretHash)
	return key, nil
}

func (repository *repository) Create(ctx context.Context, class authentication.KeyClass, key authentication.StoredKey) (authentication.KeyMetadata, error) {
	record := credentialRecord{
		ID: key.ID, TenantID: string(key.TenantID), Name: key.Name,
		SecretHash: key.SecretHash[:], ExpiresAt: key.ExpiresAt,
		CanReadBrokerCredentials: key.CanReadBrokerCredentials,
	}
	if class == authentication.OperatorKey {
		if err := repository.table(ctx, class).Omit("TenantID", "CanReadBrokerCredentials").Create(&record).Error; err != nil {
			return authentication.KeyMetadata{}, storageError("create credential", err)
		}
		return record.metadata(), nil
	}
	if err := repository.requireProvisionedTenant(ctx, key.TenantID); err != nil {
		return authentication.KeyMetadata{}, err
	}
	if err := repository.table(ctx, class).Create(&record).Error; err != nil {
		return authentication.KeyMetadata{}, storageError("create credential", err)
	}
	return record.metadata(), nil
}

// requireProvisionedTenant needs no lock because a tenant never returns to
// provisioning and is never deleted. Suspended tenants can receive keys.
func (repository *repository) requireProvisionedTenant(ctx context.Context, owner tenant.TenantID) error {
	var status tenant.Status
	err := repository.database.WithContext(ctx).Raw("SELECT status FROM tenants WHERE id = ?", owner).Row().Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return authentication.ErrNotFound
	}
	if err != nil {
		return storageError("find credential owner", err)
	}
	if status == tenant.StatusProvisioning {
		return tenant.ErrProvisioning
	}
	return nil
}

func (repository *repository) List(ctx context.Context, class authentication.KeyClass, owner tenant.TenantID, query authentication.KeyQuery) ([]authentication.KeyMetadata, error) {
	database := repository.table(ctx, class).Where("id > ?", query.After)
	fields := []string{"id", "name", "created_at", "expires_at", "revoked_at"}
	if class == authentication.TenantKey {
		var exists bool
		err := repository.database.WithContext(ctx).
			Raw("SELECT EXISTS (SELECT 1 FROM tenants WHERE id = ?)", owner).Row().Scan(&exists)
		if err != nil {
			return nil, storageError("find credential owner", err)
		}
		if !exists {
			return nil, authentication.ErrNotFound
		}
		database = database.Where("tenant_id = ?", owner)
		fields = append(fields, "tenant_id", "can_read_broker_credentials")
	}

	var records []credentialRecord
	if err := database.Select(fields).Order("id").Limit(query.Limit).Find(&records).Error; err != nil {
		return nil, storageError("list credentials", err)
	}
	items := make([]authentication.KeyMetadata, 0, len(records))
	for _, record := range records {
		items = append(items, record.metadata())
	}
	return items, nil
}

func (repository *repository) Revoke(ctx context.Context, class authentication.KeyClass, owner tenant.TenantID, id string) error {
	query := repository.table(ctx, class).Where("id = ?", id)
	if owner != "" {
		query = query.Where("tenant_id = ?", owner)
	}
	result := query.UpdateColumn("revoked_at", gorm.Expr("COALESCE(revoked_at, clock_timestamp())"))
	if result.Error != nil {
		return storageError("revoke credential", result.Error)
	}
	if result.RowsAffected == 0 {
		return authentication.ErrNotFound
	}
	return nil
}

func (repository *repository) table(ctx context.Context, class authentication.KeyClass) *gorm.DB {
	if class == authentication.OperatorKey {
		return repository.database.WithContext(ctx).Table("operator_api_keys")
	}
	return repository.database.WithContext(ctx).Table("api_keys")
}

func storageError(operation string, err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, authentication.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
