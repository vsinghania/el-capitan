// Package postgres persists credential metadata and one-way secret hashes.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/workflow-engine/internal/authentication"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/tenant"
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
	Active     bool `gorm:"->;-:migration"`
}

func (record credentialRecord) metadata() authentication.KeyMetadata {
	return authentication.KeyMetadata{
		ID: record.ID, TenantID: tenant.TenantID(record.TenantID), Name: record.Name,
		CreatedAt: record.CreatedAt.UTC(), ExpiresAt: utc(record.ExpiresAt), RevokedAt: utc(record.RevokedAt),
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
	query := repository.table(ctx, class).Where("id = ?", id)
	err := query.Select("*, revoked_at IS NULL AND (expires_at IS NULL OR expires_at > statement_timestamp()) AS active").
		Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return authentication.StoredKey{}, authentication.ErrNotFound
	}
	if err != nil {
		return authentication.StoredKey{}, storageError("read credential", err)
	}
	key := authentication.StoredKey{KeyMetadata: record.metadata(), Active: record.Active}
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
	}
	query := repository.table(ctx, class)
	if class == authentication.OperatorKey {
		query = query.Omit("TenantID")
	}
	if err := query.Create(&record).Error; err != nil {
		var failure *pgconn.PgError
		if errors.As(err, &failure) && failure.Code == "23503" {
			return authentication.KeyMetadata{}, authentication.ErrNotFound
		}
		return authentication.KeyMetadata{}, storageError("create credential", err)
	}
	return record.metadata(), nil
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
		fields = append(fields, "tenant_id")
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
