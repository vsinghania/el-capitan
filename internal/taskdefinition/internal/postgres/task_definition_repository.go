// Package postgres persists task definitions and their immutable versions.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/admission"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type repository struct {
	database *gorm.DB
}

var _ taskdefinition.IDefinitionRepository = (*repository)(nil)

func NewRepository(database *gorm.DB) *repository {
	return &repository{database: database}
}

func (repository *repository) FindRegistration(ctx context.Context, owner tenant.TenantContext, key string) (taskdefinition.RegisteredVersion, bool, error) {
	var row versionView
	result := repository.versionViews(ctx, owner).Where("v.registration_key = ?", key).Take(&row)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return taskdefinition.RegisteredVersion{}, false, nil
	}
	if result.Error != nil {
		return taskdefinition.RegisteredVersion{}, false, persistenceError("find task definition registration", result.Error)
	}
	return taskdefinition.RegisteredVersion{Version: row.Record.contract(row.Name), Fingerprint: row.Record.RegistrationFingerprint}, true, nil
}

func (repository *repository) Register(ctx context.Context, owner tenant.TenantContext, registration taskdefinition.Registration) (taskdefinition.Version, error) {
	record := newVersionRecord(owner.TenantID, registration)
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		if err := admission.RequireActive(transaction, owner.TenantID); err != nil {
			return err
		}
		if err := allocateVersion(transaction, registration, &record); err != nil {
			return err
		}
		if registration.ExpectedVersion != 0 && record.Version != registration.ExpectedVersion {
			return taskdefinition.ErrUnexpectedVersion
		}
		result := transaction.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "registration_key"}},
			DoNothing: true,
		}).Create(&record)
		if result.Error != nil {
			return fmt.Errorf("insert immutable version: %w", result.Error)
		}
		if result.RowsAffected == 0 {
			return taskdefinition.ErrRegistrationConflict
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if errors.Is(err, taskdefinition.ErrRegistrationConflict) {
		return taskdefinition.Version{}, err
	}
	if err != nil {
		return taskdefinition.Version{}, persistenceError("register task definition", err)
	}
	return record.contract(registration.Version.Name), nil
}

func allocateVersion(transaction *gorm.DB, registration taskdefinition.Registration, record *versionRecord) error {
	if err := transaction.Exec(`
		INSERT INTO task_definitions (id, tenant_id, name)
		VALUES (?, ?, ?)
		ON CONFLICT (tenant_id, name) DO NOTHING
	`, registration.DefinitionID, record.TenantID, registration.Version.Name).Error; err != nil {
		return fmt.Errorf("ensure logical definition: %w", err)
	}
	// The UPDATE locks this name's logical row until commit. Both the counter
	// and a newly inserted logical row roll back if the version cannot commit.
	err := transaction.Raw(`
		UPDATE task_definitions
		SET latest_version = latest_version + 1, updated_at = clock_timestamp()
		WHERE tenant_id = ? AND name = ?
		RETURNING id, latest_version
	`, record.TenantID, registration.Version.Name).Row().Scan(&record.TaskDefinitionID, &record.Version)
	if err != nil {
		return fmt.Errorf("allocate task definition version: %w", err)
	}
	return nil
}

func (repository *repository) ListDefinitions(ctx context.Context, owner tenant.TenantContext, query taskdefinition.DefinitionQuery) ([]taskdefinition.Definition, error) {
	var records []definitionRecord
	result := repository.database.WithContext(ctx).
		Where("tenant_id = ? AND name > ?", owner.TenantID, query.AfterName).Order("name").Limit(query.Limit).Find(&records)
	if result.Error != nil {
		return nil, persistenceError("list task definitions", result.Error)
	}
	items := make([]taskdefinition.Definition, 0, len(records))
	for _, record := range records {
		items = append(items, taskdefinition.Definition{
			Owner: owner.TenantID, ID: record.ID, Name: record.Name, LatestVersion: record.LatestVersion,
		})
	}
	return items, nil
}

func (repository *repository) ListVersions(ctx context.Context, owner tenant.TenantContext, query taskdefinition.VersionQuery) ([]taskdefinition.VersionSummary, error) {
	var definition definitionRecord
	result := repository.database.WithContext(ctx).Select("id").Where("tenant_id = ? AND name = ?", owner.TenantID, query.Name).Take(&definition)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return nil, taskdefinition.ErrNotFound
	}
	if result.Error != nil {
		return nil, persistenceError("find task definition for version list", result.Error)
	}

	var records []versionRecord
	result = repository.database.WithContext(ctx).
		Select("id", "tenant_id", "task_definition_id", "version", "max_attempts", "max_suspensions", "attempt_timeout_ms", "task_timeout_ms",
			"retry_base_ms", "retry_cap_ms", "content_hash", "created_at").
		Where("tenant_id = ? AND task_definition_id = ? AND version > ?", owner.TenantID, definition.ID, query.AfterVersion).
		Order("version").Limit(query.Limit).Find(&records)
	if result.Error != nil {
		return nil, persistenceError("list task definition versions", result.Error)
	}
	items := make([]taskdefinition.VersionSummary, 0, len(records))
	for _, record := range records {
		items = append(items, record.summary(query.Name))
	}
	return items, nil
}

func (repository *repository) GetVersion(ctx context.Context, owner tenant.TenantContext, name string, version int64) (taskdefinition.Version, error) {
	var row versionView
	result := repository.versionViews(ctx, owner).Where("d.name = ? AND v.version = ?", name, version).Take(&row)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return taskdefinition.Version{}, taskdefinition.ErrNotFound
	}
	if result.Error != nil {
		return taskdefinition.Version{}, persistenceError("get task definition version", result.Error)
	}
	return row.Record.contract(row.Name), nil
}

func (repository *repository) versionViews(ctx context.Context, owner tenant.TenantContext) *gorm.DB {
	return repository.database.WithContext(ctx).Table("task_definition_versions v").
		Select("v.*, d.name").Joins("JOIN task_definitions d ON d.tenant_id = v.tenant_id AND d.id = v.task_definition_id").
		Where("v.tenant_id = ?", owner.TenantID)
}

func persistenceError(operation string, err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, taskdefinition.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
