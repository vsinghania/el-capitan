// Package postgres stores provisioning progress and serializes attempts across
// engine replicas with leases.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

// errCreationRaced means another request reserved the same key first.
var errCreationRaced = errors.New("tenant creation was reserved concurrently")

// NewKeyService issues API keys inside a provisioning transaction.
type NewKeyService func(*gorm.DB) (authentication.ITenantKeyService, error)

// NewTenantReader reads tenants inside a provisioning transaction.
type NewTenantReader func(*gorm.DB) (tenant.IService, error)

type creationRecord struct {
	Fingerprint  string
	TenantID     tenant.TenantID
	InitialKeyID *string
}

type accountRecord struct {
	Username        string
	Claimed         bool
	PendingPassword []byte
	Leased          bool
}

type repository struct {
	database   *gorm.DB
	newKeys    NewKeyService
	newTenants NewTenantReader
}

func NewRepository(database *gorm.DB, newKeys NewKeyService, newTenants NewTenantReader) provisioning.IProvisioningRepository {
	return &repository{database: database, newKeys: newKeys, newTenants: newTenants}
}

func (repository *repository) FindCreation(ctx context.Context, idempotencyKey, fingerprint string) (provisioning.CreatedTenant, bool, error) {
	var existing provisioning.CreatedTenant
	var completed bool
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		record, found, err := findCreation(tx, idempotencyKey, fingerprint)
		if err != nil || !found || record.InitialKeyID == nil {
			return err
		}
		completed = true
		existing, err = repository.completedCreation(ctx, tx, record)
		return err
	})
	if err != nil {
		return provisioning.CreatedTenant{}, false, persistenceError("find tenant creation", err)
	}
	return existing, completed, nil
}

func (repository *repository) BeginCreation(ctx context.Context, reservation provisioning.CreationReservation) (provisioning.Attempt, provisioning.CreatedTenant, bool, error) {
	attempt, existing, completed, err := repository.beginCreation(ctx, reservation)
	if errors.Is(err, errCreationRaced) {
		// The rollback removed this request's tenant. The committed reservation
		// is visible to the next transaction.
		attempt, existing, completed, err = repository.beginCreation(ctx, reservation)
	}
	if err != nil {
		return provisioning.Attempt{}, provisioning.CreatedTenant{}, false, persistenceError("reserve tenant creation", err)
	}
	return attempt, existing, completed, nil
}

func (repository *repository) beginCreation(ctx context.Context, reservation provisioning.CreationReservation) (provisioning.Attempt, provisioning.CreatedTenant, bool, error) {
	attempt := reservation.Attempt
	var existing provisioning.CreatedTenant
	var completed bool
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		record, found, err := findCreation(tx, reservation.IdempotencyKey, reservation.Fingerprint)
		if err != nil {
			return err
		}
		if !found {
			return insertCreation(tx, reservation)
		}
		attempt.TenantID = record.TenantID
		account, err := lockAccount(tx, record.TenantID)
		if err != nil {
			return err
		}
		// The previous owner may have finished while this request waited.
		record, _, err = findCreation(tx, reservation.IdempotencyKey, reservation.Fingerprint)
		if err != nil {
			return err
		}
		if record.InitialKeyID != nil {
			completed = true
			existing, err = repository.completedCreation(ctx, tx, record)
			return err
		}
		attempt, err = acquireLease(tx, account, attempt, reservation.Lease)
		return err
	})
	return attempt, existing, completed, err
}

func findCreation(tx *gorm.DB, idempotencyKey, fingerprint string) (creationRecord, bool, error) {
	var record creationRecord
	err := tx.Table("tenant_creations").Where("idempotency_key = ?", idempotencyKey).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return creationRecord{}, false, nil
	}
	if err != nil {
		return creationRecord{}, false, err
	}
	if record.Fingerprint != fingerprint {
		return creationRecord{}, false, provisioning.ErrIdempotencyConflict
	}
	return record, true, nil
}

func insertCreation(tx *gorm.DB, reservation provisioning.CreationReservation) error {
	attempt := reservation.Attempt
	inserted := tx.Exec(`
		INSERT INTO tenants (id, name, status)
		VALUES (?, ?, 'provisioning')
		ON CONFLICT (name) DO NOTHING
	`, attempt.TenantID, reservation.Name)
	if inserted.Error != nil {
		return inserted.Error
	}
	if inserted.RowsAffected == 0 {
		// A concurrent request with this key may own the name.
		_, found, err := findCreation(tx, reservation.IdempotencyKey, reservation.Fingerprint)
		if err != nil {
			return err
		}
		if found {
			return errCreationRaced
		}
		return tenant.ErrNameTaken
	}
	inserted = tx.Exec(`
		INSERT INTO tenant_creations (idempotency_key, fingerprint, tenant_id)
		VALUES (?, ?, ?)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, reservation.IdempotencyKey, reservation.Fingerprint, attempt.TenantID)
	if inserted.Error != nil {
		return inserted.Error
	}
	if inserted.RowsAffected == 0 {
		return errCreationRaced
	}
	if err := insertAccount(tx, attempt); err != nil {
		return err
	}
	return startLease(tx, attempt, reservation.Lease)
}

func (repository *repository) completedCreation(ctx context.Context, tx *gorm.DB, record creationRecord) (provisioning.CreatedTenant, error) {
	value, err := repository.readTenant(ctx, tx, record.TenantID)
	return provisioning.CreatedTenant{Tenant: value, InitialKeyID: *record.InitialKeyID}, err
}

func (repository *repository) readTenant(ctx context.Context, tx *gorm.DB, id tenant.TenantID) (tenant.Tenant, error) {
	tenants, err := repository.newTenants(tx)
	if err != nil {
		return tenant.Tenant{}, err
	}
	return tenants.Get(ctx, id)
}

func (repository *repository) BeginRotation(ctx context.Context, reservation provisioning.Reservation) (provisioning.Attempt, error) {
	attempt := reservation.Attempt
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		var status tenant.Status
		err := tx.Raw("SELECT status FROM tenants WHERE id = ?", attempt.TenantID).Row().Scan(&status)
		if errors.Is(err, sql.ErrNoRows) {
			return tenant.ErrNotFound
		}
		if err != nil {
			return err
		}
		if status == tenant.StatusProvisioning {
			return tenant.ErrProvisioning
		}
		// A tenant from before automatic provisioning has no account yet.
		if err := insertAccount(tx, attempt); err != nil {
			return err
		}
		account, err := lockAccount(tx, attempt.TenantID)
		if err != nil {
			return err
		}
		attempt, err = acquireLease(tx, account, attempt, reservation.Lease)
		return err
	})
	if err != nil {
		return provisioning.Attempt{}, persistenceError("reserve broker credential rotation", err)
	}
	return attempt, nil
}

func insertAccount(tx *gorm.DB, attempt provisioning.Attempt) error {
	return tx.Exec(`
		INSERT INTO tenant_broker_accounts (tenant_id, username)
		VALUES (?, ?)
		ON CONFLICT (tenant_id) DO NOTHING
	`, attempt.TenantID, attempt.Username).Error
}

// lockAccount reads the lease against PostgreSQL's clock after waiting for the
// row lock.
func lockAccount(tx *gorm.DB, owner tenant.TenantID) (accountRecord, error) {
	var id string
	err := tx.Raw("SELECT tenant_id FROM tenant_broker_accounts WHERE tenant_id = ? FOR UPDATE", owner).Row().Scan(&id)
	if err != nil {
		return accountRecord{}, err
	}
	var account accountRecord
	err = tx.Raw(`
		SELECT username, claimed_at IS NOT NULL AS claimed, pending_password,
		    COALESCE(attempt_expires_at > clock_timestamp(), false) AS leased
		FROM tenant_broker_accounts
		WHERE tenant_id = ?
	`, owner).Scan(&account).Error
	return account, err
}

func acquireLease(tx *gorm.DB, account accountRecord, attempt provisioning.Attempt, lease time.Duration) (provisioning.Attempt, error) {
	if account.Leased {
		return provisioning.Attempt{}, provisioning.ErrInProgress
	}
	attempt.Username, attempt.Claimed = account.Username, account.Claimed
	if len(account.PendingPassword) != 0 {
		attempt.SealedPassword = account.PendingPassword
	}
	return attempt, startLease(tx, attempt, lease)
}

func startLease(tx *gorm.DB, attempt provisioning.Attempt, lease time.Duration) error {
	return tx.Exec(`
		UPDATE tenant_broker_accounts
		SET attempt_id = ?, attempt_expires_at = clock_timestamp() + (? * interval '1 millisecond'),
		    pending_password = ?
		WHERE tenant_id = ?
	`, attempt.ID, lease.Milliseconds(), attempt.SealedPassword, attempt.TenantID).Error
}

func (repository *repository) ClaimUsername(ctx context.Context, attempt provisioning.Attempt) error {
	return repository.updateOwnedAccount(ctx, "claim broker username", attempt, "claimed_at = clock_timestamp()")
}

func (repository *repository) ReplacePassword(ctx context.Context, attempt provisioning.Attempt) error {
	return repository.updateOwnedAccount(ctx, "replace pending broker password", attempt, "pending_password = ?", attempt.SealedPassword)
}

func (repository *repository) CompleteRotation(ctx context.Context, attempt provisioning.Attempt) error {
	return repository.updateOwnedAccount(ctx, "complete broker credential rotation", attempt, issuedCredentials)
}

const issuedCredentials = `
	credentials_issued_at = clock_timestamp(), pending_password = NULL,
	attempt_id = NULL, attempt_expires_at = NULL
`

func (repository *repository) updateOwnedAccount(ctx context.Context, operation string, attempt provisioning.Attempt, changes string, values ...any) error {
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		return changeOwnedAccount(tx, attempt, changes, values...)
	})
	if err != nil {
		return persistenceError(operation, err)
	}
	return nil
}

// changeOwnedAccount rejects an attempt whose lease ended, even if no other
// attempt has started since.
func changeOwnedAccount(tx *gorm.DB, attempt provisioning.Attempt, changes string, values ...any) error {
	if _, err := lockAccount(tx, attempt.TenantID); err != nil {
		return err
	}
	changed := tx.Exec(`UPDATE tenant_broker_accounts SET `+changes+`
		WHERE tenant_id = ? AND attempt_id = ? AND attempt_expires_at > clock_timestamp()
	`, append(values, attempt.TenantID, attempt.ID)...)
	if changed.Error == nil && changed.RowsAffected == 0 {
		return provisioning.ErrAttemptLost
	}
	return changed.Error
}

func (repository *repository) CompleteCreation(ctx context.Context, attempt provisioning.Attempt, initialKeyName string) (tenant.Tenant, authentication.IssuedKey, error) {
	var activated tenant.Tenant
	var issued authentication.IssuedKey
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		if err := changeOwnedAccount(tx, attempt, issuedCredentials); err != nil {
			return err
		}
		changed := tx.Exec("UPDATE tenants SET status = 'active' WHERE id = ? AND status = 'provisioning'", attempt.TenantID)
		if changed.Error != nil {
			return changed.Error
		}
		if changed.RowsAffected == 0 {
			return provisioning.ErrAttemptLost
		}
		keys, err := repository.newKeys(tx)
		if err != nil {
			return err
		}
		issued, err = keys.CreateTenantKey(ctx, attempt.TenantID, authentication.CreateKeyRequest{Name: initialKeyName})
		if err != nil {
			return err
		}
		err = tx.Exec(`
			UPDATE tenant_creations SET initial_key_id = ?, completed_at = clock_timestamp()
			WHERE tenant_id = ?
		`, issued.Metadata.ID, attempt.TenantID).Error
		if err != nil {
			return err
		}
		activated, err = repository.readTenant(ctx, tx, attempt.TenantID)
		return err
	})
	if err != nil {
		return tenant.Tenant{}, authentication.IssuedKey{}, persistenceError("activate tenant", err)
	}
	return activated, issued, nil
}

func (repository *repository) ReleaseAttempt(ctx context.Context, attempt provisioning.Attempt) error {
	err := repository.database.WithContext(ctx).Exec(`
		UPDATE tenant_broker_accounts SET attempt_id = NULL, attempt_expires_at = NULL
		WHERE tenant_id = ? AND attempt_id = ?
	`, attempt.TenantID, attempt.ID).Error
	if err != nil {
		return persistenceError("release provisioning lease", err)
	}
	return nil
}

func (repository *repository) inTransaction(ctx context.Context, operation func(*gorm.DB) error) error {
	return repository.database.WithContext(ctx).Transaction(operation, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func persistenceError(operation string, err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, provisioning.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
