// Package postgres stores schedules and coordinates scheduler replicas with row locks.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"time"

	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/admission"
	"gorm.io/gorm"
)

const scheduleColumns = `
	s.id, s.tenant_id, s.name, d.name AS definition_name, s.workflow_version, s.schedule_type,
	s.cron_expression, s.timezone, s.overlap_policy, s.misfire_policy, s.interval_ms, s.initial_delay_ms, s.run_at,
	s.status, s.starts_at, s.ends_at, s.activated_at, s.next_run_at, s.last_run_id, s.last_error,
	s.retry_at, s.trigger_failure_count, s.created_at, s.updated_at
`

// duePredicate selects schedules of active tenants whose due time and retry
// backoff have passed. Run admission checks the tenant again under a lock.
// GREATEST ignores NULL and matches the workflow_schedules_due index.
const duePredicate = `
	s.status = 'active'
	AND s.next_run_at IS NOT NULL
	AND GREATEST(s.next_run_at, s.retry_at) <= statement_timestamp()
	AND (s.ends_at IS NULL OR s.ends_at > statement_timestamp())
	AND EXISTS (SELECT 1 FROM tenants t WHERE t.id = s.tenant_id AND t.status = 'active')
`

type repository struct {
	database     *gorm.DB
	newRunWriter NewRunWriter
}

func NewRepository(database *gorm.DB) schedule.IScheduleRepository {
	return &repository{database: database}
}

func NewSchedulerRepository(database *gorm.DB, newRunWriter NewRunWriter) schedule.ISchedulerRepository {
	return &repository{database: database, newRunWriter: newRunWriter}
}

func (repository *repository) FindCreation(ctx context.Context, owner tenant.TenantContext, creationKey string) (schedule.Schedule, string, bool, error) {
	return findCreation(repository.database.WithContext(ctx), owner, creationKey)
}

func findCreation(database *gorm.DB, owner tenant.TenantContext, creationKey string) (schedule.Schedule, string, bool, error) {
	var row scheduleRecord
	err := schedules(database).Select(scheduleColumns+", s.input, s.creation_fingerprint").
		Where("s.tenant_id = ? AND s.creation_key = ?", owner.TenantID, creationKey).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return schedule.Schedule{}, "", false, nil
	}
	if err != nil {
		return schedule.Schedule{}, "", false, persistenceError("find schedule creation", err)
	}
	return row.schedule(), row.CreationFingerprint, true, nil
}

func (repository *repository) Create(ctx context.Context, owner tenant.TenantContext, creation schedule.Creation, build func(time.Time) (schedule.Schedule, error)) (schedule.Schedule, string, bool, error) {
	var result schedule.Schedule
	fingerprint := creation.Fingerprint
	created := false
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		if err := lockTenantSchedules(tx, owner.TenantID); err != nil {
			return err
		}
		existing, stored, found, err := findCreation(tx, owner, creation.Key)
		if err != nil {
			return err
		}
		if found {
			result, fingerprint = existing, stored
			return nil
		}
		if err := checkTenantLimit(tx, owner.TenantID, creation.MaxPerTenant); err != nil {
			return err
		}
		now, err := readClock(tx)
		if err != nil {
			return err
		}
		if result, err = build(now); err != nil {
			return err
		}
		result.CreatedAt, result.UpdatedAt = now, now
		created = true
		return insertSchedule(tx, creation, result)
	})
	if err != nil {
		return schedule.Schedule{}, "", false, persistenceError("create schedule", err)
	}
	return result, fingerprint, created, nil
}

// lockTenantSchedules serializes creation for one active tenant. Its mode does
// not conflict with the key-share locks taken by ordinary foreign-key checks.
func lockTenantSchedules(tx *gorm.DB, owner tenant.TenantID) error {
	var status tenant.Status
	if err := tx.Raw("SELECT status FROM tenants WHERE id = ? FOR NO KEY UPDATE", owner).Row().Scan(&status); err != nil {
		return err
	}
	return status.RequireActive()
}

func checkTenantLimit(tx *gorm.DB, owner tenant.TenantID, limit int) error {
	var count int
	if err := tx.Raw("SELECT count(*) FROM workflow_schedules WHERE tenant_id = ?", owner).Row().Scan(&count); err != nil {
		return err
	}
	if count >= limit {
		return schedule.ErrLimitReached
	}
	return nil
}

func insertSchedule(tx *gorm.DB, creation schedule.Creation, item schedule.Schedule) error {
	var definitionID string
	err := tx.Raw("SELECT id FROM workflow_definitions WHERE tenant_id = ? AND name = ?",
		item.TenantID, item.Definition.Name).Row().Scan(&definitionID)
	if err != nil {
		return err
	}
	columns := map[string]any{
		"id":                     item.ID,
		"tenant_id":              item.TenantID,
		"creation_key":           creation.Key,
		"creation_fingerprint":   creation.Fingerprint,
		"workflow_definition_id": definitionID,
		"schedule_type":          item.Type,
		"created_at":             item.CreatedAt,
	}
	maps.Copy(columns, mutableColumns(item))
	return tx.Table("workflow_schedules").Create(columns).Error
}

func (repository *repository) Get(ctx context.Context, key schedule.Key) (schedule.Schedule, error) {
	item, err := loadSchedule(repository.database.WithContext(ctx), key)
	if err != nil {
		return schedule.Schedule{}, persistenceError("get schedule", err)
	}
	return item, nil
}

func (repository *repository) GetDue(ctx context.Context, key schedule.Key) (schedule.Schedule, error) {
	item, err := loadSchedule(repository.database.WithContext(ctx).Where(duePredicate), key)
	if err != nil {
		return schedule.Schedule{}, persistenceError("get due schedule", err)
	}
	return item, nil
}

func loadSchedule(database *gorm.DB, key schedule.Key) (schedule.Schedule, error) {
	var row scheduleRecord
	err := schedules(database).Select(scheduleColumns+", s.input").
		Where("s.tenant_id = ? AND s.id = ?", key.TenantID, key.ID).Take(&row).Error
	return row.schedule(), err
}

func (repository *repository) List(ctx context.Context, owner tenant.TenantContext, query schedule.Query) ([]schedule.Schedule, error) {
	var rows []scheduleRecord
	err := schedules(repository.database.WithContext(ctx)).Select(scheduleColumns).
		Where("s.tenant_id = ? AND s.id > ?", owner.TenantID, query.AfterID).
		Order("s.id").Limit(query.Limit).Find(&rows).Error
	if err != nil {
		return nil, persistenceError("list schedules", err)
	}
	items := make([]schedule.Schedule, 0, len(rows))
	for _, row := range rows {
		items = append(items, row.schedule())
	}
	return items, nil
}

func (repository *repository) Change(ctx context.Context, key schedule.Key, transition schedule.Transition) (schedule.Schedule, error) {
	var result schedule.Schedule
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		if err := admission.RequireActive(tx, key.TenantID); err != nil {
			return err
		}
		locked, err := lockSchedule(tx, key, "FOR UPDATE")
		if err != nil {
			return err
		}
		if !locked {
			return gorm.ErrRecordNotFound
		}
		result, _, err = repository.applyTransition(ctx, tx, key, transition)
		return err
	})
	if err != nil {
		return schedule.Schedule{}, persistenceError("change schedule", err)
	}
	return result, nil
}

func (repository *repository) TryChange(ctx context.Context, key schedule.Key, transition schedule.Transition) (bool, error) {
	return repository.tryChange(ctx, key, transition, nil)
}

// TryTrigger locks the tenant before the schedule, as the schedule API does.
func (repository *repository) TryTrigger(ctx context.Context, key schedule.Key, transition schedule.Transition) (bool, error) {
	return repository.tryChange(ctx, key, transition, admission.RequireActive)
}

// tryChange runs the optional tenant check before it locks the schedule.
func (repository *repository) tryChange(ctx context.Context, key schedule.Key, transition schedule.Transition, checkTenant func(*gorm.DB, tenant.TenantID) error) (bool, error) {
	var changed bool
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		if checkTenant != nil {
			if err := checkTenant(tx, key.TenantID); err != nil {
				return err
			}
		}
		locked, err := lockSchedule(tx, key, "FOR UPDATE SKIP LOCKED")
		if err != nil || !locked {
			return err
		}
		_, changed, err = repository.applyTransition(ctx, tx, key, transition)
		return err
	})
	if err != nil {
		return false, persistenceError("process schedule", err)
	}
	return changed, nil
}

func lockSchedule(tx *gorm.DB, key schedule.Key, lock string) (bool, error) {
	var id string
	err := tx.Raw("SELECT id FROM workflow_schedules WHERE tenant_id = ? AND id = ? "+lock, key.TenantID, key.ID).Row().Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// applyTransition requires the schedule's lock. It reads the row and clock
// after acquiring that lock so a wait cannot leave a stale decision.
func (repository *repository) applyTransition(ctx context.Context, tx *gorm.DB, key schedule.Key, transition schedule.Transition) (schedule.Schedule, bool, error) {
	current, err := loadSchedule(tx, key)
	if err != nil {
		return schedule.Schedule{}, false, err
	}
	now, err := readClock(tx)
	if err != nil {
		return schedule.Schedule{}, false, err
	}
	locked := &transaction{database: tx, current: current}
	if repository.newRunWriter != nil {
		locked.runs = repository.newRunWriter(tx)
	}
	next, changed, err := transition(ctx, locked, current, now)
	if err != nil || !changed {
		return current, false, err
	}
	next.UpdatedAt = now
	next.RetryAt, next.FailureCount = nil, 0
	err = tx.Table("workflow_schedules").Where("tenant_id = ? AND id = ?", key.TenantID, key.ID).
		Updates(mutableColumns(next)).Error
	return next, true, err
}

func (repository *repository) Delete(ctx context.Context, key schedule.Key) error {
	err := repository.inTransaction(ctx, func(tx *gorm.DB) error {
		if err := admission.RequireActive(tx, key.TenantID); err != nil {
			return err
		}
		deleted := tx.Exec("DELETE FROM workflow_schedules WHERE tenant_id = ? AND id = ?", key.TenantID, key.ID)
		if deleted.Error == nil && deleted.RowsAffected == 0 {
			return schedule.ErrNotFound
		}
		return deleted.Error
	})
	if err != nil {
		return persistenceError("delete schedule", err)
	}
	return nil
}

func (repository *repository) DiscoverDue(ctx context.Context, limit int) ([]schedule.Key, error) {
	// A deferred schedule sorts by its retry time, so it cannot hold its place
	// ahead of healthy schedules.
	return repository.selectKeys(ctx, "discover due schedules", `
		SELECT s.tenant_id, s.id
		FROM workflow_schedules s
		WHERE `+duePredicate+`
		ORDER BY GREATEST(s.next_run_at, s.retry_at), s.id
		LIMIT ?
	`, limit)
}

func (repository *repository) DiscoverFinished(ctx context.Context, limit int) ([]schedule.Key, error) {
	return repository.selectKeys(ctx, "discover finished schedule runs", `
		SELECT s.tenant_id, s.id
		FROM workflow_schedules s
		JOIN workflow_runs r ON (r.tenant_id, r.id) = (s.tenant_id, s.last_run_id)
		WHERE s.status = 'active'
		    AND s.next_run_at IS NULL
		    AND r.status <> 'running'
		ORDER BY r.finished_at, s.id
		LIMIT ?
	`, limit)
}

func (repository *repository) ExpireEnded(ctx context.Context, limit int) ([]schedule.Key, error) {
	return repository.selectKeys(ctx, "expire ended schedules", `
		UPDATE workflow_schedules s
		SET status = 'expired', next_run_at = NULL, retry_at = NULL, trigger_failure_count = 0,
		    updated_at = clock_timestamp()
		FROM (
		    SELECT id
		    FROM workflow_schedules
		    WHERE status <> 'expired' AND ends_at <= statement_timestamp()
		    ORDER BY ends_at, id
		    LIMIT ?
		    FOR UPDATE SKIP LOCKED
		) ended
		WHERE s.id = ended.id
		RETURNING s.tenant_id, s.id
	`, limit)
}

func (repository *repository) selectKeys(ctx context.Context, operation, query string, limit int) ([]schedule.Key, error) {
	var rows []struct {
		TenantID tenant.TenantID
		ID       string
	}
	if err := repository.database.WithContext(ctx).Raw(query, limit).Scan(&rows).Error; err != nil {
		return nil, persistenceError(operation, err)
	}
	keys := make([]schedule.Key, 0, len(rows))
	for _, row := range rows {
		keys = append(keys, schedule.Key{TenantID: row.TenantID, ID: row.ID})
	}
	return keys, nil
}

func (repository *repository) DeferTrigger(ctx context.Context, attempted schedule.Schedule, delay time.Duration) (bool, error) {
	// Every saved transition replaces updated_at and every deferral raises the
	// failure count. After a lock wait PostgreSQL checks both again, so only the
	// first failure of one attempted state can record its backoff.
	deferred := repository.database.WithContext(ctx).Exec(`
		UPDATE workflow_schedules
		SET retry_at = clock_timestamp() + (? * interval '1 millisecond'),
		    trigger_failure_count = trigger_failure_count + 1
		WHERE tenant_id = ? AND id = ? AND status = 'active' AND next_run_at = ?
		    AND updated_at = ? AND trigger_failure_count = ?
	`, delay.Milliseconds(), attempted.TenantID, attempted.ID, attempted.NextRunAt,
		attempted.UpdatedAt, attempted.FailureCount)
	if deferred.Error != nil {
		return false, persistenceError("defer schedule trigger", deferred.Error)
	}
	return deferred.RowsAffected != 0, nil
}

func (repository *repository) CountActive(ctx context.Context) (int, error) {
	var count int
	err := repository.database.WithContext(ctx).
		Raw("SELECT count(*) FROM workflow_schedules WHERE status = 'active'").Row().Scan(&count)
	if err != nil {
		return 0, persistenceError("count active schedules", err)
	}
	return count, nil
}

// inTransaction uses read committed so statements after a lock wait observe
// the state left by the transaction that held it.
func (repository *repository) inTransaction(ctx context.Context, operation func(*gorm.DB) error) error {
	return repository.database.WithContext(ctx).Transaction(operation, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func schedules(database *gorm.DB) *gorm.DB {
	return database.Table("workflow_schedules s").
		Joins("JOIN workflow_definitions d ON (d.tenant_id, d.id) = (s.tenant_id, s.workflow_definition_id)")
}

func readClock(tx *gorm.DB) (time.Time, error) {
	var now time.Time
	err := tx.Raw("SELECT clock_timestamp()").Row().Scan(&now)
	return now.UTC(), err
}

func persistenceError(operation string, err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return schedule.ErrNotFound
	}
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, schedule.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
