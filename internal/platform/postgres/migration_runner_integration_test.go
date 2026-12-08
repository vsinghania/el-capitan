//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	migrationdb "github.com/golang-migrate/migrate/v4/database"
	pgxmigrate "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
)

func TestExplicitMigrationsAndSchemaCompatibility(t *testing.T) {
	database, options := postgrestest.New(t, false)
	if err := database.CheckSchema(t.Context()); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("unmigrated schema accepted: %v", err)
	}

	for range 2 {
		if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}

	var current struct{ Version uint }
	if err := database.ORM().WithContext(t.Context()).Table("schema_migrations").Take(&current).Error; err != nil {
		t.Fatal(err)
	}
	schemaVersion := current.Version

	result := database.ORM().WithContext(t.Context()).
		Table("schema_migrations").
		Where("version = ?", schemaVersion).
		Update("version", schemaVersion+1)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	if err := database.CheckSchema(t.Context()); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("newer schema accepted: %v", err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("migration accepted a newer schema: %v", err)
	}

	result = database.ORM().WithContext(t.Context()).
		Table("schema_migrations").
		Where("version = ?", schemaVersion+1).
		Updates(map[string]any{"version": schemaVersion, "dirty": true})
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	if err := database.CheckSchema(t.Context()); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("dirty schema accepted: %v", err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("migration silently repaired a dirty schema: %v", err)
	}
}

func TestMigrationLockWaitIsBounded(t *testing.T) {
	database, options := postgrestest.New(t, true)
	parsed, err := url.Parse(options.URL)
	if err != nil {
		t.Fatal("invalid integration URL")
	}
	lockID, err := migrationdb.GenerateAdvisoryLockId(
		strings.TrimPrefix(parsed.Path, "/"),
		parsed.Query().Get("search_path"),
		"schema_migrations",
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := database.ORM().DB()
	if err != nil {
		t.Fatal(err)
	}
	connection, err := pool.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()

	if _, err := connection.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		t.Fatal(err)
	}
	defer func() {
		unlockCtx, unlockCancel := context.WithTimeout(context.Background(), time.Second)
		defer unlockCancel()
		if _, err := connection.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", lockID); err != nil {
			t.Errorf("release migration test lock: %v", err)
		}
	}()

	startedAt := time.Now()
	if err := postgres.Migrate(ctx, options, 300*time.Millisecond); err == nil {
		t.Fatal("migration unexpectedly acquired another session's lock")
	}
	if elapsed := time.Since(startedAt); elapsed > 3*time.Second {
		t.Fatalf("migration lock wait exceeded bound: %s", elapsed)
	}
}

func TestExecutionMigrationPreservesPhaseTwoWork(t *testing.T) {
	database, options := postgrestest.New(t, false)
	source, err := iofs.New(os.DirFS("."), "migrations")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := database.ORM().DB()
	if err != nil {
		t.Fatal(err)
	}
	driver, err := pgxmigrate.WithInstance(pool, &pgxmigrate.Config{StatementTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := migrate.NewWithInstance("iofs", source, "pgx5", driver)
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	if err := runner.Migrate(2); err != nil {
		t.Fatal(err)
	}

	orm := database.ORM().WithContext(t.Context())
	err = orm.Exec(`
		INSERT INTO task_definitions (type, input_schema, output_schema, schema_hash)
		VALUES ('test.upgrade.v1', '{}', '{}', repeat('a', 64));

		INSERT INTO jobs (id, submission_key, fingerprint, correlation_id, status, created_at, updated_at)
		VALUES ('job-upgrade', 'job-key', repeat('b', 64), 'job-correlation', 'queued', now(), now());

		INSERT INTO tasks (id, job_id, type, input, status, max_attempts, attempt_timeout_ms, retry_base_ms, retry_cap_ms)
		VALUES ('task-upgrade', 'job-upgrade', 'test.upgrade.v1', '{"value":1}', 'queued', 3, 1000, 100, 1000);

		INSERT INTO outbox (id, task_id, task_type, created_at)
		VALUES ('dispatch-upgrade', 'task-upgrade', 'test.upgrade.v1', now());
	`).Error
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	var preserved bool
	err = orm.Raw(`
		SELECT EXISTS (
			SELECT 1
			FROM jobs
			JOIN tasks ON tasks.job_id = jobs.id
			JOIN outbox ON outbox.task_id = tasks.id
			WHERE jobs.id = 'job-upgrade' AND jobs.submission_key = 'job-key' AND jobs.status = 'queued'
			  AND tasks.id = 'task-upgrade' AND tasks.input = '{"value":1}'::jsonb
			  AND tasks.attempt_count = 0 AND tasks.result IS NULL AND tasks.error_code IS NULL
			  AND outbox.id = 'dispatch-upgrade' AND outbox.published_at IS NULL AND outbox.reservation_id IS NULL
		)
	`).Row().Scan(&preserved)
	if err != nil || !preserved {
		t.Fatalf("migration did not preserve phase 2 acceptance: %t, %v", preserved, err)
	}
}

func TestLifecycleMigrationPreservesPhaseThreeWork(t *testing.T) {
	database, options := postgrestest.New(t, false)
	source, err := iofs.New(os.DirFS("."), "migrations")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := database.ORM().DB()
	if err != nil {
		t.Fatal(err)
	}
	driver, err := pgxmigrate.WithInstance(pool, &pgxmigrate.Config{StatementTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := migrate.NewWithInstance("iofs", source, "pgx5", driver)
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	if err := runner.Migrate(3); err != nil {
		t.Fatal(err)
	}

	orm := database.ORM().WithContext(t.Context())
	if err := orm.Exec(`
		INSERT INTO task_definitions (type, input_schema, output_schema, schema_hash)
		VALUES ('test.lifecycle_upgrade.v1', '{}', '{}', repeat('a', 64));

		INSERT INTO jobs (id, submission_key, fingerprint, correlation_id, status, created_at, updated_at)
		SELECT 'job-' || state, 'key-' || state, repeat('b', 64), 'correlation-' || state, state, now(), now()
		FROM (VALUES ('queued'), ('running'), ('succeeded'), ('failed')) AS states(state);

		INSERT INTO tasks (id, job_id, type, input, status, max_attempts, attempt_timeout_ms, retry_base_ms, retry_cap_ms,
		                   attempt_count, result, error_code)
		SELECT 'task-' || status, id, 'test.lifecycle_upgrade.v1', '{"value":1}', status, 3, 120000, 1000, 30000,
		       CASE WHEN status = 'queued' THEN 0 ELSE 1 END,
		       CASE WHEN status = 'succeeded' THEN '{"sum":6}'::json END,
		       CASE WHEN status = 'failed' THEN 'handler_failed' END
		FROM jobs;

		INSERT INTO outbox (id, task_id, task_type, created_at, published_at)
		SELECT 'dispatch-' || status, id, type, now(), CASE WHEN status <> 'queued' THEN now() END
		FROM tasks;

		INSERT INTO attempts (id, task_id, dispatch_id, worker_id, request_id, number, fencing_token, status, started_at,
		                      deadline_at, finished_at, error_code, completion_fingerprint)
		SELECT 'attempt-' || status, id, 'dispatch-' || status, 'legacy-worker', 'legacy-request', 1, 1, status,
		       now() - interval '1 second', now() + interval '119 seconds',
		       CASE WHEN status <> 'running' THEN now() END,
		       error_code, CASE WHEN status <> 'running' THEN repeat('c', 64) END
		FROM tasks WHERE status <> 'queued';
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}

	var preserved int
	err = orm.Raw(`
		SELECT count(*) FROM jobs j JOIN tasks t ON t.job_id = j.id
		JOIN outbox o ON o.task_id = t.id AND o.id = t.current_dispatch_id
		JOIN legacy_task_definitions d ON d.type = t.type AND d.type = o.task_type
		LEFT JOIN attempts a ON a.task_id = t.id
		WHERE t.status = j.status AND j.submission_key = 'key-' || j.status
		  AND t.input = '{"value":1}'::jsonb AND t.max_attempts = 3 AND t.next_eligible_at IS NULL
		  AND o.id = 'dispatch-' || j.status AND o.last_confirmed_at IS NOT DISTINCT FROM o.published_at
		  AND CASE j.status
		    WHEN 'queued' THEN a.id IS NULL AND o.claimed_at IS NULL AND t.attempt_count = 0
		    WHEN 'running' THEN a.lease_expires_at = a.deadline_at AND a.last_heartbeat_at IS NULL
		      AND a.finished_at IS NULL AND a.started_at = o.claimed_at
		    WHEN 'succeeded' THEN t.result::jsonb = '{"sum":6}'::jsonb AND a.completion_fingerprint = repeat('c', 64)
		    WHEN 'failed' THEN t.error_code = 'handler_failed' AND a.error_code = 'handler_failed'
		  END
	`).Row().Scan(&preserved)
	if err != nil || preserved != 4 {
		t.Fatalf("migration preserved %d Phase 3 rows, want 4: %v", preserved, err)
	}
	var dynamicDefinitions int
	if err := orm.Raw("SELECT count(*) FROM task_definitions").Row().Scan(&dynamicDefinitions); err != nil || dynamicDefinitions != 0 {
		t.Fatalf("legacy migration seeded the dynamic registry: %d, %v", dynamicDefinitions, err)
	}
	if err := orm.Exec("UPDATE tasks SET current_dispatch_id = 'dispatch-running' WHERE id = 'task-queued'").Error; err == nil {
		t.Fatal("migration allowed a dispatch belonging to a different task")
	}
}
