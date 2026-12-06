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
