//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	migrationdb "github.com/golang-migrate/migrate/v4/database"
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

func TestConsolidatedBaselineRejectsLegacyDatabaseWithoutChangingIt(t *testing.T) {
	database, options := postgrestest.New(t, false)
	if err := database.ORM().Exec(`
        CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
        INSERT INTO schema_migrations VALUES (6, false);
        CREATE TABLE jobs (id TEXT PRIMARY KEY);
        INSERT INTO jobs VALUES ('legacy-job');
    `).Error; err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("legacy schema was accepted: %v", err)
	}
	var unchanged bool
	if err := database.ORM().Raw(`
        SELECT EXISTS (SELECT 1 FROM jobs WHERE id = 'legacy-job')
           AND EXISTS (SELECT 1 FROM schema_migrations WHERE version = 6 AND NOT dirty)
    `).Scan(&unchanged).Error; err != nil || !unchanged {
		t.Fatalf("legacy schema changed: %t, %v", unchanged, err)
	}
}
