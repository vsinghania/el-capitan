//go:build integration

package postgres_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	pgxmigrate "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/workflow-engine/internal/taskdefinition/factory"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

func TestTenantMigrationPreservesPhase1ARegistryAndReplay(t *testing.T) {
	database, _ := postgrestest.New(t, false)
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
	if err := runner.Migrate(5); err != nil {
		t.Fatal(err)
	}

	const input = `{"const":9.223372036854775807e18}`
	const output = "true"
	const name = "preserved.parse"
	timestamp := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	defaultPolicy := task.DefaultPolicy()
	contentHash := phase1AHash(t, name, input, output, defaultPolicy)
	fingerprint := phase1AHash(t, name, input, output, taskdefinition.PolicyOverrides{})
	ctx := t.Context()
	orm := database.ORM().WithContext(ctx)
	if err := orm.Exec(`
		INSERT INTO task_definitions (id, name, latest_version, created_at, updated_at)
		VALUES ('preserved-definition', ?, 2, ?, ?)
	`, name, timestamp, timestamp).Error; err != nil {
		t.Fatal(err)
	}
	if err := orm.Exec(`
		INSERT INTO task_definition_versions
			(id, task_definition_id, version, input_schema, output_schema, max_attempts, attempt_timeout_ms,
			 retry_base_ms, retry_cap_ms, content_hash, registration_key, registration_fingerprint, created_at)
		VALUES
			('preserved-version', 'preserved-definition', 1, ?, ?, 3, 120000, 1000, 30000, ?, 'preserved-key', ?, ?),
			('preserved-second', 'preserved-definition', 2, ?, ?, 3, 120000, 1000, 30000, ?, 'second-key', ?, ?)
	`, input, output, contentHash, fingerprint, timestamp, input, output, contentHash, fingerprint, timestamp).Error; err != nil {
		t.Fatal(err)
	}
	if err := orm.Exec(`
		INSERT INTO legacy_task_definitions (type, input_schema, output_schema, schema_hash)
		VALUES ('legacy.migration.v1', '{}', '{}', repeat('a', 64))
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := runner.Migrate(6); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	var retained bool
	if err := orm.Raw(`
		SELECT EXISTS (
			SELECT 1 FROM task_definitions d
			JOIN task_definition_versions v ON d.tenant_id = v.tenant_id AND d.id = v.task_definition_id
			JOIN legacy_task_definitions l ON l.type = 'legacy.migration.v1'
			WHERE d.id = 'preserved-definition' AND d.tenant_id = 'phase1a'
			  AND d.latest_version = 2 AND v.id = 'preserved-version'
			  AND d.created_at = ? AND d.updated_at = ? AND v.created_at = ?
			  AND v.registration_key = 'preserved-key' AND v.registration_fingerprint = ?
			  AND v.content_hash = ? AND l.schema_hash = repeat('a', 64)
		)
	`, timestamp, timestamp, timestamp, fingerprint, contentHash).Row().Scan(&retained); err != nil || !retained {
		t.Fatalf("migration changed Phase 1A registry or legacy metadata: %v, %v", retained, err)
	}

	service, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: task.Policy{MaxAttempts: 1, AttemptTimeout: 5 * time.Second, RetryBase: time.Second, RetryCap: time.Second},
		Limits:   task.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := tenant.TenantContext{TenantID: tenant.MigrationID}
	replayed, created, err := service.Register(ctx, owner, taskdefinition.RegisterRequest{
		Name: name, Key: "preserved-key", InputSchema: []byte(input), OutputSchema: []byte(output),
	})
	if err != nil || created || replayed.ID != "preserved-version" || replayed.Version != 1 || replayed.Policy != defaultPolicy ||
		replayed.ContentHash != contentHash || !replayed.CreatedAt.Equal(timestamp) || string(replayed.InputSchema) != input {
		t.Fatalf("migration tenant did not recover the original contract: %+v, %t, %v", replayed, created, err)
	}
	_, err = service.GetVersion(ctx, owner, taskdefinition.VersionReference{Scope: taskdefinition.GlobalScope, Name: name, Version: 1})
	if !errors.Is(err, taskdefinition.ErrNotFound) {
		t.Fatalf("migrated private contract appeared in global scope: %v", err)
	}
	// Before credentials or new tenant data exist, the development rollback
	// restores the previous table and constraint shape without losing records.
	if err := runner.Migrate(5); err != nil {
		t.Fatal(err)
	}
	var versions int
	if err := orm.Raw("SELECT count(*) FROM task_definition_versions WHERE task_definition_id = 'preserved-definition'").Row().Scan(&versions); err != nil || versions != 2 {
		t.Fatalf("development rollback changed registry data: %d, %v", versions, err)
	}
	if err := runner.Migrate(6); err != nil {
		t.Fatal(err)
	}
}

func phase1AHash(t *testing.T, name, input, output string, policy any) string {
	t.Helper()
	encoded, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	for _, field := range []string{name, input, output, string(encoded)} {
		_, _ = hash.Write([]byte(field))
		_, _ = hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}
