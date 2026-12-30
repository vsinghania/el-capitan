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

	migrationdb "github.com/golang-migrate/migrate/v4/database"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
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

func TestWorkflowMigrationPreservesSchemaSevenData(t *testing.T) {
	database, options := postgrestest.New(t, false)
	baseline, err := os.ReadFile("migrations/000007_tenant_execution.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Exec(string(baseline)).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Exec(`
		BEGIN;
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (7, false);
		INSERT INTO tenants (id, name) VALUES ('upgrade-tenant', 'upgrade-tenant');
		INSERT INTO api_keys (id, tenant_id, name, secret_hash)
			VALUES ('preexisting-key', 'upgrade-tenant', 'fixture', decode(repeat('ab', 32), 'hex'));
		INSERT INTO task_definitions (id, tenant_id, name, latest_version)
			VALUES ('prior-definition', 'upgrade-tenant', 'migration.task', 1);
		INSERT INTO task_definition_versions
			(id, tenant_id, task_definition_id, version, input_schema, output_schema, max_attempts,
			attempt_timeout_ms, retry_base_ms, retry_cap_ms, content_hash, registration_key, registration_fingerprint)
			VALUES ('prior-version', 'upgrade-tenant', 'prior-definition', 1, '{"const":9223372036854775807}',
				'true', 3, 120000, 1000, 30000, repeat('1',64), 'prior-key', repeat('2',64));
		INSERT INTO tasks
			(id, tenant_id, definition_owner_id, definition_version_id, submission_key, submission_fingerprint,
			correlation_id, input, status, max_attempts, attempt_timeout_ms, retry_base_ms, retry_cap_ms,
			current_dispatch_id, created_at, updated_at)
			VALUES ('prior-task', 'upgrade-tenant', 'upgrade-tenant', 'prior-version', 'prior-task',
				repeat('3',64), 'prior-correlation', '9223372036854775807', 'queued', 3, 120000, 1000, 30000,
				'prior-dispatch', clock_timestamp(), clock_timestamp());
		INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at)
			VALUES ('prior-dispatch', 'upgrade-tenant', 'prior-task', 'prior-version', clock_timestamp());
		COMMIT;
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("schema 7 allowed engine startup before migration: %v", err)
	}
	migration, err := os.ReadFile("migrations/000008_workflow_definitions.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Exec(string(migration)).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Exec("UPDATE schema_migrations SET version = 8").Error; err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); !errors.Is(err, postgres.ErrImmutableContractUpgrade) {
		t.Fatalf("upgrade with incompatible old definition hashes: %v", err)
	}
	var preserved bool
	err = database.ORM().Raw(`
		SELECT EXISTS (SELECT 1 FROM api_keys WHERE id = 'preexisting-key'
			AND secret_hash = decode(repeat('ab',32), 'hex'))
		AND EXISTS (SELECT 1 FROM task_definition_versions WHERE id = 'prior-version'
			AND input_schema::text = '{"const":9223372036854775807}' AND registration_fingerprint = repeat('2',64))
		AND EXISTS (SELECT 1 FROM tasks t JOIN outbox o ON t.current_dispatch_id = o.id
			WHERE t.id = 'prior-task' AND t.input::text = '9223372036854775807' AND t.status = 'queued')
		AND to_regclass('workflow_definition_edges') IS NOT NULL
		AND to_regclass('task_suspensions') IS NULL
		AND EXISTS (SELECT 1 FROM schema_migrations WHERE version = 8 AND NOT dirty)
	`).Scan(&preserved).Error
	if err != nil || !preserved {
		t.Fatalf("schema upgrade did not preserve state: %v, %v", preserved, err)
	}
}

func TestSchemaEightUpgradesToSuspensionsWithTenantCredentials(t *testing.T) {
	database, options := postgrestest.New(t, false)
	for _, filename := range []string{"migrations/000007_tenant_execution.up.sql", "migrations/000008_workflow_definitions.up.sql"} {
		migration, err := os.ReadFile(filename)
		if err != nil {
			t.Fatal(err)
		}
		if err := database.ORM().Exec(string(migration)).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := database.ORM().Exec(`
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (8, false);
		INSERT INTO tenants (id, name) VALUES ('retained-tenant', 'retained-tenant');
		INSERT INTO api_keys (id, tenant_id, name, secret_hash)
			VALUES ('retained-key', 'retained-tenant', 'fixture', decode(repeat('cd', 32), 'hex'));
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	var preserved bool
	if err := database.ORM().Raw(`
		SELECT EXISTS (SELECT 1 FROM api_keys WHERE id = 'retained-key'
			AND tenant_id = 'retained-tenant' AND secret_hash = decode(repeat('cd',32), 'hex'))
		AND EXISTS (SELECT 1 FROM schema_migrations WHERE version = 17 AND NOT dirty)
		AND to_regclass('task_suspensions') IS NOT NULL
	`).Scan(&preserved).Error; err != nil || !preserved {
		t.Fatalf("schema 8 upgrade did not preserve tenant credentials: %t, %v", preserved, err)
	}
}

func TestSchemaNineUpgradesToWorkflowRunsWithRetainedExecution(t *testing.T) {
	database, options := postgrestest.New(t, false)
	for _, migration := range []string{
		"000007_tenant_execution", "000008_workflow_definitions", "000009_task_suspensions",
	} {
		sql, err := os.ReadFile("migrations/" + migration + ".up.sql")
		if err != nil {
			t.Fatal(err)
		}
		if err := database.ORM().Exec(string(sql)).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := database.ORM().Exec(`
		BEGIN;
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (9, false);
		INSERT INTO tenants (id, name) VALUES ('retained', 'retained');
		INSERT INTO api_keys (id, tenant_id, name, secret_hash)
			VALUES ('key', 'retained', 'fixture', decode(repeat('cd', 32), 'hex'));
		INSERT INTO task_definitions (id, tenant_id, name, latest_version)
			VALUES ('definition', 'retained', 'retained.task', 1);
		INSERT INTO task_definition_versions (id, tenant_id, task_definition_id, version, input_schema, output_schema,
			max_attempts, attempt_timeout_ms, retry_base_ms, retry_cap_ms, content_hash, registration_key, registration_fingerprint,
			checkpoint_schema, suspension_request_schema, resume_input_schema)
			VALUES ('version', 'retained', 'definition', 1, 'true', 'true', 3, 1000, 1, 1,
				repeat('1', 64), 'register-task', repeat('2', 64), 'true', 'true', 'true');
		INSERT INTO workflow_definitions (id, tenant_id, name, latest_version)
			VALUES ('workflow', 'retained', 'retained.graph', 1);
		INSERT INTO workflow_definition_versions (id, tenant_id, workflow_definition_id, version, input_schema, output_schema,
			output_mapping, content_hash, registration_key, registration_fingerprint)
			VALUES ('workflow-version', 'retained', 'workflow', 1, 'true', 'true', 'null',
				repeat('3', 64), 'register-workflow', repeat('4', 64));
		INSERT INTO workflow_definition_nodes (id, tenant_id, workflow_definition_version_id, node_key, kind,
			definition_owner_id, task_definition_version_id, input_mapping, execution_policy_overrides)
			VALUES ('workflow-node', 'retained', 'workflow-version', 'root', 'task', 'retained', 'version', 'null', '{}');
		INSERT INTO tasks (id, tenant_id, definition_owner_id, definition_version_id, submission_key,
			submission_fingerprint, correlation_id, input, status, attempt_count, max_attempts, attempt_timeout_ms,
			retry_base_ms, retry_cap_ms, current_dispatch_id, created_at, updated_at)
			VALUES ('task', 'retained', 'retained', 'version', 'submit-task', repeat('5', 64), 'correlation',
				'null', 'running', 1, 3, 1000, 1, 1, 'dispatch', now(), now());
		INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at, published_at, last_confirmed_at, claimed_at)
			VALUES ('dispatch', 'retained', 'task', 'version', now(), now(), now(), now());
		INSERT INTO attempts (id, tenant_id, task_id, dispatch_id, worker_id, request_id, number, fencing_token,
			status, started_at, deadline_at, lease_expires_at)
			VALUES ('attempt', 'retained', 'task', 'dispatch', 'worker', 'claim', 1, 1,
				'running', now(), now() + interval '1 second', now() + interval '1 second');
		INSERT INTO task_suspensions (id, tenant_id, task_id, attempt_id, suspension_number, checkpoint_revision,
			checkpoint_snapshot, request, suspended_at, status)
			VALUES ('suspension', 'retained', 'task', 'attempt', 1, 1, '{"progress":1}', 'null', now(), 'waiting');
		UPDATE attempts SET status = 'suspended', finished_at = now(),
			suspension_operation_id = 'suspend', suspension_operation_fingerprint = repeat('6', 64),
			suspension_outcome_id = 'suspension' WHERE id = 'attempt';
		UPDATE tasks SET status = 'suspended', suspension_count = 1, active_suspension_id = 'suspension',
			checkpoint_revision = 1, checkpoint_state = '{"progress":1}', checkpoint_operation_id = 'suspend',
			checkpoint_operation_fingerprint = repeat('6', 64), checkpoint_attempt_id = 'attempt', checkpoint_updated_at = now()
			WHERE id = 'task';
		COMMIT;
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("schema 9 accepted without migration: %v", err)
	}

	// Compare complete retained rows apart from new columns.
	snapshotSQL := `
		SELECT md5(concat(
			(SELECT to_jsonb(k)::text FROM api_keys k WHERE k.id = 'key'),
			(SELECT to_jsonb(v)::text FROM task_definition_versions v WHERE v.id = 'version'),
			(SELECT row_to_json(w)::text FROM workflow_definition_versions w WHERE w.id = 'workflow-version'),
			(SELECT row_to_json(n)::text FROM workflow_definition_nodes n WHERE n.id = 'workflow-node'),
			(SELECT to_jsonb(t)::text FROM tasks t WHERE t.id = 'task'),
			(SELECT row_to_json(a)::text FROM attempts a WHERE a.id = 'attempt'),
			(SELECT row_to_json(s)::text FROM task_suspensions s WHERE s.id = 'suspension'),
			(SELECT to_jsonb(o)::text FROM outbox o WHERE o.id = 'dispatch')
		))
	`
	var before, after string
	if err := database.ORM().Raw(snapshotSQL).Row().Scan(&before); err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	afterSQL := strings.NewReplacer(
		"to_jsonb(k)::text", "(to_jsonb(k) - 'can_read_broker_credentials')::text",
		"to_jsonb(t)::text", "(to_jsonb(t) - 'workflow_run_id' - 'task_timeout_ms' - 'task_deadline_at')::text",
		"to_jsonb(v)::text", "(to_jsonb(v) - 'task_timeout_ms')::text",
		"to_jsonb(o)::text", "(to_jsonb(o) - 'cancelled_at')::text",
	).Replace(snapshotSQL)
	if err := database.ORM().Raw(afterSQL).Row().Scan(&after); err != nil || before != after {
		t.Fatalf("retained schema 9 rows changed: %v", err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	var clean bool
	if err := database.ORM().Raw(`
		SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = 17 AND NOT dirty)
		   AND EXISTS (SELECT 1 FROM tasks WHERE id = 'task' AND workflow_run_id IS NULL AND task_timeout_ms IS NULL AND task_deadline_at IS NULL)
		   AND EXISTS (SELECT 1 FROM task_definition_versions WHERE id = 'version' AND task_timeout_ms IS NULL)
		   AND EXISTS (SELECT 1 FROM outbox WHERE id = 'dispatch' AND cancelled_at IS NULL)
		   AND NOT EXISTS (SELECT 1 FROM workflow_runs)
		   AND NOT EXISTS (SELECT 1 FROM workflow_events)
	`).Row().Scan(&clean); err != nil || !clean {
		t.Fatalf("workflow migration inherited unexpected state: %t, %v", clean, err)
	}
}
