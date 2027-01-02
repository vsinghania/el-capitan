//go:build integration

package postgres_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/schedule"
	scheduleServiceFactory "github.com/vsinghania/el-capitan/internal/schedule/factory"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"gorm.io/gorm"
)

const (
	retainedScheduleRows = `SELECT json_agg(to_jsonb(s) - 'run_at' ORDER BY id)::text FROM workflow_schedules s`
	scheduleConstraints  = `
		SELECT string_agg(conname || ' ' || pg_get_constraintdef(oid), E'\n' ORDER BY conname)
		FROM pg_constraint WHERE conrelid = 'workflow_schedules'::regclass`
)

// unusedPreparer fails if a replay resolves its workflow again.
type unusedPreparer struct {
	test *testing.T
}

func (preparer unusedPreparer) Prepare(context.Context, tenant.TenantContext, workflowrun.PrepareRequest) (workflowrun.Admission, error) {
	preparer.test.Error("a replay prepared a run")
	return workflowrun.Admission{}, nil
}

func TestSchemaEighteenUpgradeKeepsRecurringSchedules(t *testing.T) {
	database, options := postgrestest.New(t, false)
	execMigrationsBefore(t, database, "000019")
	// The fingerprints were written by the release before one-time schedules.
	if err := database.ORM().Exec(`
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (18, false);
		INSERT INTO tenants (id, name, status) VALUES ('retained', 'retained', 'active');
		INSERT INTO workflow_definitions (tenant_id, id, name, latest_version) VALUES ('retained', 'flow', 'flow', 3);
		INSERT INTO workflow_definition_versions
			(tenant_id, id, workflow_definition_id, version, input_schema, output_schema, output_mapping, content_hash,
			 registration_fingerprint, registration_key)
		VALUES ('retained', 'flow-version', 'flow', 3, 'true', 'true', 'null', repeat('a', 64), repeat('b', 64), 'key');
		INSERT INTO workflow_runs (id, tenant_id, schedule_id, scheduled_at, definition_version_id, definition_content_hash,
			input, input_schema, output_schema, output_mapping, status, correlation_id, created_at, updated_at)
		VALUES ('run', 'retained', 'waiting', now(), 'flow-version', repeat('a', 64), 'null', 'true', 'true', 'null', 'running', 'trace', now(), now());
		INSERT INTO workflow_schedules (id, tenant_id, name, creation_key, creation_fingerprint, workflow_definition_id, workflow_version,
			input, schedule_type, cron_expression, timezone, overlap_policy, misfire_policy, interval_ms, initial_delay_ms,
			status, starts_at, ends_at, activated_at, next_run_at, last_run_id, last_error, created_at, updated_at)
		VALUES
			('cron', 'retained', 'daily', 'cron', '0d7feb83e27bb15a3b8dad6097fedf7d123dcd7c698496c05737bd56c28d04f1', 'flow', NULL,
			 '{"a":2,"b":1}', 'cron', '0 9 * * *', 'UTC', 'skip', 'skip', NULL, NULL,
			 'active', NULL, NULL, NULL, now(), NULL, NULL, now(), now()),
			('interval', 'retained', 'sync', 'interval', '9c6c7c606cb4178cdfbcbfca738da023ed60ff1eb0d139109ab63df5b43c066c', 'flow', 3,
			 'null', 'interval', NULL, NULL, NULL, NULL, 1800000, 300000,
			 'active', '2030-01-01T00:00:00.000001Z', NULL, now(), now(), NULL, NULL, now(), now()),
			('waiting', 'retained', 'waiting', 'waiting', repeat('c', 64), 'flow', NULL,
			 'null', 'interval', NULL, NULL, NULL, NULL, 1000, 0,
			 'active', NULL, NULL, now(), NULL, 'run', NULL, now(), now()),
			('paused', 'retained', 'paused', 'paused', repeat('d', 64), 'flow', NULL,
			 'null', 'cron', '0 9 * * *', 'UTC', 'skip', 'skip', NULL, NULL,
			 'paused', NULL, NULL, NULL, NULL, NULL, 'invalid_cron', now(), now()),
			('expired', 'retained', 'expired', 'expired', repeat('e', 64), 'flow', NULL,
			 'null', 'interval', NULL, NULL, NULL, NULL, 1000, 0,
			 'expired', NULL, now(), now(), NULL, NULL, NULL, now(), now());
	`).Error; err != nil {
		t.Fatal(err)
	}
	rows, constraints := readText(t, database, retainedScheduleRows), readText(t, database, scheduleConstraints)
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	if after := readText(t, database, retainedScheduleRows); after != rows {
		t.Fatalf("upgrade changed retained schedules:\n%s\n%s", rows, after)
	}

	service, err := scheduleServiceFactory.NewPostgresService(database, unusedPreparer{test: t}, schedule.DefaultServiceOptions())
	if err != nil {
		t.Fatal(err)
	}
	startsAt := time.Date(2030, time.January, 1, 0, 0, 0, 1_500, time.UTC)
	for id, request := range map[string]schedule.CreateRequest{
		"cron": {
			Name: "daily", Definition: workflowrun.DefinitionReference{Name: "flow"}, Input: []byte(`{"b":1,"a":2}`),
			Type: schedule.TypeCron, Timing: schedule.Timing{CronExpression: new("0 9 * * *")},
		},
		"interval": {
			Name: "sync", Definition: workflowrun.DefinitionReference{Name: "flow", Version: 3}, Input: []byte("null"), StartsAt: &startsAt,
			Type: schedule.TypeInterval, Timing: schedule.Timing{Interval: new(30 * time.Minute), InitialDelay: new(5 * time.Minute)},
		},
	} {
		request.Key = id
		item, created, err := service.Create(t.Context(), tenant.TenantContext{TenantID: "retained"}, request)
		if err != nil || created || item.ID != id || item.RunAt != nil {
			t.Errorf("%s creation did not replay: %+v, %t, %v", id, item, created, err)
		}
	}

	insertOnce := `
		INSERT INTO workflow_schedules (id, tenant_id, name, creation_key, creation_fingerprint, workflow_definition_id,
			input, schedule_type, status, run_at, next_run_at, created_at, updated_at)
		VALUES ('once', 'retained', 'once', 'once', repeat('f', 64), 'flow', 'null', 'once', 'active', now(), now(), now(), now())`
	if err := database.ORM().Exec(insertOnce).Error; err != nil {
		t.Fatal(err)
	}
	for name, assignment := range map[string]string{
		"no run time":              "run_at = NULL, next_run_at = NULL",
		"another due time":         "next_run_at = run_at + interval '1 second'",
		"active without due time":  "next_run_at = NULL",
		"active with a run":        "last_run_id = 'run'",
		"active with an error":     "last_error = 'invalid_policy'",
		"paused with due time":     "status = 'paused'",
		"paused with a run":        "status = 'paused', next_run_at = NULL, last_run_id = 'run'",
		"completed without a run":  "status = 'completed', next_run_at = NULL",
		"completed with due time":  "status = 'completed', last_run_id = 'run'",
		"completed with an error":  "status = 'completed', next_run_at = NULL, last_run_id = 'run', last_error = 'invalid_policy'",
		"completed with a retry":   "status = 'completed', next_run_at = NULL, last_run_id = 'run', retry_at = now()",
		"expired":                  "status = 'expired', next_run_at = NULL",
		"window":                   "ends_at = now() + interval '1 day'",
		"activation":               "activated_at = now()",
		"cron timing":              "timezone = 'UTC'",
		"interval timing":          "interval_ms = 1000",
		"unknown type":             "schedule_type = 'later'",
		"unknown status":           "status = 'done', next_run_at = NULL",
		"change to recurring type": "schedule_type = 'interval', interval_ms = 1000, initial_delay_ms = 0, activated_at = now()",
	} {
		if database.ORM().Exec("UPDATE workflow_schedules SET "+assignment+" WHERE id = 'once'").Error == nil {
			t.Errorf("accepted a one-time schedule with %s", name)
		}
	}
	for name, statement := range map[string]string{
		"run time on cron":     "UPDATE workflow_schedules SET run_at = now() WHERE id = 'cron'",
		"run time on interval": "UPDATE workflow_schedules SET run_at = now() WHERE id = 'interval'",
		"completed interval":   "UPDATE workflow_schedules SET status = 'completed' WHERE id = 'waiting'",
		"completed cron":       "UPDATE workflow_schedules SET status = 'completed', next_run_at = NULL WHERE id = 'cron'",
	} {
		if database.ORM().Exec(statement).Error == nil {
			t.Errorf("accepted %s", name)
		}
	}

	down, err := os.ReadFile("migrations/000019_one_time_schedules.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Connection(func(connection *gorm.DB) error {
		connection = connection.Session(&gorm.Session{NewDB: true})
		rejected := connection.Exec(string(down)).Error
		// The failed script leaves its transaction open on this connection.
		if err := connection.Exec("ROLLBACK").Error; err != nil {
			return err
		}
		if rejected == nil {
			t.Error("the down migration discarded a one-time schedule")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if kept := readText(t, database, "SELECT count(run_at)::text FROM workflow_schedules WHERE id = 'once'"); kept != "1" {
		t.Fatal("the rejected down migration changed the schedule")
	}
	if err := database.ORM().Exec("DELETE FROM workflow_schedules WHERE id = 'once'").Error; err != nil {
		t.Fatal(err)
	}
	execFile(t, database, "migrations/000019_one_time_schedules.down.sql")
	if after := readText(t, database, retainedScheduleRows); after != rows {
		t.Fatalf("downgrade changed retained schedules:\n%s\n%s", rows, after)
	}
	if after := readText(t, database, scheduleConstraints); after != constraints {
		t.Fatalf("downgrade left other constraints:\n%s\n%s", constraints, after)
	}
}
