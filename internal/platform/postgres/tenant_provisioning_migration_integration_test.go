//go:build integration

package postgres_test

import (
	"os"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
)

func TestSchemaFourteenUpgradeKeepsTenantsActive(t *testing.T) {
	database, options := postgrestest.New(t, false)
	for _, name := range []string{
		"000007_tenant_execution", "000008_workflow_definitions", "000009_task_suspensions", "000010_workflow_runs",
		"000011_workflow_orchestration", "000012_task_timeout", "000013_pause_suspended_task_timeout", "000014_workflow_schedules",
	} {
		migration, err := os.ReadFile("migrations/" + name + ".up.sql")
		if err != nil {
			t.Fatal(err)
		}
		if err := database.ORM().Exec(string(migration)).Error; err != nil {
			t.Fatal(err)
		}
	}
	const snapshot = `
		SELECT md5(concat(
			(SELECT json_agg(json_build_array(id, name, created_at) ORDER BY id)::text FROM tenants),
			(SELECT jsonb_agg(to_jsonb(k) - 'can_read_broker_credentials' ORDER BY id)::text FROM api_keys k)
		))
	`
	var before, after string
	if err := database.ORM().Exec(`
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (14, false);
		INSERT INTO tenants (id, name) VALUES ('legacy', 'legacy');
		INSERT INTO api_keys (id, tenant_id, name, secret_hash)
			VALUES ('key', 'legacy', 'fixture', decode(repeat('cd', 32), 'hex'));
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Raw(snapshot).Row().Scan(&before); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Raw(snapshot).Row().Scan(&after); err != nil || before != after {
		t.Fatalf("upgrade changed tenants or keys: %v", err)
	}
	var tenants, inactive, accounts int
	if err := database.ORM().Raw(`
		SELECT count(*), count(*) FILTER (WHERE status <> 'active'), (SELECT count(*) FROM tenant_broker_accounts) FROM tenants
	`).Row().Scan(&tenants, &inactive, &accounts); err != nil || tenants != 3 || inactive != 0 || accounts != 0 {
		t.Fatalf("%d tenants, %d inactive, %d broker accounts, %v", tenants, inactive, accounts, err)
	}
	if database.ORM().Exec("INSERT INTO tenants (id, name) VALUES ('implicit', 'implicit')").Error == nil {
		t.Fatal("a tenant without an explicit status was accepted")
	}
}
