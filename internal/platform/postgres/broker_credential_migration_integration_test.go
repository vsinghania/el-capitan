//go:build integration

package postgres_test

import (
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/postgres"
)

func TestSchemaSixteenUpgradeGrantsAndStoresNothing(t *testing.T) {
	database, options := openSchemaFifteen(t)
	execFile(t, database, "migrations/000016_tenant_broker_candidates.up.sql")
	if err := database.ORM().Exec("UPDATE schema_migrations SET version = 16").Error; err != nil {
		t.Fatal(err)
	}
	const (
		columns = `SELECT string_agg(concat_ws(' ', table_name, column_name, data_type), ',' ORDER BY table_name, column_name)
			FROM information_schema.columns WHERE table_schema = current_schema()`
		accounts = `SELECT jsonb_agg(to_jsonb(a) - 'current_password_ciphertext' ORDER BY tenant_id)::text FROM tenant_broker_accounts a`
	)
	schema, retained, users := readText(t, database, columns), readText(t, database, retainedProvisioningRows), readText(t, database, accounts)
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if readText(t, database, retainedProvisioningRows) != retained || readText(t, database, accounts) != users {
		t.Fatal("upgrade changed tenants, keys or broker accounts")
	}
	if granted := readText(t, database, "SELECT string_agg(can_read_broker_credentials::text, ',') FROM api_keys"); granted != "false" {
		t.Fatalf("existing keys have the right: %s", granted)
	}
	if stored := readText(t, database, "SELECT count(current_password_ciphertext)::text FROM tenant_broker_accounts"); stored != "0" {
		t.Fatalf("%s accounts have a password that nobody stored", stored)
	}
	if err := database.ORM().Exec(`UPDATE tenant_broker_accounts SET current_password_ciphertext = '\x01' WHERE tenant_id = 'creating'`).Error; err == nil {
		t.Fatal("a password without a user was accepted")
	}

	execFile(t, database, "migrations/000019_one_time_schedules.down.sql")
	execFile(t, database, "migrations/000018_definition_display_names.down.sql")
	execFile(t, database, "migrations/000017_broker_credential_retrieval.down.sql")
	if after := readText(t, database, columns); after != schema || readText(t, database, retainedProvisioningRows) != retained {
		t.Fatalf("downgrade left another schema:\n%s\n%s", schema, after)
	}
}
