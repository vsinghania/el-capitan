//go:build integration

package postgres_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
)

// openSchemaFifteen holds one tenant in each state that provisioning can leave.
func openSchemaFifteen(t *testing.T) (*postgres.Database, postgres.Options) {
	t.Helper()
	database, options := postgrestest.New(t, false)
	execMigrationsBefore(t, database, "000016")
	if err := database.ORM().Exec(`
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (15, false);
		INSERT INTO tenants (id, name, status) VALUES
			('manual', 'manual', 'active'), ('issued', 'issued', 'suspended'), ('rotating', 'rotating', 'active'),
			('creating', 'creating', 'provisioning'), ('reserved', 'reserved', 'provisioning');
		INSERT INTO api_keys (id, tenant_id, name, secret_hash)
			VALUES ('key', 'issued', 'initial', decode(repeat('cd', 32), 'hex'));
		INSERT INTO tenant_creations (idempotency_key, fingerprint, tenant_id, initial_key_id, completed_at) VALUES
			('issued', repeat('1', 64), 'issued', 'key', '2026-01-02T00:00:00Z'),
			('creating', repeat('2', 64), 'creating', NULL, NULL);
		INSERT INTO tenant_broker_accounts
			(tenant_id, username, credentials_issued_at, change_pending, attempt_id, attempt_expires_at, created_at) VALUES
			('issued', 'issued.1', '2026-01-02T00:00:00Z', false, NULL, NULL, '2026-01-01T00:00:00Z'),
			('rotating', 'rotating.1', '2026-01-02T00:00:00Z', true, '2', '2026-01-03T00:00:00Z', '2026-01-01T00:00:00Z'),
			('creating', NULL, NULL, true, NULL, NULL, '2026-01-01T00:00:00Z'),
			('reserved', NULL, NULL, true, NULL, NULL, '2026-01-01T00:00:00Z');
		INSERT INTO tenant_broker_users (username, tenant_id) VALUES
			('issued.1', 'issued'), ('rotating.1', 'rotating'), ('rotating.2', 'rotating'), ('creating.1', 'creating');
	`).Error; err != nil {
		t.Fatal(err)
	}
	return database, options
}

func execMigrationsBefore(t *testing.T, database *postgres.Database, version string) {
	t.Helper()
	files, err := filepath.Glob("migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(files)
	for _, file := range files {
		if filepath.Base(file) >= version {
			return
		}
		execFile(t, database, file)
	}
}

func execFile(t *testing.T, database *postgres.Database, path string) {
	t.Helper()
	script, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Exec(string(script)).Error; err != nil {
		t.Fatal(err)
	}
}

func readText(t *testing.T, database *postgres.Database, query string) string {
	t.Helper()
	var value string
	if err := database.ORM().Raw(query).Row().Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

const (
	retainedProvisioningRows = `
		SELECT concat(
			(SELECT json_agg(t ORDER BY id)::text FROM tenants t),
			(SELECT jsonb_agg(to_jsonb(k) - 'can_read_broker_credentials' ORDER BY id)::text FROM api_keys k),
			(SELECT json_agg(c ORDER BY idempotency_key)::text FROM tenant_creations c),
			(SELECT json_agg(json_build_array(tenant_id, credentials_issued_at, change_pending, attempt_id,
				attempt_expires_at, created_at) ORDER BY tenant_id)::text FROM tenant_broker_accounts)
		)`
	brokerUsers = "SELECT string_agg(tenant_id || '=' || username, ',' ORDER BY username) FROM tenant_broker_users"
)

func TestSchemaFifteenUpgradeKeepsBrokerUsers(t *testing.T) {
	database, options := openSchemaFifteen(t)
	retained, users := readText(t, database, retainedProvisioningRows), readText(t, database, brokerUsers)
	for range 2 {
		if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	if after := readText(t, database, retainedProvisioningRows); after != retained {
		t.Fatalf("upgrade changed provisioning records:\n%s\n%s", retained, after)
	}
	accounts := readText(t, database, `
		SELECT string_agg(concat_ws(':', tenant_id, COALESCE(current_username, '-'), COALESCE(pending_username, '-')), ',' ORDER BY tenant_id)
		FROM tenant_broker_accounts`)
	if accounts != "creating:-:creating.1,issued:issued.1:-,reserved:-:-,rotating:rotating.1:rotating.2" {
		t.Fatalf("migrated accounts = %s", accounts)
	}
	if readText(t, database, "SELECT (to_regclass('tenant_broker_users') IS NULL)::text") != "true" {
		t.Fatal("the redundant table remains")
	}

	execFile(t, database, "migrations/000017_broker_credential_retrieval.down.sql")
	execFile(t, database, "migrations/000016_tenant_broker_candidates.down.sql")
	if after := readText(t, database, brokerUsers); after != users {
		t.Fatalf("downgrade restored users %s, want %s", after, users)
	}
	if after := readText(t, database, retainedProvisioningRows); after != retained {
		t.Fatal("downgrade changed provisioning records")
	}
}

// The engine never leaves two unfinished users, so another writer must have. The
// migration cannot choose one, and dropping either would lose track of it.
func TestSchemaFifteenUpgradeRefusesSeveralUnfinishedUsers(t *testing.T) {
	for _, owner := range []string{"rotating", "creating"} {
		t.Run(owner, func(t *testing.T) {
			database, options := openSchemaFifteen(t)
			if err := database.ORM().Exec("INSERT INTO tenant_broker_users (username, tenant_id) VALUES ('unexpected', ?)", owner).Error; err != nil {
				t.Fatal(err)
			}
			users := readText(t, database, brokerUsers)
			if err := postgres.Migrate(t.Context(), options, 5*time.Second); err == nil {
				t.Fatal("migration dropped an unexpected broker user")
			}
			if after := readText(t, database, brokerUsers); after != users {
				t.Fatalf("failed migration changed the users to %s", after)
			}

			// The documented recovery.
			if err := database.ORM().Exec(`
				DELETE FROM tenant_broker_users WHERE username = 'unexpected';
				UPDATE schema_migrations SET version = 15, dirty = false;
			`).Error; err != nil {
				t.Fatal(err)
			}
			if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
				t.Fatal(err)
			}
		})
	}
}
