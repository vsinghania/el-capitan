//go:build integration

package postgres_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/workflow-engine/internal/taskdefinition/factory"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

func TestRetainedRegistryContractHashesAreNeverRewritten(t *testing.T) {
	database, _ := postgrestest.New(t, true)

	const input = `{"const":9.223372036854775807e18}`
	const output = "true"
	const name = "preserved.parse"
	timestamp := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	defaultPolicy := taskpolicy.DefaultPolicy()
	contentHash := phase1AHash(name, input, output, `{"MaxAttempts":3,"AttemptTimeout":120000000000,"RetryBase":1000000000,"RetryCap":30000000000}`)
	fingerprint := phase1AHash(name, input, output, `{"MaxAttempts":null,"AttemptTimeout":null,"RetryBase":null,"RetryCap":null}`)
	ctx := t.Context()
	orm := database.ORM().WithContext(ctx)
	if err := orm.Exec(`
		INSERT INTO task_definitions (tenant_id, id, name, latest_version, created_at, updated_at)
		VALUES ('phase1a', 'preserved-definition', ?, 2, ?, ?)
	`, name, timestamp, timestamp).Error; err != nil {
		t.Fatal(err)
	}
	if err := orm.Exec(`
		INSERT INTO task_definition_versions
			(tenant_id, id, task_definition_id, version, input_schema, output_schema, max_attempts, attempt_timeout_ms,
			 retry_base_ms, retry_cap_ms, content_hash, registration_key, registration_fingerprint, created_at)
		VALUES
			('phase1a', 'preserved-version', 'preserved-definition', 1, ?, ?, 3, 120000, 1000, 30000, ?, 'preserved-key', ?, ?),
			('phase1a', 'preserved-second', 'preserved-definition', 2, ?, ?, 3, 120000, 1000, 30000, ?, 'second-key', ?, ?)
	`, input, output, contentHash, fingerprint, timestamp, input, output, contentHash, fingerprint, timestamp).Error; err != nil {
		t.Fatal(err)
	}

	var retained bool
	if err := orm.Raw(`
		SELECT EXISTS (
			SELECT 1 FROM task_definitions d
			JOIN task_definition_versions v ON d.tenant_id = v.tenant_id AND d.id = v.task_definition_id
			WHERE d.id = 'preserved-definition' AND d.tenant_id = 'phase1a'
			  AND d.latest_version = 2 AND v.id = 'preserved-version'
			  AND d.created_at = ? AND d.updated_at = ? AND v.created_at = ?
			  AND v.registration_key = 'preserved-key' AND v.registration_fingerprint = ?
			  AND v.content_hash = ?
		)
	`, timestamp, timestamp, timestamp, fingerprint, contentHash).Row().Scan(&retained); err != nil || !retained {
		t.Fatalf("migration changed Phase 1A registry or legacy metadata: %v, %v", retained, err)
	}

	service, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: taskpolicy.Policy{MaxAttempts: 1, AttemptTimeout: 5 * time.Second, RetryBase: time.Second, RetryCap: time.Second},
		Limits:   taskpolicy.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := tenant.TenantContext{TenantID: tenant.MigrationID}
	preserved, err := service.GetVersion(ctx, owner, taskdefinition.VersionReference{Name: name, Version: 1})
	if err != nil || preserved.ID != "preserved-version" || preserved.Version != 1 || preserved.Policy != defaultPolicy ||
		preserved.ContentHash != contentHash || !preserved.CreatedAt.Equal(timestamp) || string(preserved.InputSchema) != input {
		t.Fatalf("stored contract did not preserve identity: %+v, %v", preserved, err)
	}
	_, _, err = service.Register(ctx, owner, taskdefinition.RegisterRequest{
		Name: name, Key: "preserved-key", InputSchema: []byte(input), OutputSchema: []byte(output),
	})
	if !errors.Is(err, taskdefinition.ErrRegistrationConflict) {
		t.Fatalf("registration guessed compatibility with a legacy fingerprint: %v", err)
	}
	_, err = service.GetVersion(ctx, owner, taskdefinition.VersionReference{Scope: taskdefinition.GlobalScope, Name: name, Version: 1})
	if !errors.Is(err, taskdefinition.ErrNotFound) {
		t.Fatalf("migrated private contract appeared in global scope: %v", err)
	}
}

func phase1AHash(name, input, output, encodedPolicy string) string {
	hash := sha256.New()
	for _, field := range []string{name, input, output, encodedPolicy} {
		_, _ = hash.Write([]byte(field))
		_, _ = hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}
