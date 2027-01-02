//go:build integration

package postgres_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/taskdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	workflowDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/workflowdefinition/factory"
)

const retainedDefinitionRows = `
	SELECT concat(
		(SELECT jsonb_agg(to_jsonb(d) - 'display_name' ORDER BY id)::text FROM task_definitions d),
		(SELECT json_agg(v ORDER BY id)::text FROM task_definition_versions v),
		(SELECT jsonb_agg(to_jsonb(d) - 'display_name' ORDER BY id)::text FROM workflow_definitions d),
		(SELECT json_agg(v ORDER BY id)::text FROM workflow_definition_versions v)
	)`

func TestSchemaSeventeenUpgradeKeepsDefinitionsAndReplays(t *testing.T) {
	database, options := postgrestest.New(t, false)
	execMigrationsBefore(t, database, "000018")
	// The hashes were written by the release before display names.
	if err := database.ORM().Exec(`
		CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL);
		INSERT INTO schema_migrations VALUES (17, false);
		INSERT INTO tenants (id, name, status) VALUES ('retained', 'retained', 'active');
		INSERT INTO task_definitions (tenant_id, id, name, latest_version) VALUES ('retained', 'task', 'repo.parse', 1);
		INSERT INTO task_definition_versions
			(tenant_id, id, task_definition_id, version, input_schema, output_schema, max_attempts, attempt_timeout_ms,
			 retry_base_ms, retry_cap_ms, content_hash, registration_fingerprint, registration_key)
		VALUES ('retained', 'task-version', 'task', 1, '{"const":9223372036854775807,"type":"integer"}', 'true', 3, 120000, 1000, 30000,
			'e7b02e94cfb50afadb1eaa3cd05e72d24cf62f1ce94b4cc3e85cae3929dd4d4e',
			'f6040f939c7ea099211562d7335b9c90a9959ca96d6b6b5c06060ec60b230d16', 'key');
		INSERT INTO workflow_definitions (tenant_id, id, name, latest_version) VALUES ('retained', 'flow', 'repo.flow', 1);
		INSERT INTO workflow_definition_versions
			(tenant_id, id, workflow_definition_id, version, input_schema, output_schema, output_mapping, content_hash,
			 registration_fingerprint, registration_key)
		VALUES ('retained', 'flow-version', 'flow', 1, 'true', 'true', 'null', repeat('a', 64),
			'8e498280637ae7b92872b22a7420c6750cd6e9303249a435d6044e247ea1cbad', 'key');
	`).Error; err != nil {
		t.Fatal(err)
	}
	retained := readText(t, database, retainedDefinitionRows)
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	if after := readText(t, database, retainedDefinitionRows); after != retained {
		t.Fatalf("upgrade changed retained definitions:\n%s\n%s", retained, after)
	}

	owner := tenant.TenantContext{TenantID: "retained"}
	tasks, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: taskpolicy.DefaultPolicy(), Limits: taskpolicy.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	task, created, err := tasks.Register(t.Context(), owner, taskdefinition.RegisterRequest{
		Key: "key", Name: "repo.parse", InputSchema: []byte(`{"type":"integer","const":9223372036854775807}`), OutputSchema: []byte("true"),
	})
	if err != nil || created || task.ID != "task-version" || task.DisplayName != "" {
		t.Fatalf("task registration did not replay: %+v, %t, %v", task, created, err)
	}

	workflows, err := workflowDefinitionServiceFactory.NewPostgresService(database, tasks, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	node := func(key string, dependencies ...string) workflowdefinition.NodeSpec {
		return workflowdefinition.NodeSpec{
			Key: key, Kind: workflowdefinition.TaskNode, Definition: taskdefinition.VersionReference{Name: "parse", Version: 1},
			DependsOn: dependencies, Input: workflowdefinition.Mapping("null"),
		}
	}
	request := workflowdefinition.RegisterRequest{Key: "key", Name: "repo.flow", Spec: workflowdefinition.Spec{
		Nodes: []workflowdefinition.NodeSpec{node("root"), node("next", "root")}, Output: workflowdefinition.Mapping("null"),
	}}
	flow, created, err := workflows.Register(t.Context(), owner, request)
	if err != nil || created || flow.ID != "flow-version" || flow.DisplayName != "" {
		t.Fatalf("workflow registration did not replay: %+v, %t, %v", flow, created, err)
	}

	label, err := displayname.Set("Parse")
	if err != nil {
		t.Fatal(err)
	}
	updated, err := tasks.UpdateDefinition(t.Context(), owner, taskdefinition.DefinitionUpdate{Name: "repo.parse", DisplayName: label})
	if err != nil || updated.DisplayName != "Parse" || updated.LatestVersion != 1 {
		t.Fatalf("upgraded definition was not labelled: %+v, %v", updated, err)
	}

	execFile(t, database, "migrations/000019_one_time_schedules.down.sql")
	execFile(t, database, "migrations/000018_definition_display_names.down.sql")
	var remaining []string
	if err := json.Unmarshal([]byte(readText(t, database, `
		SELECT COALESCE(json_agg(table_name), '[]')::text FROM information_schema.columns
		WHERE table_schema = current_schema() AND column_name = 'display_name'`)), &remaining); err != nil || len(remaining) != 0 {
		t.Fatalf("down migration left display names: %v, %v", remaining, err)
	}
}

func TestDisplayNameColumnsRejectInvalidLengths(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	insert := map[string]string{
		"task_definitions":     "INSERT INTO task_definitions (tenant_id, id, name, display_name) VALUES ('phase1a', 'x', 'x', ?)",
		"workflow_definitions": "INSERT INTO workflow_definitions (tenant_id, id, name, display_name) VALUES ('phase1a', 'x', 'x', ?)",
	}
	for table, statement := range insert {
		for _, invalid := range []string{"", strings.Repeat("🚀", 129)} {
			if err := database.ORM().Exec(statement, invalid).Error; err == nil {
				t.Errorf("%s accepted %d characters", table, len([]rune(invalid)))
			}
		}
		if err := database.ORM().Exec(statement, strings.Repeat("🚀", 128)).Error; err != nil {
			t.Errorf("%s rejected 128 characters: %v", table, err)
		}
	}
}
