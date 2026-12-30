//go:build integration

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestWorkflowDefinitionRegistryConcurrentVersionsAndIsolation(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, database, "workflow-owner")
	other := newIntegrationActor(t, database, "workflow-other")
	taskService := testDefinitionService(t, database)
	private := registerIntegrationDefinition(t, taskService, owner.scope, integrationContract{
		Name: "repo.parse", Policy: taskpolicy.DefaultPolicy(), InputSchema: []byte("true"), OutputSchema: []byte("true"),
	})
	global := registerIntegrationDefinition(t, taskService, tenant.TenantContext{TenantID: tenant.SystemID}, integrationContract{
		Name: "repo.digest", Policy: taskpolicy.DefaultPolicy(), InputSchema: []byte("true"), OutputSchema: []byte("true"),
	})
	options := serverOptions{
		Runtime:      config.Server{RequestTimeout: 5 * time.Second, Lifecycle: execution.DefaultLifecycleOptions(), Schedules: schedule.DefaultServiceOptions()},
		PolicyLimits: taskpolicy.DefaultPolicyLimits(), DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
	}
	handler, err := buildHandler(database, options, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	// Only the HTTP application is running. There is no publisher or worker.
	server := httptest.NewServer(handler)
	defer server.Close()
	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: server.URL, APIKey: owner.key})
	if err != nil {
		t.Fatal(err)
	}
	otherClient, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: server.URL, APIKey: other.key})
	if err != nil {
		t.Fatal(err)
	}

	root := elcapitan.WorkflowNode{
		Key: "parse", Kind: elcapitan.WorkflowTaskNode, Definition: elcapitan.DefinitionReference{Name: private.Name, Version: 1},
		Input: json.RawMessage(`{"$ref":{"source":"workflow_input","pointer":""}}`),
	}
	digest := elcapitan.WorkflowNode{
		Key: "digest", Kind: elcapitan.WorkflowTaskNode, Definition: elcapitan.DefinitionReference{Scope: elcapitan.GlobalScope, Name: global.Name, Version: 1},
		DependsOn: []string{"parse"}, Input: json.RawMessage("null"),
	}
	attempts := 2
	join := elcapitan.WorkflowNode{
		Key: "join", Kind: elcapitan.WorkflowTaskNode, Definition: root.Definition, DependsOn: []string{"parse", "digest"},
		Input:           json.RawMessage(`{"b":null,"a":9223372036854775807}`),
		ExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{MaxAttempts: &attempts},
	}
	request := elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: private.Name, Name: "repo.analyze", Nodes: []elcapitan.WorkflowNode{root, digest, join}, Output: json.RawMessage("null"),
	}
	registryHTTP(t, server.URL, http.MethodGet, "/v1/workflow-definitions", "", "", "", http.StatusUnauthorized)
	if _, _, err := otherClient.RegisterWorkflowDefinition(t.Context(), request); err == nil {
		t.Fatal("another tenant registered using a private task")
	} else {
		checkRegistryError(t, err, http.StatusNotFound, "not_found")
	}

	type registrationResult struct {
		version elcapitan.WorkflowDefinitionVersionSummary
		created bool
		err     error
	}
	registerConcurrently := func(distinct bool) []registrationResult {
		t.Helper()
		start := make(chan struct{})
		const writers = 8
		results := make([]registrationResult, writers)
		var workers sync.WaitGroup
		for index := range results {
			workers.Go(func() {
				<-start
				input := request
				if distinct {
					input.IdempotencyKey = fmt.Sprintf("workflow-%d", index)
				}
				results[index].version, results[index].created, results[index].err = client.RegisterWorkflowDefinition(t.Context(), input)
			})
		}
		close(start)
		workers.Wait()
		return results
	}
	replays := registerConcurrently(false)
	created := 0
	first := replays[0].version
	for _, result := range replays {
		if result.err != nil || result.version != first || result.version.Version != 1 {
			t.Fatalf("matching concurrent registration: %+v", result)
		}
		if result.created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("created %d versions for one key", created)
	}

	var versions []int64
	for _, result := range registerConcurrently(true) {
		if result.err != nil || !result.created || result.version.ContentHash != first.ContentHash {
			t.Fatalf("independent concurrent registration: %+v", result)
		}
		versions = append(versions, result.version.Version)
	}
	slices.Sort(versions)
	for index, number := range versions {
		if number != int64(index+2) {
			t.Fatalf("noncontiguous versions: %v", versions)
		}
	}

	reordered := request
	join.DependsOn = []string{"digest", "parse"}
	join.Input = json.RawMessage(`{"a":9223372036854775807,"b":null}`)
	root.Definition.Scope = elcapitan.TenantScope
	reordered.Nodes = []elcapitan.WorkflowNode{join, root, digest}
	reordered.InputSchema = json.RawMessage("true")
	replayed, isNew, err := client.RegisterWorkflowDefinition(t.Context(), reordered)
	if err != nil || isNew || replayed != first {
		t.Fatalf("canonical replay: %+v, %t, %v", replayed, isNew, err)
	}
	// A replay precedes today's limits. A new registration with the same
	// override is rejected when the operator has reduced those limits.
	limited := options
	limited.PolicyLimits.MaxAttempts = 1
	limited.DefinitionPolicyDefaults.MaxAttempts = 1
	limitedHandler, err := buildHandler(database, limited, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	limitedServer := httptest.NewServer(limitedHandler)
	defer limitedServer.Close()
	limitedClient, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: limitedServer.URL, APIKey: owner.key})
	if err != nil {
		t.Fatal(err)
	}
	replayed, isNew, err = limitedClient.RegisterWorkflowDefinition(t.Context(), reordered)
	if err != nil || isNew || replayed != first {
		t.Fatalf("replay under reduced limits: %+v, %t, %v", replayed, isNew, err)
	}
	limitedRequest := reordered
	limitedRequest.IdempotencyKey = "over-new-limit"
	_, _, err = limitedClient.RegisterWorkflowDefinition(t.Context(), limitedRequest)
	checkRegistryError(t, err, http.StatusBadRequest, "invalid_policy")
	reordered.Name = "repo.conflict"
	_, _, err = client.RegisterWorkflowDefinition(t.Context(), reordered)
	checkRegistryError(t, err, http.StatusConflict, "idempotency_conflict")
	_, err = client.ListWorkflowDefinitionVersions(t.Context(), reordered.Name, elcapitan.ListWorkflowDefinitionVersionsOptions{})
	checkRegistryError(t, err, http.StatusNotFound, "not_found")

	// New task versions cannot change an existing graph's pinned contract.
	_, _, err = taskService.Register(t.Context(), owner.scope, taskdefinition.RegisterRequest{
		Key: "parse-next", Name: private.Name, InputSchema: []byte("false"), OutputSchema: []byte("true"),
	})
	if err != nil {
		t.Fatal(err)
	}
	exact, err := client.GetWorkflowDefinitionVersion(t.Context(), request.Name, 1)
	if err != nil || exact.WorkflowDefinitionVersionSummary != first || len(exact.Nodes) != 3 {
		t.Fatalf("exact workflow version: %+v, %v", exact, err)
	}
	if exact.Nodes[0].DefinitionVersionID != global.ID || exact.Nodes[0].Definition.Scope != elcapitan.GlobalScope ||
		exact.Nodes[1].DefinitionVersionID != private.ID || !slices.Equal(exact.Nodes[1].DependsOn, []string{"digest", "parse"}) ||
		exact.Nodes[1].ExecutionPolicy == nil || *exact.Nodes[1].ExecutionPolicy.MaxAttempts != attempts ||
		string(exact.Nodes[1].Input) != string(join.Input) || string(exact.Output) != "null" {
		t.Fatalf("stored graph did not round trip: %+v", exact.Nodes)
	}
	page, err := client.ListWorkflowDefinitionVersions(t.Context(), request.Name, elcapitan.ListWorkflowDefinitionVersionsOptions{Limit: 1})
	if err != nil || len(page.Items) != 1 || page.Items[0] != first || page.NextAfterVersion != 1 {
		t.Fatalf("version page: %+v, %v", page, err)
	}
	page, err = client.ListWorkflowDefinitionVersions(t.Context(), request.Name, elcapitan.ListWorkflowDefinitionVersionsOptions{Limit: 1, AfterVersion: page.NextAfterVersion})
	if err != nil || len(page.Items) != 1 || page.Items[0].Version != 2 || page.NextAfterVersion != 2 {
		t.Fatalf("second version page: %+v, %v", page, err)
	}
	_, err = otherClient.GetWorkflowDefinitionVersion(t.Context(), request.Name, 1)
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	empty, err := otherClient.ListWorkflowDefinitions(t.Context(), elcapitan.ListWorkflowDefinitionsOptions{})
	if err != nil || empty.Items == nil || len(empty.Items) != 0 {
		t.Fatalf("tenant list leaked a workflow: %+v, %v", empty, err)
	}
	digest.DependsOn = nil
	otherVersion, isNew, err := otherClient.RegisterWorkflowDefinition(t.Context(), elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: request.IdempotencyKey, Name: request.Name, Nodes: []elcapitan.WorkflowNode{digest}, Output: json.RawMessage("null"),
	})
	if err != nil || !isNew || otherVersion.Version != 1 || otherVersion.WorkflowDefinitionID == first.WorkflowDefinitionID {
		t.Fatalf("namespace is not independent: %+v, %t, %v", otherVersion, isNew, err)
	}

	second, err := client.GetWorkflowDefinitionVersion(t.Context(), request.Name, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.ORM().Exec(`
		INSERT INTO workflow_definition_edges (tenant_id, workflow_definition_version_id, predecessor_node_id, successor_node_id)
		VALUES (?, ?, ?, ?)
	`, owner.scope.TenantID, first.ID, exact.Nodes[0].ID, second.Nodes[0].ID).Error; err == nil {
		t.Fatal("database accepted an edge crossing workflow versions")
	}
	if err := database.ORM().Exec(`
		INSERT INTO workflow_definition_nodes (
			id, tenant_id, workflow_definition_version_id, node_key, kind, definition_owner_id,
			task_definition_version_id, input_mapping, execution_policy_overrides
		)
		VALUES ('foreign-node', ?, ?, 'foreign', 'task', ?, ?, 'null', '{}')
	`, other.scope.TenantID, otherVersion.ID, owner.scope.TenantID, private.ID).Error; err == nil {
		t.Fatal("database accepted another tenant's private task")
	}
}
