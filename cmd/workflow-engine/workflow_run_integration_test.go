//go:build integration

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestWorkflowRunAdmissionAndInspection(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, db, "runs-owner")
	other := newIntegrationActor(t, db, "runs-other")
	server := newWorkflowRunTestServer(t, db, taskpolicy.DefaultPolicyLimits())
	client := workflowRunTestClient(t, server.URL, owner)
	foreign := workflowRunTestClient(t, server.URL, other)

	root := registerRunTestTask(t, client, "run.root", `{"type":"null"}`)
	tasks := registerRunTestTask(t, client, "run.task", `true`)
	maxAttempts := 2
	retryBase, retryCap := int64(50), int64(100)
	timeout, suspensions := int64(3000), 4
	join := runTestNode("join", tasks, `{"$ref":{"source":"node_output","node":"root","pointer":""}}`, "root", "independent")
	join.ExecutionPolicy = &workflow.TaskDefinitionPolicyOverrides{
		MaxAttempts: &maxAttempts, AttemptTimeoutMS: &timeout, RetryBaseMS: &retryBase, RetryCapMS: &retryCap, MaxSuspensions: &suspensions,
	}
	nodes := []workflow.WorkflowNode{
		join,
		runTestNode("root", root, `{"$ref":{"source":"workflow_input","pointer":"/nullable"}}`),
		runTestNode("independent", tasks, `true`),
		runTestNode("mismatch", root, `false`),
		runTestNode("missing", tasks, `{"$ref":{"source":"workflow_input","pointer":"/missing"}}`),
		runTestNode("traversal", tasks, `{"$ref":{"source":"workflow_input","pointer":"/nullable/child"}}`),
		runTestNode("waiting", tasks, `null`, "missing"),
	}
	registration := workflow.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "shared-key", Name: "run.graph", Nodes: nodes,
		InputSchema: json.RawMessage(`{"type":"object","required":["nullable"]}`), Output: json.RawMessage("null"),
	}
	pinned, created, err := client.RegisterWorkflowDefinition(t.Context(), registration)
	if err != nil || !created {
		t.Fatalf("register workflow: %+v, %t, %v", pinned, created, err)
	}
	registration.IdempotencyKey = "newer-version"
	registration.Nodes = []workflow.WorkflowNode{nodes[2]}
	if _, _, err := client.RegisterWorkflowDefinition(t.Context(), registration); err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.RegisterTaskDefinition(t.Context(), workflow.RegisterTaskDefinitionRequest{
		Name: root.Name, IdempotencyKey: "root-next", InputSchema: json.RawMessage("false"), OutputSchema: json.RawMessage("true"),
	}); err != nil {
		t.Fatal(err)
	}

	request := workflow.SubmitWorkflowRequest{
		IdempotencyKey: "shared-key", Definition: &workflow.WorkflowDefinitionReference{Name: pinned.Name, Version: pinned.Version},
		Input: json.RawMessage(`{"nullable":null}`),
	}
	_, _, err = foreign.SubmitWorkflow(t.Context(), request)
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	invalid := request
	invalid.Input = json.RawMessage("null")
	_, _, err = client.SubmitWorkflow(t.Context(), invalid)
	checkRegistryError(t, err, http.StatusUnprocessableEntity, "invalid_workflow_input")
	invalid.Input = json.RawMessage(`"` + strings.Repeat("a", 64<<10) + `"`)
	_, _, err = client.SubmitWorkflow(t.Context(), invalid)
	checkRegistryError(t, err, http.StatusRequestEntityTooLarge, "payload_too_large")
	path := "/v1/workflow-runs"
	for _, body := range []string{
		`{"definition":{"name":"run.graph","version":1},"inline_definition":null,"input":{}}`,
		`{"definition":{"name":"run.graph","version":1}}`,
		`{"definition":{"name":"run.graph","version":1},"input":{"x":1,"x":2}}`,
		`{"definition":{"name":"run.graph"},"input":null}`,
	} {
		registryHTTP(t, server.URL, http.MethodPost, path, owner.key, "bad", body, http.StatusBadRequest)
	}
	assertRunTableCounts(t, db, 0, 0, 0, 0, 0, 0)

	run, created, err := client.SubmitWorkflow(t.Context(), request)
	if err != nil || !created || run.Status != workflow.WorkflowRunRunning ||
		run.DefinitionVersionID != pinned.ID || run.DefinitionContentHash != pinned.ContentHash {
		t.Fatalf("submit workflow: %+v, %t, %v", run, created, err)
	}
	assertRunTableCounts(t, db, 1, 7, 3, 7, 2, 3)
	detail, err := client.GetWorkflowRun(t.Context(), run.ID)
	if err != nil || string(detail.Input) != string(request.Input) || string(detail.Output) != "null" ||
		detail.Definition == nil || detail.Definition.Version != 1 || detail.FinishedAt != nil {
		t.Fatalf("run snapshot: %+v, %v", detail, err)
	}
	page, err := client.ListWorkflowNodes(t.Context(), run.ID, workflow.ListWorkflowNodesOptions{Limit: 1})
	if err != nil || len(page.Items) != 1 || page.NextAfterKey != "independent" || page.Items[0].Input != nil {
		t.Fatalf("first node page: %+v, %v", page, err)
	}
	page, err = client.ListWorkflowNodes(t.Context(), run.ID, workflow.ListWorkflowNodesOptions{AfterKey: page.NextAfterKey})
	if err != nil || len(page.Items) != 6 || page.NextAfterKey != "" {
		t.Fatalf("second node page: %+v, %v", page, err)
	}

	expected := map[string]struct{ status, input, code string }{
		"independent": {"queued", "true", ""}, "root": {"queued", "null", ""},
		"join": {"blocked", "", ""}, "waiting": {"blocked", "", ""},
		"missing": {"failed", "", "input_mapping_failed"}, "traversal": {"failed", "", "input_mapping_failed"},
		"mismatch": {"failed", "", "invalid_task_input"},
	}
	for key, want := range expected {
		node, err := client.GetWorkflowNode(t.Context(), run.ID, key)
		if err != nil || node.Status != want.status || node.ID == node.TaskID || node.ID == "" || node.TaskID == "" || node.Input == nil {
			t.Fatalf("node %s: %+v, %v", key, node, err)
		}
		item, err := client.GetTask(t.Context(), node.TaskID)
		if err != nil || item.WorkflowRunID != run.ID || item.AttemptCount != 0 || item.Status != want.status ||
			string(item.Input) != want.input || item.ErrorCode != want.code {
			t.Fatalf("task for %s: %+v, %v", key, item, err)
		}
		if key == "join" && (!slices.Equal(node.DependsOn, []string{"independent", "root"}) ||
			item.ExecutionPolicy.MaxAttempts != maxAttempts || item.ExecutionPolicy.AttemptTimeoutMS != timeout ||
			item.ExecutionPolicy.RetryBaseMS != retryBase || item.ExecutionPolicy.RetryCapMS != retryCap || item.ExecutionPolicy.MaxSuspensions != suspensions) {
			t.Fatalf("join snapshot: %+v %+v", node, item)
		}
		_, err = foreign.GetTask(t.Context(), item.ID)
		checkRegistryError(t, err, http.StatusNotFound, "not_found")
	}
	blocked, err := client.ListTasks(t.Context(), workflow.ListTasksOptions{Status: "blocked"})
	if err != nil || len(blocked.Items) != 2 {
		t.Fatalf("blocked task filter: %+v, %v", blocked, err)
	}
	_, err = foreign.GetWorkflowRun(t.Context(), run.ID)
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	_, err = foreign.ListWorkflowNodes(t.Context(), run.ID, workflow.ListWorkflowNodesOptions{})
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	_, err = foreign.GetWorkflowNode(t.Context(), run.ID, "root")
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	foreignPage, err := foreign.ListWorkflowRuns(t.Context(), workflow.ListWorkflowRunsOptions{})
	if err != nil || len(foreignPage.Items) != 0 {
		t.Fatalf("foreign run list: %+v, %v", foreignPage, err)
	}

	limits := taskpolicy.DefaultPolicyLimits()
	limits.MaxAttempts = 1
	limited := workflowRunTestClient(t, newWorkflowRunTestServer(t, db, limits).URL, owner)
	replayed, created, err := limited.SubmitWorkflow(t.Context(), request)
	if err != nil || created || replayed.ID != run.ID {
		t.Fatalf("committed replay under changed limits: %+v, %t, %v", replayed, created, err)
	}
	request.Input = json.RawMessage(`{"nullable":false}`)
	_, _, err = limited.SubmitWorkflow(t.Context(), request)
	checkRegistryError(t, err, http.StatusConflict, "idempotency_conflict")
	request.IdempotencyKey = "new-policy-rejection"
	_, _, err = limited.SubmitWorkflow(t.Context(), request)
	checkRegistryError(t, err, http.StatusBadRequest, "invalid_policy")
	assertRunTableCounts(t, db, 1, 7, 3, 7, 2, 3)

	standalone, created, err := client.SubmitTask(t.Context(), workflow.SubmitTaskRequest{
		IdempotencyKey: "shared-key", Definition: tasks, Input: json.RawMessage("true"),
	})
	if err != nil || !created || standalone.WorkflowRunID != "" {
		t.Fatalf("standalone key scope: %+v, %t, %v", standalone, created, err)
	}
}

func TestAnonymousWorkflowConcurrentAdmissionAndOwnership(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, db, "anonymous-owner")
	other := newIntegrationActor(t, db, "anonymous-other")
	server := newWorkflowRunTestServer(t, db, taskpolicy.DefaultPolicyLimits())
	client := workflowRunTestClient(t, server.URL, owner)
	foreign := workflowRunTestClient(t, server.URL, other)
	definition := registerRunTestTask(t, client, "run.anonymous", "true")
	input := json.RawMessage(`{"large":"` + strings.Repeat("a", 32<<10) + `"}`)
	inline := workflow.InlineWorkflowDefinition{
		Nodes: []workflow.WorkflowNode{
			runTestNode("child", definition, `null`, "root"),
			runTestNode("root", definition, `{"x":1,"y":2}`),
			runTestNode("oversize", definition, `[{"$ref":{"source":"workflow_input","pointer":""}},{"$ref":{"source":"workflow_input","pointer":""}}]`),
		},
		Output: json.RawMessage("null"),
	}
	request := workflow.SubmitWorkflowRequest{IdempotencyKey: "anonymous", InlineDefinition: &inline, Input: input}
	_, _, err := foreign.SubmitWorkflow(t.Context(), request)
	checkRegistryError(t, err, http.StatusNotFound, "not_found")

	type result struct {
		run     workflow.WorkflowRunSummary
		created bool
		err     error
	}
	results := make([]result, 12)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for index := range results {
		workers.Go(func() {
			<-start
			results[index].run, results[index].created, results[index].err = client.SubmitWorkflow(t.Context(), request)
		})
	}
	close(start)
	workers.Wait()
	run := results[0].run
	var creations int
	for _, result := range results {
		if result.err != nil || result.run.ID != run.ID || result.run.Definition != nil || result.run.DefinitionVersionID != "" {
			t.Fatalf("concurrent result: %+v", result)
		}
		if result.created {
			creations++
		}
	}
	if creations != 1 || run.ID == "" || len(run.DefinitionContentHash) != 64 {
		t.Fatalf("concurrent admission created %d runs: %+v", creations, run)
	}
	assertRunTableCounts(t, db, 1, 3, 1, 3, 1, 1)
	prepareFailure, err := client.GetWorkflowNode(t.Context(), run.ID, "oversize")
	if err != nil || prepareFailure.Status != "failed" {
		t.Fatalf("oversize node status: %+v, %v", prepareFailure, err)
	}
	failedTask, err := client.GetTask(t.Context(), prepareFailure.TaskID)
	if err != nil || failedTask.ErrorCode != "input_mapping_failed" || failedTask.AttemptCount != 0 {
		t.Fatalf("oversize task: %+v, %v", failedTask, err)
	}
	before, err := client.GetWorkflowNode(t.Context(), run.ID, "root")
	if err != nil {
		t.Fatal(err)
	}
	inline.Nodes[1].Input = json.RawMessage(`{"y":2,"x":1}`)
	slices.Reverse(inline.Nodes)
	inline.InputSchema = json.RawMessage("true")
	request.CorrelationID = "later-correlation"
	limits := taskpolicy.DefaultPolicyLimits()
	limits.MaxAttempts = 1
	limited := workflowRunTestClient(t, newWorkflowRunTestServer(t, db, limits).URL, owner)
	replay, isNew, err := limited.SubmitWorkflow(t.Context(), request)
	if err != nil || isNew || replay.ID != run.ID || replay.CorrelationID != run.CorrelationID {
		t.Fatalf("canonical replay: %+v, %t, %v", replay, isNew, err)
	}
	after, err := client.GetWorkflowNode(t.Context(), run.ID, "root")
	if err != nil || after.ID != before.ID || after.TaskID != before.TaskID {
		t.Fatalf("identities changed: %+v %+v, %v", before, after, err)
	}
	overNewLimit := request
	overNewLimit.IdempotencyKey = "stricter-limits"
	_, _, err = limited.SubmitWorkflow(t.Context(), overNewLimit)
	checkRegistryError(t, err, http.StatusBadRequest, "invalid_policy")

	// Both modes can use the same table, but their declarations cannot
	// replay one another, even when they represent the same graph.
	switchMode := request
	switchMode.InlineDefinition = nil
	switchMode.Definition = &workflow.WorkflowDefinitionReference{Name: "run.anonymous", Version: 1}
	_, _, err = client.SubmitWorkflow(t.Context(), switchMode)
	checkRegistryError(t, err, http.StatusConflict, "idempotency_conflict")

	request.IdempotencyKey = "second"
	request.Input = json.RawMessage("null")
	second, created, err := client.SubmitWorkflow(t.Context(), request)
	if err != nil || !created || second.ID == run.ID {
		t.Fatalf("second workflow: %+v %t %v", second, created, err)
	}
	secondDetail, err := client.GetWorkflowRun(t.Context(), second.ID)
	if err != nil || string(secondDetail.Input) != "null" {
		t.Fatalf("explicit workflow null: %+v %v", secondDetail, err)
	}
	registry, err := client.ListWorkflowDefinitions(t.Context(), workflow.ListWorkflowDefinitionsOptions{})
	if err != nil || len(registry.Items) != 0 {
		t.Fatalf("anonymous submission entered registry: %+v, %v", registry, err)
	}
	page, err := client.ListWorkflowRuns(t.Context(), workflow.ListWorkflowRunsOptions{Limit: 1})
	if err != nil || len(page.Items) != 1 || page.NextAfterID != page.Items[0].ID {
		t.Fatalf("first run page: %+v %v", page, err)
	}
	next, err := client.ListWorkflowRuns(t.Context(), workflow.ListWorkflowRunsOptions{Limit: 1, AfterID: page.NextAfterID})
	if err != nil || len(next.Items) != 1 || next.NextAfterID != "" || next.Items[0].ID <= page.Items[0].ID {
		t.Fatalf("second run page: %+v %v", next, err)
	}
	otherRoot, err := client.GetWorkflowNode(t.Context(), second.ID, "root")
	if err != nil {
		t.Fatal(err)
	}
	assertForeignKeyRejected(t, db.ORM().Exec(`
		INSERT INTO workflow_run_edges (tenant_id, workflow_run_id, predecessor_node_id, successor_node_id)
		VALUES (?, ?, ?, ?)
	`, owner.scope.TenantID, run.ID, before.ID, otherRoot.ID).Error)
	child, err := client.GetWorkflowNode(t.Context(), run.ID, "child")
	if err != nil {
		t.Fatal(err)
	}
	for _, successorID := range []string{before.ID, child.ID} {
		if err := db.ORM().Exec(`
			INSERT INTO workflow_run_edges (tenant_id, workflow_run_id, predecessor_node_id, successor_node_id)
			VALUES (?, ?, ?, ?)
		`, owner.scope.TenantID, run.ID, before.ID, successorID).Error; err == nil {
			t.Fatal("database accepted a self or duplicate edge")
		}
	}
	assertForeignKeyRejected(t, db.ORM().Exec(`
		INSERT INTO workflow_run_nodes (id, tenant_id, workflow_run_id, node_key, kind, task_id, input_mapping)
		VALUES ('foreign-node', ?, ?, 'foreign', 'task', ?, 'null')
	`, owner.scope.TenantID, run.ID, otherRoot.TaskID).Error)
}

func TestInlineWorkflowRetainsRegistryNestingLimit(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, db, "nested-inline-owner")
	client := workflowRunTestClient(t, newWorkflowRunTestServer(t, db, taskpolicy.DefaultPolicyLimits()).URL, owner)
	definition := registerRunTestTask(t, client, "run.nested", "true")
	// A node mapping starts at depth three in the registry declaration.
	mapping := strings.Repeat("[", 61) + "null" + strings.Repeat("]", 61)
	nodes := []workflow.WorkflowNode{runTestNode("root", definition, mapping)}
	registration := workflow.RegisterWorkflowDefinitionRequest{
		Name: "run.nested", IdempotencyKey: "nested", Nodes: nodes, Output: json.RawMessage("null"),
	}
	if _, created, err := client.RegisterWorkflowDefinition(t.Context(), registration); err != nil || !created {
		t.Fatalf("register nested workflow: %t, %v", created, err)
	}
	request := workflow.SubmitWorkflowRequest{
		IdempotencyKey: "nested", Input: json.RawMessage("null"),
		InlineDefinition: &workflow.InlineWorkflowDefinition{Nodes: nodes, Output: json.RawMessage("null")},
	}
	if _, created, err := client.SubmitWorkflow(t.Context(), request); err != nil || !created {
		t.Fatalf("admit nested inline workflow: %t, %v", created, err)
	}
	assertRunTableCounts(t, db, 1, 1, 0, 1, 1, 0)
}

func TestWorkflowAdmissionRollsBackAllRecords(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, db, "rollback-owner")
	server := newWorkflowRunTestServer(t, db, taskpolicy.DefaultPolicyLimits())
	client := workflowRunTestClient(t, server.URL, owner)
	definition := registerRunTestTask(t, client, "run.rollback", "true")
	// Node keys place the failed root after the valid root. Event failure must
	// roll back the graph, tasks and the outbox already inserted for a-queued.
	request := workflow.SubmitWorkflowRequest{
		IdempotencyKey: "rollback", Input: json.RawMessage("{}"),
		InlineDefinition: &workflow.InlineWorkflowDefinition{
			Nodes: []workflow.WorkflowNode{
				runTestNode("a-queued", definition, `null`),
				runTestNode("b-blocked", definition, `true`, "a-queued"),
				runTestNode("z-failed", definition, `{"$ref":{"source":"workflow_input","pointer":"/missing"}}`),
			},
			Output: json.RawMessage("null"),
		},
	}
	for _, table := range []string{"workflow_run_nodes", "workflow_run_edges", "tasks", "outbox", "workflow_events"} {
		t.Run(table, func(t *testing.T) {
			// Each table name comes from the fixed list above. A temporary table
			// constraint fails exactly one admission stage without a mock.
			runTestSQL(t, db, fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT reject_test_insert CHECK (false)", table))
			t.Cleanup(func() {
				runTestSQL(t, db, fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT reject_test_insert", table))
			})
			_, _, err := client.SubmitWorkflow(t.Context(), request)
			checkRegistryError(t, err, http.StatusInternalServerError, "internal_error")
			assertRunTableCounts(t, db, 0, 0, 0, 0, 0, 0)
		})
	}
	// A corrupted stored contract is an infrastructure error. Only actual
	// schema mismatches become failed zero-attempt tasks.
	runTestSQL(t, db, `UPDATE task_definition_versions SET input_schema = '{"type":"unknown"}'`)
	_, _, err := client.SubmitWorkflow(t.Context(), request)
	checkRegistryError(t, err, http.StatusInternalServerError, "internal_error")
	assertRunTableCounts(t, db, 0, 0, 0, 0, 0, 0)
	runTestSQL(t, db, "UPDATE task_definition_versions SET input_schema = 'true'")
	if _, created, err := client.SubmitWorkflow(t.Context(), request); err != nil || !created {
		t.Fatalf("retry after persistence failure: %t, %v", created, err)
	}
	assertRunTableCounts(t, db, 1, 3, 1, 3, 1, 1)
}

func newWorkflowRunTestServer(t *testing.T, db *postgres.Database, limits taskpolicy.PolicyLimits) *httptest.Server {
	t.Helper()
	defaults := taskpolicy.DefaultPolicy()
	defaults.MaxAttempts = min(defaults.MaxAttempts, limits.MaxAttempts)
	handler, err := buildHandler(db, serverOptions{
		Runtime:      config.Server{RequestTimeout: 5 * time.Second, Lifecycle: execution.DefaultLifecycleOptions()},
		PolicyLimits: limits, DefinitionPolicyDefaults: defaults,
	}, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func workflowRunTestClient(t *testing.T, endpoint string, actor integrationActor) *workflow.Client {
	t.Helper()
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: actor.key})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func registerRunTestTask(t *testing.T, client *workflow.Client, name, inputSchema string) workflow.DefinitionReference {
	t.Helper()
	version, _, err := client.RegisterTaskDefinition(t.Context(), workflow.RegisterTaskDefinitionRequest{
		Name: name, IdempotencyKey: name, InputSchema: json.RawMessage(inputSchema), OutputSchema: json.RawMessage("true"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return workflow.DefinitionReference{Scope: workflow.TenantScope, Name: name, Version: version.Version}
}

func runTestNode(key string, definition workflow.DefinitionReference, input string, dependencies ...string) workflow.WorkflowNode {
	return workflow.WorkflowNode{
		Key: key, Kind: workflow.WorkflowTaskNode, Definition: definition, Input: json.RawMessage(input), DependsOn: dependencies,
	}
}

func assertRunTableCounts(t *testing.T, db *postgres.Database, runs, nodes, edges, tasks, dispatches, events int64) {
	t.Helper()
	for table, want := range map[string]int64{
		"workflow_runs": runs, "workflow_run_nodes": nodes, "workflow_run_edges": edges,
		"tasks": tasks, "outbox": dispatches, "workflow_events": events,
	} {
		var got int64
		err := db.ORM().WithContext(t.Context()).Table(table).Count(&got).Error
		if err != nil || got != want {
			t.Errorf("%s count = %d, %v, want %d", table, got, err, want)
		}
	}
}

func runTestSQL(t *testing.T, db *postgres.Database, query string, args ...any) {
	t.Helper()
	if err := db.ORM().Exec(query, args...).Error; err != nil {
		t.Fatal(err)
	}
}
