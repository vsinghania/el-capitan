//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/orchestration"
	orchestrationServiceFactory "github.com/vsinghania/el-capitan/internal/orchestration/factory"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	workflowDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/workflowdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestOrchestrationSerializesRunAndUsesAuthoritativePredecessors(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	spec := workflowdefinition.Spec{
		Output: workflowdefinition.Mapping(`{"$ref":{"source":"node_output","node":"join","pointer":"/sum"}}`),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "a", `{"numbers":[1]}`),
			orchestrationNode(fixture, "b", `{"numbers":[2]}`),
			orchestrationNode(fixture, "independent", `{"numbers":[3]}`),
			orchestrationNode(fixture, "join", `{"numbers":[5]}`, "a", "b"),
		},
	}
	run, nodes := admitOrchestrationRun(t, fixture, admission, "concurrent-run", spec)
	other, otherNodes := admitOrchestrationRun(t, fixture, admission, "another-run", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes:  []workflowdefinition.NodeSpec{orchestrationNode(fixture, "root", "{}")},
	})
	observer := telemetry.New()
	service := newWorkflowOrchestration(t, fixture.database, observer, orchestration.DefaultOptions())

	completeWorkflowTask(t, fixture, nodes["a"], "", `{"sum":1}`)
	service.Poll(t.Context())
	blocked := fixture.readTask(t, nodes["join"].TaskID, task.Blocked)

	// Simulate duplicate, delayed and out-of-order discovery by keeping the
	// older event pending but ineligible after the first fan-in check.
	fixture.exec(t, `UPDATE workflow_events SET processed_at = NULL,
	    next_eligible_at = statement_timestamp() + interval '1 hour' WHERE task_id = ?`, nodes["a"].TaskID)

	lock := fixture.database.ORM().WithContext(t.Context()).Begin()
	defer lock.Rollback()
	if err := lock.Exec("SELECT id FROM workflow_runs WHERE id = ? FOR NO KEY UPDATE", run.ID).Error; err != nil {
		t.Fatal(err)
	}
	completeWorkflowTask(t, fixture, nodes["b"], "", `{"sum":2}`)
	completeWorkflowTask(t, fixture, otherNodes["root"], "", `{"sum":0}`)
	service.Poll(t.Context())
	requireRunOutcome(t, fixture, admission, other.ID, workflowrun.Succeeded, "null", "")
	fixture.readTask(t, nodes["join"].TaskID, task.Blocked)
	if readEvent(t, fixture.database, nodes["b"].TaskID).ProcessedAt != nil {
		t.Fatal("processor acknowledged an event on a locked run")
	}
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}

	begin := make(chan struct{})
	var processors sync.WaitGroup
	for range 8 {
		replica := newWorkflowOrchestration(t, fixture.database, observer, orchestration.DefaultOptions())
		processors.Go(func() {
			<-begin
			replica.Poll(t.Context())
		})
	}
	close(begin)
	processors.Wait()
	joined := fixture.readTask(t, nodes["join"].TaskID, task.Queued)
	if joined.AttemptCount != 0 || fixture.dispatchCount(t, joined.ID) != 1 || string(joined.Input) != `{"numbers":[5]}` ||
		joined.Policy != blocked.Policy {
		t.Fatalf("nonunique or incorrect static-input activation: %+v", joined)
	}

	completeWorkflowTask(t, fixture, nodes["join"], "", `{"sum":5}`)
	service.Poll(t.Context())
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")
	completeWorkflowTask(t, fixture, nodes["independent"], "", `{"sum":3}`)
	service.Poll(t.Context())
	finished := requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, "5", "")
	makeEventEligible(t, fixture, nodes["a"].TaskID)
	service.Poll(t.Context())
	replayed := requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, "5", "")
	if !replayed.FinishedAt.Equal(*finished.FinishedAt) || !replayed.UpdatedAt.Equal(finished.UpdatedAt) ||
		fixture.dispatchCount(t, joined.ID) != 1 || readEvent(t, fixture.database, nodes["a"].TaskID).ProcessedAt == nil {
		t.Fatalf("delayed event changed a terminal run or dispatch: %+v", replayed)
	}
}

func TestConcurrentPredecessorCompletionCreatesOneDispatch(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitOrchestrationRun(t, fixture, admission, "concurrent-parents", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "a", "{}"),
			orchestrationNode(fixture, "b", "{}"),
			orchestrationNode(fixture, "join", "{}", "a", "b"),
		},
	})
	options := orchestration.DefaultOptions()
	options.BatchSize = 1
	first := newWorkflowOrchestration(t, fixture.database, telemetry.New(), options)
	second := newWorkflowOrchestration(t, fixture.database, telemetry.New(), options)

	start := make(chan struct{})
	completed := make(chan error, 2)
	var completions []execution.Completion
	for _, key := range []string{"a", "b"} {
		item := fixture.readTask(t, nodes[key].TaskID, task.Queued)
		claim, assignment := fixture.claim(t, item, "worker-"+key)
		completion := completionFor(claim, assignment)
		completion.Result = []byte(`{"sum":6}`)
		completions = append(completions, completion)
	}
	for _, completion := range completions {
		go func() {
			<-start
			completed <- fixture.execution.CompleteAttempt(t.Context(), fixture.scope, completion)
		}()
	}
	close(start)
	for range 2 {
		if err := <-completed; err != nil {
			t.Fatal(err)
		}
	}
	first.Poll(t.Context())
	var acknowledged int64
	result := fixture.database.ORM().Table("workflow_events").
		Where("workflow_run_id = ? AND processed_at IS NOT NULL", run.ID).Count(&acknowledged)
	if result.Error != nil || acknowledged != 1 {
		t.Fatalf("batch size one acknowledged %d events: %v", acknowledged, result.Error)
	}
	second.Poll(t.Context())
	joined := fixture.readTask(t, nodes["join"].TaskID, task.Queued)
	if fixture.dispatchCount(t, joined.ID) != 1 || joined.AttemptCount != 0 {
		t.Fatalf("concurrent predecessors created duplicate dispatch or attempt: %+v", joined)
	}
}

func TestOrchestrationDiscoversAcrossTenantsAndReportsCommittedMetrics(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	server := newWorkflowRunTestServer(t, database, taskpolicy.DefaultPolicyLimits())
	firstActor := newIntegrationActor(t, database, "orchestration-first")
	secondActor := newIntegrationActor(t, database, "orchestration-second")
	firstClient := workflowRunTestClient(t, server.URL, firstActor)
	secondClient := workflowRunTestClient(t, server.URL, secondActor)
	submit := func(client *elcapitan.Client) elcapitan.WorkflowRunSummary {
		ref := registerRunTestTask(t, client, "orchestration.shared-name", "true")
		run, created, err := client.SubmitWorkflow(t.Context(), elcapitan.SubmitWorkflowRequest{
			IdempotencyKey: "same-key", Input: json.RawMessage("{}"),
			InlineDefinition: &elcapitan.InlineWorkflowDefinition{
				Nodes: []elcapitan.WorkflowNode{
					runTestNode("root", ref, `{"$ref":{"source":"workflow_input","pointer":"/missing"}}`),
					runTestNode("dependent", ref, "true", "root"),
				},
				Output: json.RawMessage("null"),
			},
		})
		if err != nil || !created {
			t.Fatalf("tenant workflow admission: %+v, %t, %v", run, created, err)
		}
		return run
	}
	firstRun, secondRun := submit(firstClient), submit(secondClient)

	metrics := telemetry.New()
	processor := newWorkflowOrchestration(t, database, metrics, orchestration.DefaultOptions())
	processor.Poll(t.Context())
	for _, scope := range []struct {
		client *elcapitan.Client
		own    elcapitan.WorkflowRunSummary
		other  elcapitan.WorkflowRunSummary
	}{{firstClient, firstRun, secondRun}, {secondClient, secondRun, firstRun}} {
		run, err := scope.client.GetWorkflowRun(t.Context(), scope.own.ID)
		if err != nil || run.Status != elcapitan.WorkflowRunFailed || run.ErrorCode != orchestration.TaskFailed {
			t.Fatalf("tenant workflow result: %+v, %v", run, err)
		}
		_, err = scope.client.GetWorkflowRun(t.Context(), scope.other.ID)
		checkRegistryError(t, err, http.StatusNotFound, "not_found")
		page, err := scope.client.ListTasks(t.Context(), elcapitan.ListTasksOptions{Status: elcapitan.TaskStatusSkipped})
		if err != nil || len(page.Items) != 1 || page.Items[0].WorkflowRunID != run.ID ||
			page.Items[0].ErrorCode != orchestration.DependencyFailed || page.Items[0].AttemptCount != 0 {
			t.Fatalf("tenant skipped task inspection: %+v, %v", page, err)
		}
	}
	processor.Poll(t.Context())
	processor.Poll(t.Context())
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, sample := range []string{
		`workflow_orchestration_events_total{event="task_skipped"} 2`,
		`workflow_orchestration_events_total{event="run_failed"} 2`,
		`workflow_orchestration_events_total{event="processed"} 4`,
		"workflow_orchestration_pending_events 0",
		"workflow_orchestration_oldest_pending_event_seconds 0",
	} {
		if !strings.Contains(response.Body.String(), sample+"\n") {
			t.Errorf("missing committed metric %s", sample)
		}
	}
}

func TestOrchestrationInputPreparationAndBranchPropagation(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	spec := workflowdefinition.Spec{
		Output: workflowdefinition.Mapping(`{"$ref":{"source":"workflow_input","pointer":"/unused"}}`),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "good", `{"null":{"$ref":{"source":"workflow_input","pointer":"/a~1b/0"}},"literal":{"$literal":{"$ref":true}}}`, "root"),
			orchestrationNode(fixture, "missing", `{"value":{"$ref":{"source":"node_output","node":"root","pointer":"/missing"}}}`, "root"),
			orchestrationNode(fixture, "traversal", `{"value":{"$ref":{"source":"node_output","node":"root","pointer":"/sum/invalid"}}}`, "root"),
			orchestrationNode(fixture, "schema", `{"$ref":{"source":"node_output","node":"root","pointer":"/sum"}}`, "root"),
			orchestrationNode(fixture, "large", `{"one":{"$ref":{"source":"workflow_input","pointer":"/large"}},"two":{"$ref":{"source":"workflow_input","pointer":"/large"}}}`, "root"),
			orchestrationNode(fixture, "shared", "{}", "missing", "good"),
			orchestrationNode(fixture, "deep", "{}", "shared"),
			orchestrationNode(fixture, "ancestor", `{"whole":{"$ref":{"source":"node_output","node":"root","pointer":""}}}`, "good"),
		},
	}
	admitted, created, err := admission.Submit(t.Context(), fixture.scope, workflowrun.SubmitRequest{
		Key: "branch-preparation", Input: []byte(fmt.Sprintf(`{"a/b":[null],"large":"%s"}`, strings.Repeat("x", 34*1024))),
		InlineDefinition: &spec,
	})
	if err != nil || !created {
		t.Fatalf("submit branch preparation: %+v, %t, %v", admitted, created, err)
	}
	nodes := readOrchestrationNodes(t, fixture, admission, admitted.ID)
	service := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6,"more":8}`)
	service.Poll(t.Context())

	for key, code := range map[string]string{
		"missing": orchestration.InputMappingFailed, "traversal": orchestration.InputMappingFailed,
		"large": orchestration.InputMappingFailed, "schema": orchestration.InvalidTaskInput,
		"shared": orchestration.DependencyFailed, "deep": orchestration.DependencyFailed,
	} {
		status := task.Failed
		if code == orchestration.DependencyFailed {
			status = task.Skipped
		}
		item := fixture.readTask(t, nodes[key].TaskID, status)
		if item.ErrorCode != code || len(item.Input) != 0 || item.AttemptCount != 0 || fixture.dispatchCount(t, item.ID) != 0 ||
			len(fixture.history(t, item.ID)) != 0 {
			t.Fatalf("invalid preparation outcome for %s: %+v", key, item)
		}
		assertWorkflowEventCount(t, fixture.database, admitted.ID, nodes[key].ID, item.ID, 1)
	}
	skipped, err := fixture.tasks.ListTasks(t.Context(), fixture.scope, task.Query{Status: task.Skipped})
	if err != nil || len(skipped.Items) != 2 {
		t.Fatalf("skipped task filter: %+v, %v", skipped, err)
	}

	good := fixture.readTask(t, nodes["good"].TaskID, task.Queued)
	if string(good.Input) != `{"literal":{"$ref":true},"null":null}` {
		t.Fatalf("resolved null, escaped pointer and literal: %s", good.Input)
	}
	completeWorkflowTask(t, fixture, nodes["good"], execution.RetryableFailure, "")
	service.Poll(t.Context())
	fixture.readTask(t, nodes["ancestor"].TaskID, task.Blocked)
	requireRunOutcome(t, fixture, admission, admitted.ID, workflowrun.Running, "", "")
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = statement_timestamp() WHERE id = ?", good.ID)
	fixture.sweepTogether(t)
	retried := fixture.readTask(t, good.ID, task.Queued)
	if string(retried.Input) != string(good.Input) {
		t.Fatalf("resolved input changed across retry: %s", retried.Input)
	}
	completeWorkflowTask(t, fixture, nodes["good"], "", `{"sum":7}`)
	service.Poll(t.Context())
	ancestor := fixture.readTask(t, nodes["ancestor"].TaskID, task.Queued)
	if string(ancestor.Input) != `{"whole":{"more":8,"sum":6}}` {
		t.Fatalf("incorrect transitive ancestor output: %s", ancestor.Input)
	}
	completeWorkflowTask(t, fixture, nodes["ancestor"], "", `{"sum":8}`)
	service.Poll(t.Context())
	requireRunOutcome(t, fixture, admission, admitted.ID, workflowrun.Failed, "", orchestration.TaskFailed)
}

func TestOrchestrationWorkflowOutputFailuresPreserveSuccessfulTasks(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	service := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
	for _, test := range []struct{ name, mapping, schema, code string }{
		{"missing", `{"$ref":{"source":"node_output","node":"root","pointer":"/missing"}}`, "true", orchestration.OutputMappingFailed},
		{"schema", `{"$ref":{"source":"node_output","node":"root","pointer":""}}`, `{"type":"boolean"}`, orchestration.InvalidWorkflowOutput},
		{"size", `[{"$ref":{"source":"node_output","node":"root","pointer":"/large"}},{"$ref":{"source":"node_output","node":"root","pointer":"/large"}}]`, "true", orchestration.OutputMappingFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			run, nodes := admitOrchestrationRun(t, fixture, admission, test.name, workflowdefinition.Spec{
				OutputSchema: []byte(test.schema), Output: workflowdefinition.Mapping(test.mapping),
				Nodes: []workflowdefinition.NodeSpec{orchestrationNode(fixture, "root", "{}")},
			})
			result := fmt.Sprintf(`{"large":"%s","sum":6}`, strings.Repeat("x", 34*1024))
			completeWorkflowTask(t, fixture, nodes["root"], "", result)
			service.Poll(t.Context())
			requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Failed, "", test.code)
			if item := fixture.readTask(t, nodes["root"].TaskID, task.Succeeded); item.AttemptCount != 1 || string(item.Result) != result {
				t.Fatalf("workflow output failure changed the successful task: status=%s attempts=%d", item.Status, item.AttemptCount)
			}
		})
	}
}

func TestOrchestrationProcessesRetainedSchemaTenEventsAfterUpgrade(t *testing.T) {
	database, options := postgrestest.New(t, false)
	for _, name := range []string{"000007_tenant_execution", "000008_workflow_definitions", "000009_task_suspensions", "000010_workflow_runs", "000012_task_timeout", "000014_workflow_schedules", "000015_tenant_provisioning", "000016_tenant_broker_candidates", "000018_definition_display_names"} {
		migration, err := os.ReadFile(filepath.Join("../../internal/platform/postgres/migrations", name+".up.sql"))
		if err != nil {
			t.Fatal(err)
		}
		if err := database.ORM().Exec(string(migration)).Error; err != nil {
			t.Fatal(err)
		}
	}
	fixture := buildLifecycleDatabaseFixture(t, database, options, integrationDefinition(integrationTaskType()), execution.DefaultLifecycleOptions())
	fixture.exec(t, "CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL)")
	fixture.exec(t, "INSERT INTO schema_migrations VALUES (10, false)")
	admission := workflowLifecycleAdmission(t, fixture)
	spec := workflowdefinition.Spec{
		Output:       workflowdefinition.Mapping(`{"$ref":{"source":"node_output","node":"dependent","pointer":""}}`),
		OutputSchema: []byte(`{"type":"object","required":["sum"]}`),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "dependent", "{}", "root"),
		},
	}
	workflowDefinitions, err := workflowDefinitionServiceFactory.NewPostgresService(database, fixture.registry, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	version, created, err := workflowDefinitions.Register(t.Context(), fixture.scope, workflowdefinition.RegisterRequest{
		Key: "register-schema-ten", Name: "schema-ten.workflow", Spec: spec,
	})
	if err != nil || !created {
		t.Fatalf("register retained workflow definition: %+v, %t, %v", version, created, err)
	}
	run, created, err := admission.Submit(t.Context(), fixture.scope, workflowrun.SubmitRequest{
		Key: "schema-ten", Input: []byte("null"),
		Definition: &workflowrun.DefinitionReference{Name: version.Name, Version: version.Version},
	})
	if err != nil || !created {
		t.Fatalf("admit registered schema 10 run: %+v, %t, %v", run, created, err)
	}
	nodes := readOrchestrationNodes(t, fixture, admission, run.ID)
	// A later registered version has a different output contract.
	spec.Output = workflowdefinition.Mapping("false")
	spec.OutputSchema = []byte(`{"type":"boolean"}`)
	if _, created, err := workflowDefinitions.Register(t.Context(), fixture.scope, workflowdefinition.RegisterRequest{
		Key: "register-schema-ten-v2", Name: version.Name, Spec: spec,
	}); err != nil || !created {
		t.Fatalf("register later workflow contract: %t, %v", created, err)
	}
	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6}`)
	before := readEvent(t, database, nodes["root"].TaskID)
	defBefore, err := fixture.registry.GetVersion(t.Context(), fixture.scope,
		taskdefinition.VersionReference{Name: fixture.definition.Name, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	// The current adapters need the nullable columns to seed the fixture.
	// Restore schema 10 before exercising the actual upgrade.
	rollback, err := os.ReadFile("../../internal/platform/postgres/migrations/000012_task_timeout.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	fixture.exec(t, string(rollback))
	removeScheduleSchema(t, database)
	removeTenantProvisioningSchema(t, database)
	removeDefinitionDisplayNames(t, database)
	if err := postgres.Migrate(t.Context(), options, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := database.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := postgres.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	after := readEvent(t, reopened, nodes["root"].TaskID)
	if after.ID != before.ID || after.ProcessedAt != nil || !after.NextEligibleAt.Equal(before.NextEligibleAt) {
		t.Fatalf("schema 10 event changed during upgrade: before=%+v after=%+v", before, after)
	}
	service := newWorkflowOrchestration(t, reopened, telemetry.New(), orchestration.DefaultOptions())
	service.Poll(t.Context())
	fixture.readTask(t, nodes["dependent"].TaskID, task.Queued)
	completeWorkflowTask(t, fixture, nodes["dependent"], "", `{"sum":9}`)
	service.Poll(t.Context())
	finished := requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, `{"sum":9}`, "")
	defAfter, err := fixture.registry.GetVersion(t.Context(), fixture.scope, taskdefinition.VersionReference{Name: fixture.definition.Name, Version: 1})
	if err != nil || defAfter.ContentHash != defBefore.ContentHash {
		t.Fatalf("pinned task contract changed during upgrade: %v", err)
	}
	versionAfter, err := workflowDefinitions.GetVersion(t.Context(), fixture.scope, version.Name, version.Version)
	if err != nil || versionAfter.ContentHash != version.ContentHash || finished.DefinitionContentHash != version.ContentHash {
		t.Fatalf("pinned workflow contract changed during upgrade: %v", err)
	}
}

func newWorkflowOrchestration(t *testing.T, database *postgres.Database, observer orchestration.IObserver, options orchestration.Options) *orchestration.Service {
	t.Helper()
	service, err := orchestrationServiceFactory.NewPostgresService(database, observer, options)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func orchestrationNode(fixture lifecycleDatabaseFixture, key, mapping string, predecessors ...string) workflowdefinition.NodeSpec {
	node := workflowLifecycleNode(fixture, key, taskpolicy.Overrides{})
	node.Input = workflowdefinition.Mapping(mapping)
	node.DependsOn = predecessors
	return node
}

func admitOrchestrationRun(t *testing.T, fixture lifecycleDatabaseFixture, admission workflowrun.IService,
	key string, spec workflowdefinition.Spec,
) (workflowrun.Summary, map[string]workflowrun.Node) {
	t.Helper()
	run, created, err := admission.Submit(t.Context(), fixture.scope, workflowrun.SubmitRequest{
		Key: key, Input: []byte("null"), InlineDefinition: &spec,
	})
	if err != nil || !created {
		t.Fatalf("admit test workflow: %+v, %t, %v", run, created, err)
	}
	return run, readOrchestrationNodes(t, fixture, admission, run.ID)
}

func readOrchestrationNodes(t *testing.T, fixture lifecycleDatabaseFixture, admission workflowrun.IService, runID string) map[string]workflowrun.Node {
	t.Helper()
	page, err := admission.ListNodes(t.Context(), fixture.scope, runID, workflowrun.NodeQuery{})
	if err != nil {
		t.Fatal(err)
	}
	nodes := make(map[string]workflowrun.Node)
	for _, node := range page.Items {
		nodes[node.Key] = node
	}
	return nodes
}

func completeWorkflowTask(t *testing.T, fixture lifecycleDatabaseFixture, node workflowrun.Node, errorCode, result string) {
	t.Helper()
	item := fixture.readTask(t, node.TaskID, task.Queued)
	claim, assignment := fixture.claim(t, item, "worker-"+node.Key)
	completion := completionFor(claim, assignment)
	completion.ErrorCode = errorCode
	completion.Result = []byte(result)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, completion); err != nil {
		t.Fatal(err)
	}
}

func requireRunOutcome(t *testing.T, fixture lifecycleDatabaseFixture, admission workflowrun.IService, runID string,
	status workflowrun.Status, result, errorCode string,
) workflowrun.Run {
	t.Helper()
	run, err := admission.GetRun(t.Context(), fixture.scope, runID)
	if err != nil || run.Status != status || (run.FinishedAt == nil) != (status == workflowrun.Running) ||
		string(run.Result) != result || run.ErrorCode != errorCode {
		t.Fatalf("unexpected run %s status=%s result=%s error=%s finished=%v: %v", runID, run.Status, run.Result, run.ErrorCode, run.FinishedAt, err)
	}
	return run
}

type storedEvent struct {
	ID                     int64
	ProcessingAttemptCount int64
	NextEligibleAt         time.Time
	LastProcessingError    string
	ProcessedAt            *time.Time
}

func readEvent(t *testing.T, database *postgres.Database, taskID string) storedEvent {
	t.Helper()
	var event storedEvent
	result := database.ORM().Table("workflow_events").Where("task_id = ?", taskID).Take(&event)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	return event
}

func makeEventEligible(t *testing.T, fixture lifecycleDatabaseFixture, taskID string) {
	t.Helper()
	fixture.exec(t, "UPDATE workflow_events SET next_eligible_at = statement_timestamp() WHERE task_id = ?", taskID)
}
