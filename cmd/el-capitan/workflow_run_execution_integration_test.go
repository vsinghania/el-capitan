//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/orchestration"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	workflowDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/workflowdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	workflowRunServiceFactory "github.com/vsinghania/el-capitan/internal/workflowrun/factory"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestWorkflowTaskTerminalEvents(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	ctx := t.Context()
	scope, service := fixture.scope, fixture.execution
	admission := workflowLifecycleAdmission(t, fixture)
	modes := []string{
		"success", "permanent", "retry", "lease", "timeout", "invalid-suspension", "no-suspensions", "terminate", "expire", "resume",
	}
	attempts, noSuspensions := 1, 0
	nodes := make([]workflowdefinition.NodeSpec, 0, len(modes)+1)
	for _, key := range modes {
		policy := taskpolicy.Overrides{}
		if key == "lease" || key == "timeout" {
			policy.MaxAttempts = &attempts
		}
		if key == "no-suspensions" {
			policy.MaxSuspensions = &noSuspensions
		}
		nodes = append(nodes, workflowLifecycleNode(fixture, key, policy))
	}
	blocked := workflowLifecycleNode(fixture, "blocked", taskpolicy.Overrides{})
	blocked.DependsOn = []string{"success"}
	nodes = append(nodes, blocked)
	run, _, err := admission.Submit(ctx, scope, workflowrun.SubmitRequest{
		Key: "event-modes", Input: []byte("null"),
		InlineDefinition: &workflowdefinition.Spec{Nodes: nodes, Output: workflowdefinition.Mapping("null")},
	})
	if err != nil {
		t.Fatal(err)
	}
	node, err := admission.GetNode(ctx, scope, run.ID, "blocked")
	if err != nil || node.Status != task.Blocked {
		t.Fatalf("blocked node: %+v, %v", node, err)
	}
	blockedClaim := execution.Claim{
		WorkerID: "workflow-worker", RequestID: "blocked-request", TaskID: node.TaskID,
		DefinitionVersionID: fixture.versionID, DispatchID: "unused-dispatch",
	}
	if assignment, err := service.ClaimDispatch(ctx, scope, blockedClaim); err != nil || assignment != nil ||
		fixture.dispatchCount(t, node.TaskID) != 0 || len(fixture.history(t, node.TaskID)) != 0 {
		t.Fatalf("blocked task was executable: %+v, %v", assignment, err)
	}
	for _, key := range modes {
		t.Run(key, func(t *testing.T) {
			node, err := admission.GetNode(t.Context(), scope, run.ID, key)
			if err != nil {
				t.Fatal(err)
			}
			accepted := fixture.readTask(t, node.TaskID, task.Queued)
			claim, assignment := fixture.claim(t, accepted, key)
			switch key {
			case "success", "permanent":
				testTerminalCompletion(t, fixture, run.ID, claim, assignment, key)
			case "retry":
				for number := 1; number <= accepted.Policy.MaxAttempts; number++ {
					completion := completionFor(claim, assignment)
					completion.ErrorCode = execution.RetryableFailure
					if err := service.CompleteAttempt(t.Context(), scope, completion); err != nil {
						t.Fatal(err)
					}
					if number == accepted.Policy.MaxAttempts {
						break
					}
					fixture.readTask(t, accepted.ID, task.RetryWait)
					assertWorkflowEventCount(t, fixture.database, run.ID, node.ID, node.TaskID, 0)
					fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE id = ?", accepted.ID)
					fixture.sweepTogether(t)
					claim, assignment = fixture.claim(t, accepted, fmt.Sprintf("retry-%d", number+1))
				}
				failed := fixture.readTask(t, accepted.ID, task.Failed)
				if failed.ErrorCode != execution.AttemptsExhausted || failed.FailureCount != accepted.Policy.MaxAttempts {
					t.Fatalf("retry exhaustion: %+v", failed)
				}
			case "lease", "timeout":
				attemptStatus := execution.LeaseExpired
				if key == "lease" {
					fixture.expireLease(t, assignment.AttemptID)
				} else {
					attemptStatus = execution.TimedOut
					fixture.exec(t, `
						UPDATE attempts SET started_at = statement_timestamp() - interval '2 seconds',
						    deadline_at = statement_timestamp() - interval '1 second',
						    lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = ?
					`, assignment.AttemptID)
				}
				fixture.sweepTogether(t)
				fixture.readTask(t, accepted.ID, task.Failed)
				if attempts := fixture.history(t, node.TaskID); len(attempts) != 1 || attempts[0].Status != attemptStatus {
					t.Fatalf("recovery history: %+v", attempts)
				}
			default:
				testWorkflowSuspensionEvent(t, fixture, run.ID, node, claim, assignment, key)
			}
			assertWorkflowEventCount(t, fixture.database, run.ID, node.ID, node.TaskID, 1)
		})
	}

	standalone := fixture.submit(t, "event-modes")
	claim, assigned := fixture.claim(t, standalone, "standalone")
	completion := completionFor(claim, assigned)
	completion.Result = []byte(`{"sum":6}`)
	if err := service.CompleteAttempt(ctx, scope, completion); err != nil {
		t.Fatal(err)
	}
	assertWorkflowEventCount(t, fixture.database, "", "", standalone.ID, 0)

	reopened, err := postgres.Open(ctx, fixture.dbOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, key := range modes {
		node, err := admission.GetNode(ctx, scope, run.ID, key)
		if err != nil {
			t.Fatal(err)
		}
		assertWorkflowEventCount(t, reopened, run.ID, node.ID, node.TaskID, 1)
	}
	snapshot, err := admission.GetRun(ctx, scope, run.ID)
	if err != nil || snapshot.Status != workflowrun.Running || snapshot.FinishedAt != nil {
		t.Fatalf("run left admission state: %+v, %v", snapshot, err)
	}
}

func testTerminalCompletion(t *testing.T, fixture lifecycleDatabaseFixture, runID string, claim execution.Claim, assignment *execution.Assignment, mode string) {
	t.Helper()
	completion := completionFor(claim, assignment)
	status := task.Failed
	if mode == "success" {
		completion.Result = []byte(`{"sum":6}`)
		status = task.Succeeded
	} else {
		completion.ErrorCode = execution.PermanentFailure
	}
	// Event insertion must roll back both completion writes.
	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_terminal_write CHECK (false) NOT VALID")
	if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, completion); err == nil {
		t.Fatal("completion committed despite event insertion failure")
	}
	fixture.readTask(t, claim.TaskID, task.Running)
	if history := fixture.history(t, claim.TaskID); len(history) != 1 || history[0].Status != "running" {
		t.Fatalf("attempt failed to roll back: %+v", history)
	}
	fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_terminal_write")

	// Future orchestration can hold the run lock while this transaction
	// finishes. Postgres must not acquire a conflicting event FK lock.
	tx := fixture.database.ORM().Begin()
	defer tx.Rollback()
	if err := tx.Exec("SELECT id FROM workflow_runs WHERE id = ? FOR UPDATE", runID).Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for range 2 {
		if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, completion); err != nil {
			t.Fatal(err)
		}
	}
	fixture.readTask(t, claim.TaskID, status)
}

func testWorkflowSuspensionEvent(t *testing.T, fixture lifecycleDatabaseFixture, runID string, node workflowrun.Node, claim execution.Claim, assignment *execution.Assignment, mode string) {
	t.Helper()
	ctx, service, scope := t.Context(), fixture.execution, fixture.scope
	owner := ownerFor(claim, assignment)
	checkpoint := execution.CheckpointOperation{Ownership: owner, OperationID: "checkpoint", State: []byte("null")}
	if revision, err := service.Checkpoint(ctx, scope, checkpoint); err != nil || revision != 1 {
		t.Fatalf("workflow checkpoint: %d, %v", revision, err)
	}
	suspend := execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{
			Ownership: owner, OperationID: "suspend", ExpectedRevision: 1, State: []byte("true"),
		},
		Request: []byte("null"),
	}
	if mode == "invalid-suspension" {
		suspend.Request = []byte("invalid JSON")
	}
	if mode == "expire" {
		suspend.TimeoutMS = new(int64(60000))
	}
	result, err := service.Suspend(ctx, scope, suspend)
	if err != nil {
		t.Fatal(err)
	}
	if mode == "invalid-suspension" || mode == "no-suspensions" {
		code := execution.InvalidSuspension
		if mode == "no-suspensions" {
			code = execution.SuspensionBudgetExhausted
		}
		replay, err := service.Suspend(ctx, scope, suspend)
		if err != nil || replay != result || result.ErrorCode != code ||
			fixture.readTask(t, node.TaskID, task.Failed).ErrorCode != code {
			t.Fatalf("terminal suspension or replay: %+v %+v %v", result, replay, err)
		}
		return
	}
	fixture.readTask(t, node.TaskID, task.Suspended)
	assertWorkflowEventCount(t, fixture.database, runID, node.ID, node.TaskID, 0)
	target := execution.SuspensionTarget{TaskID: node.TaskID, SuspensionID: result.SuspensionID}
	switch mode {
	case "terminate":
		request := execution.TerminateRequest{SuspensionTarget: target, Key: "terminate", Reason: "test termination"}
		for range 2 {
			if _, err := service.Terminate(ctx, scope, request); err != nil {
				t.Fatal(err)
			}
		}
		if got := fixture.readTask(t, node.TaskID, task.Failed).ErrorCode; got != execution.SuspensionTerminated {
			t.Fatalf("termination error code: %s", got)
		}
	case "expire":
		fixture.exec(t, `
			UPDATE task_suspensions SET suspended_at = statement_timestamp() - interval '2 seconds',
			    expires_at = statement_timestamp() - interval '1 second' WHERE id = ?
		`, result.SuspensionID)
		fixture.sweepTogether(t)
		if got := fixture.readTask(t, node.TaskID, task.Failed).ErrorCode; got != execution.SuspensionTimeout {
			t.Fatalf("expiration error code: %s", got)
		}
	case "resume":
		if _, err := service.Resume(ctx, scope, execution.ResumeRequest{SuspensionTarget: target, Key: "resume", Input: []byte("null")}); err != nil {
			t.Fatal(err)
		}
		queued := fixture.readTask(t, node.TaskID, task.Queued)
		assertWorkflowEventCount(t, fixture.database, runID, node.ID, node.TaskID, 0)
		newClaim, resumed := fixture.claim(t, queued, "resumed")
		if resumed.PendingResume == nil || string(resumed.PendingResume.Input) != "null" ||
			resumed.CheckpointRevision != 2 || resumed.FencingToken != 2 {
			t.Fatalf("resumed workflow task: %+v", resumed)
		}
		completion := completionFor(newClaim, resumed)
		completion.Result = []byte(`{"sum":6}`)
		if err := service.CompleteAttempt(ctx, scope, completion); err != nil {
			t.Fatal(err)
		}
		fixture.readTask(t, node.TaskID, task.Succeeded)
	}
}

func TestWorkflowRunDispatchAfterBrokerRecovery(t *testing.T) {
	broker := integrationtest.NewTCPPartition(t, os.Getenv("TEST_BROKER_URL"), "5672")
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), integrationDefinition(integrationTaskType()), broker.URL)
	startWorkflowOrchestration(t, fixture.ctx, fixture.database)
	client := workflowRunTestClient(t, fixture.endpoint, fixture.actor)

	rootBStarted := make(chan struct{}, 1)
	releaseRootB := make(chan struct{})
	startLifecycleWorker(t, fixture, fixture.brokerURL, "workflow-runner", time.Second,
		func(ctx context.Context, item elcapitan.Task) (elcapitan.HandlerResult, error) {
			var input struct{ Numbers []int }
			if err := json.Unmarshal(item.Input, &input); err != nil {
				return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
			}
			sum := 0
			for _, n := range input.Numbers {
				sum += n
			}
			if sum == 15 {
				select {
				case rootBStarted <- struct{}{}:
				case <-ctx.Done():
					return elcapitan.HandlerResult{}, ctx.Err()
				}
				select {
				case <-releaseRootB:
				case <-ctx.Done():
					return elcapitan.HandlerResult{}, ctx.Err()
				}
			}
			return elcapitan.Success(json.RawMessage(fmt.Sprintf(`{"sum":%d}`, sum))), nil
		},
	)
	broker.SetOnline(false)
	ref := elcapitan.DefinitionReference{Name: fixture.taskName, Version: 1}
	run, created, err := client.SubmitWorkflow(fixture.ctx, elcapitan.SubmitWorkflowRequest{
		IdempotencyKey: "offline-workflow", Input: json.RawMessage("null"),
		InlineDefinition: &elcapitan.InlineWorkflowDefinition{
			Nodes: []elcapitan.WorkflowNode{
				runTestNode("root-a", ref, `{"numbers":[1,2,3]}`),
				runTestNode("root-b", ref, `{"numbers":[4,5,6]}`),
				runTestNode("join", ref, `{"numbers":[{"$ref":{"source":"node_output","node":"root-a","pointer":"/sum"}},{"$ref":{"source":"node_output","node":"root-b","pointer":"/sum"}}]}`, "root-a", "root-b"),
				runTestNode("final", ref, `{"numbers":[{"$ref":{"source":"node_output","node":"root-a","pointer":"/sum"}},{"$ref":{"source":"node_output","node":"join","pointer":"/sum"}}]}`, "join"),
			},
			Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"final","pointer":""}}`),
		},
	})
	if err != nil || !created {
		t.Fatalf("admit workflow while publisher is offline: %+v, %t, %v", run, created, err)
	}
	assertRunTableCounts(t, fixture.database, 1, 4, 3, 4, 2, 0)
	broker.SetOnline(true)
	awaitSignal(t, fixture.ctx, rootBStarted)
	join, err := client.GetWorkflowNode(fixture.ctx, run.ID, "join")
	if err != nil || join.Status != elcapitan.TaskStatusBlocked {
		t.Fatalf("fan-in did not wait for root-b: %+v, %v", join, err)
	}

	broker.SetOnline(false)
	close(releaseRootB)
	fixture.awaitTaskStatus(t, join.TaskID, elcapitan.TaskStatusQueued)
	var unpublished int
	if err := fixture.database.ORM().Raw("SELECT count(*) FROM outbox WHERE task_id = ? AND published_at IS NULL", join.TaskID).
		Row().Scan(&unpublished); err != nil || unpublished != 1 {
		t.Fatalf("broker-independent activation created %d pending dispatches: %v", unpublished, err)
	}

	broker.SetOnline(true)
	final, err := client.GetWorkflowNode(fixture.ctx, run.ID, "final")
	if err != nil {
		t.Fatal(err)
	}
	awaitSucceededResult(t, fixture.ctx, client, final.TaskID, `{"sum":27}`)
	awaitWorkerCondition(t, fixture.ctx, "workflow result", func() bool {
		detail, err := client.GetWorkflowRun(fixture.ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if detail.Status == elcapitan.WorkflowRunRunning {
			return false
		}
		if detail.Status != elcapitan.WorkflowRunSucceeded || string(detail.Result) != `{"sum":27}` || detail.FinishedAt == nil {
			t.Fatalf("final workflow result: %+v", detail)
		}
		return true
	})
	assertRunTableCounts(t, fixture.database, 1, 4, 3, 4, 4, 4)
}

func startWorkflowOrchestration(t *testing.T, parent context.Context, database *postgres.Database) {
	t.Helper()
	options := orchestration.DefaultOptions()
	options.PollInterval = 10 * time.Millisecond
	service := newWorkflowOrchestration(t, database, telemetry.New(), options)
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		service.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		awaitCleanupSignal(t, done)
	})
}

func workflowLifecycleAdmission(t *testing.T, fixture lifecycleDatabaseFixture) workflowrun.IService {
	t.Helper()
	limits := taskpolicy.DefaultPolicyLimits()
	definitions, err := workflowDefinitionServiceFactory.NewPostgresService(fixture.database, fixture.registry, limits)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := workflowRunServiceFactory.NewPostgresService(fixture.database, definitions, fixture.registry, limits)
	if err != nil {
		t.Fatal(err)
	}
	return admission
}

func workflowLifecycleNode(fixture lifecycleDatabaseFixture, key string, policy taskpolicy.Overrides) workflowdefinition.NodeSpec {
	return workflowdefinition.NodeSpec{
		Key: key, Kind: workflowdefinition.TaskNode, Input: workflowdefinition.Mapping(`{"numbers":[1,2,3]}`),
		Definition: taskdefinition.VersionReference{Name: fixture.definition.Name, Version: 1}, Policy: policy,
	}
}

func assertWorkflowEventCount(t *testing.T, db *postgres.Database, runID, nodeID, taskID string, count int) {
	t.Helper()
	var rows []struct {
		TenantID       string
		WorkflowRunID  string
		RuntimeNodeID  string
		EventType      string
		CreatedAt      time.Time
		NextEligibleAt time.Time
		ProcessedAt    *time.Time
	}
	if err := db.ORM().Table("workflow_events").Where("task_id = ?", taskID).Find(&rows).Error; err != nil || len(rows) != count {
		t.Fatalf("events for task %s: %+v, %v, want %d", taskID, rows, err, count)
	}
	for _, row := range rows {
		if row.TenantID == "" || row.WorkflowRunID != runID || row.RuntimeNodeID != nodeID ||
			row.EventType != "task_terminal" || !row.CreatedAt.Equal(row.NextEligibleAt) || row.ProcessedAt != nil {
			t.Fatalf("incorrect pending event: %+v", row)
		}
	}
}

func TestServerRegistersLifecycleService(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	metrics := telemetry.New()
	processes, err := assembleBackgroundProcesses(database, serverOptions{
		Runtime: config.Server{
			BrokerURL:     os.Getenv("TEST_BROKER_URL"),
			Lifecycle:     execution.DefaultLifecycleOptions(),
			Orchestration: orchestration.DefaultOptions(),
			Scheduler:     schedule.DefaultSchedulerOptions(),
		},
		PolicyLimits:             taskpolicy.DefaultPolicyLimits(),
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
	}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	if len(processes) != 4 {
		t.Fatalf("registered %d services, want 4", len(processes))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		processes[1](ctx)
	}()
	defer func() {
		cancel()
		integrationtest.AwaitCleanup(t, done)
	}()
	for _, kind := range []execution.SweepKind{
		execution.RecoverExpired,
		execution.ActivateRetries,
		execution.ReconcileDispatches,
		execution.ExpireSuspensions,
	} {
		integrationtest.Await(t, ctx, string(kind)+" scan", func() bool {
			response := httptest.NewRecorder()
			metrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
			return strings.Contains(response.Body.String(), fmt.Sprintf("workflow_execution_scan_lag_seconds{scan=%q}", kind))
		})
	}
}

func TestWorkflowRunReferenceConsumer(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	actor := newIntegrationActor(t, database, "workflow-consumer")
	brokerURL := os.Getenv("TEST_BROKER_URL")
	ctx, server := startWorkflowEngine(t, database, actor, 35*time.Second)
	runIndependentExample(t, ctx, server.URL, actor.key, brokerURL, "workflow-runs", "main.go", "scenarios.go")
	assertRunTableCounts(t, database, 3, 12, 10, 12, 12, 12)
	var succeeded, failed, skipped, pending int
	awaitWorkerCondition(t, ctx, "acknowledge all example workflow events", func() bool {
		err := database.ORM().Raw(`
			SELECT
			    (SELECT count(*) FROM workflow_runs WHERE status = 'succeeded'),
			    (SELECT count(*) FROM workflow_runs WHERE status = 'failed' AND error_code = 'task_failed'),
			    (SELECT count(*) FROM tasks WHERE status = 'skipped' AND attempt_count = 0 AND current_dispatch_id IS NULL),
			    (SELECT count(*) FROM workflow_events WHERE processed_at IS NULL)
		`).Row().Scan(&succeeded, &failed, &skipped, &pending)
		if err != nil {
			t.Fatal(err)
		}
		return pending == 0
	})
	if succeeded != 2 || failed != 1 || skipped != 1 {
		t.Fatalf("example outcomes: %d succeeded, %d failed, %d skipped", succeeded, failed, skipped)
	}
	runIndependentExample(t, ctx, server.URL, actor.key, brokerURL, "planning-worker", "main.go")
}

// startWorkflowEngine serves the API and every background process in the
// caller's schema until cleanup. It removes the actor's task queues.
func startWorkflowEngine(t *testing.T, database *postgres.Database, actor integrationActor, timeout time.Duration) (context.Context, *httptest.Server) {
	t.Helper()
	brokerURL := os.Getenv("TEST_BROKER_URL")
	metrics := telemetry.New()
	options := serverOptions{
		Runtime: config.Server{
			BrokerURL: brokerURL, RequestTimeout: 3 * time.Second,
			Lifecycle: execution.DefaultLifecycleOptions(), Orchestration: orchestration.DefaultOptions(),
			Schedules: schedule.DefaultServiceOptions(), Scheduler: schedule.DefaultSchedulerOptions(),
		},
		PolicyLimits: taskpolicy.DefaultPolicyLimits(), DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
	}
	processes, err := assembleBackgroundProcesses(database, options, metrics)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := buildHandler(database, options, metrics)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	var background sync.WaitGroup
	for _, process := range processes {
		background.Go(func() { process(ctx) })
	}
	t.Cleanup(func() {
		cancel()
		background.Wait()
		cleanupContext, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelCleanup()
		service := testDefinitionService(t, database)
		definitions, err := service.ListDefinitions(cleanupContext, actor.scope, taskdefinition.DefinitionQuery{})
		if err != nil {
			t.Error(err)
			return
		}
		for _, definition := range definitions.Items {
			version, err := service.GetVersion(cleanupContext, actor.scope,
				taskdefinition.VersionReference{Name: definition.Name, Version: 1})
			if err != nil {
				t.Error(err)
				continue
			}
			removeOwnedQueues(t, brokerURL, string(actor.scope.TenantID), version.ID)
		}
	})
	return ctx, server
}

func runIndependentExample(t *testing.T, ctx context.Context, endpoint, key, brokerURL, example string, sourceNames ...string) {
	t.Helper()
	binary := buildIndependentExample(t, ctx, example, sourceNames)
	command := exec.CommandContext(ctx, binary)
	command.Env = append(os.Environ(), "WORKFLOW_API_KEY="+key, "WORKFLOW_SERVICE_URL="+endpoint, "BROKER_URL="+brokerURL)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("independent %s example failed: %v\n%s", example, err, output)
	} else {
		t.Logf("independent %s example:\n%s", example, output)
	}
}

func buildIndependentExample(t *testing.T, ctx context.Context, example string, sourceNames []string) string {
	t.Helper()
	repository, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	sdk := filepath.Join(repository, "sdk", "go")
	directory := t.TempDir()
	sourceFiles := map[string]string{"go.sum": filepath.Join(sdk, "go.sum")}
	for _, name := range sourceNames {
		sourceFiles[name] = filepath.Join(sdk, "examples", example, name)
	}
	for name, path := range sourceFiles {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, name), source, 0600); err != nil {
			t.Fatal(err)
		}
	}
	module := "module example.com/workflow-consumer\n\ngo 1.27.0\n\n" +
		"require github.com/vsinghania/el-capitan/sdk/go v0.0.0\n" +
		"replace github.com/vsinghania/el-capitan/sdk/go => " + strconv.Quote(sdk) + "\n"
	if err := os.WriteFile(filepath.Join(directory, "go.mod"), []byte(module), 0600); err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(directory, "consumer")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	command := exec.CommandContext(ctx, "go", "build", "-mod=mod", "-o", binary, ".")
	command.Dir = directory
	// The build and full module graph may resolve different subsets of the
	// pinned dependencies. Both use the caller's normal Go proxy configuration.
	command.Env = append(os.Environ(), "GOWORK=off")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build %s as independent consumer: %v\n%s", example, err, output)
	}
	graph := exec.CommandContext(ctx, "go", "list", "-m", "-f", "{{.Path}}", "all")
	graph.Dir, graph.Env = command.Dir, command.Env
	output, err := graph.CombinedOutput()
	if err != nil {
		t.Fatalf("inspect independent consumer graph: %v\n%s", err, output)
	}
	for _, module := range strings.Fields(string(output)) {
		if module == "github.com/vsinghania/el-capitan" {
			t.Fatal("independent consumer depends on the engine module")
		}
	}
	return binary
}
