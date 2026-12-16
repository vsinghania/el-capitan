//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/orchestration"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestRetrySurvivesIsolatedPostgresServiceAndWorkerRestart(t *testing.T) {
	if os.Getenv("PHASE4_TEST_DATABASE_RESTART") != "1" {
		t.Skip("run make test-phase4-restart to provision an isolated PostgreSQL container")
	}
	databaseOptions, containerID := startRestartTestDatabase(t)
	if err := postgres.Migrate(t.Context(), databaseOptions, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	database, err := postgres.Open(t.Context(), databaseOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	brokerURL := os.Getenv("TEST_BROKER_URL")
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 8 * time.Second
	definition.Policy.RetryCap = 8 * time.Second
	actor := newIntegrationActor(t, database, "restart")

	// Pause the scheduler by using a long first interval. The retry must
	// remain durable until the restarted service owns its activation.
	options := execution.DefaultLifecycleOptions()
	options.RetryInterval = time.Hour
	before := startLifecycleHTTPFixture(t, database, actor, options, definition, brokerURL)
	success := submitLifecycleTask(t, before, "finished-before-restart", 202)
	fast, _ := startWorkerProcess(t, before, "before-worker", "fast")
	before.awaitTaskStatus(t, success.ID, "succeeded")
	fast.Kill(t)

	accepted := submitLifecycleTask(t, before, "retry-across-restart", 202)
	failing, _ := startWorkerProcess(t, before, "before-retry-worker", "retry")
	waiting := before.awaitTaskStatus(t, accepted.ID, "retry_wait")
	if waiting.NextEligibleAt == nil || waiting.AttemptCount != 1 {
		t.Fatalf("retry state before restart: %+v", waiting)
	}
	failing.Kill(t)

	suspendedTask := submitLifecycleTask(t, before, "suspension-across-restart", http.StatusAccepted)
	stopSuspending, suspendingDone := startLifecycleWorker(t, before, brokerURL, "suspension-before-restart", time.Second,
		func(context.Context, workflow.Task) (workflow.HandlerResult, error) {
			return workflow.Suspend(workflow.Suspension{
				Checkpoint: json.RawMessage(`{"retained":true}`),
				Request:    json.RawMessage(`{"question":"resume after restart"}`),
			}), nil
		})
	suspended := before.awaitTaskStatus(t, suspendedTask.ID, "suspended")
	stopSuspending()
	awaitCleanupSignal(t, suspendingDone)
	beforeClient := workflowRunTestClient(t, before.endpoint, actor)
	workflowRun, created, err := beforeClient.SubmitWorkflow(before.ctx, workflow.SubmitWorkflowRequest{
		IdempotencyKey: "workflow-across-restart", Input: json.RawMessage("{}"),
		InlineDefinition: &workflow.InlineWorkflowDefinition{
			Nodes: []workflow.WorkflowNode{
				runTestNode("root", workflow.DefinitionReference{Name: before.taskName, Version: 1},
					`{"$ref":{"source":"workflow_input","pointer":"/missing"}}`),
				runTestNode("dependent", workflow.DefinitionReference{Name: before.taskName, Version: 1}, "{}", "root"),
			},
			Output: json.RawMessage("null"),
		},
	})
	if err != nil || !created {
		t.Fatalf("workflow admission before restart: %+v, %t, %v", workflowRun, created, err)
	}
	failedNode, err := beforeClient.GetWorkflowNode(before.ctx, workflowRun.ID, "root")
	if err != nil || failedNode.Status != "failed" {
		t.Fatalf("root preparation before restart: %+v, %v", failedNode, err)
	}
	assertWorkflowEventCount(t, database, workflowRun.ID, failedNode.ID, failedNode.TaskID, 1)
	runTestSQL(t, database, "ALTER TABLE workflow_events ADD CONSTRAINT reject_ack CHECK (processed_at IS NULL) NOT VALID")
	newWorkflowOrchestration(t, database, telemetry.New(), orchestration.DefaultOptions()).Poll(t.Context())
	runTestSQL(t, database, "ALTER TABLE workflow_events DROP CONSTRAINT reject_ack")
	orchestrationRetry := readEvent(t, database, failedNode.TaskID)
	if orchestrationRetry.ProcessedAt != nil || orchestrationRetry.ProcessingAttemptCount != 1 ||
		orchestrationRetry.LastProcessingError != "persistence_error" {
		t.Fatalf("workflow orchestration retry was not persisted: %+v", orchestrationRetry)
	}
	before.stop()
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	dockerRestartCommand(t, t.Context(), "restart", "--time", "5", containerID)
	// Docker may choose a fresh host port for a dynamic publication.
	connectionURL, err := url.Parse(databaseOptions.URL)
	if err != nil {
		t.Fatal("invalid generated database URL")
	}
	connectionURL.Host = dockerRestartCommand(t, t.Context(), "port", containerID, "5432/tcp")
	databaseOptions.URL = connectionURL.String()
	awaitRestartTestDatabase(t, databaseOptions)
	reopened, err := postgres.Open(t.Context(), databaseOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })

	retainedEvent := readEvent(t, reopened, failedNode.TaskID)
	if retainedEvent.ID != orchestrationRetry.ID || retainedEvent.ProcessedAt != nil ||
		retainedEvent.ProcessingAttemptCount != orchestrationRetry.ProcessingAttemptCount ||
		retainedEvent.LastProcessingError != orchestrationRetry.LastProcessingError ||
		!retainedEvent.NextEligibleAt.Equal(orchestrationRetry.NextEligibleAt) {
		t.Fatalf("orchestration obligation did not survive PostgreSQL restart: %+v", retainedEvent)
	}
	var persisted time.Time
	if err := reopened.ORM().Raw("SELECT next_eligible_at FROM tasks WHERE id = ?", accepted.ID).Row().Scan(&persisted); err != nil ||
		!persisted.Equal(*waiting.NextEligibleAt) {
		t.Fatalf("retry time did not survive PostgreSQL restart: %v, %v", persisted, err)
	}

	options.RetryInterval = 20 * time.Millisecond
	after := startLifecycleHTTPFixture(t, reopened, actor, options, definition, brokerURL)
	fastAfterRestart, assignment := startWorkerProcess(t, after, "after-worker", "fast")
	finished := after.awaitTaskStatus(t, accepted.ID, "succeeded")
	history := after.readHistory(t, accepted.ID)
	terminal := after.awaitTaskStatus(t, success.ID, "succeeded")
	if assignment.TaskID != accepted.ID || finished.AttemptCount != 2 || len(history) != 2 ||
		history[0].ErrorCode != execution.RetryableFailure || history[1].Number != 2 ||
		history[1].StartedAt.Before(persisted) || terminal.AttemptCount != 1 ||
		len(after.readHistory(t, success.ID)) != 1 {
		t.Fatalf("incorrect state after retained-data restart: task=%+v attempts=%+v original=%+v", finished, history, terminal)
	}
	fastAfterRestart.Kill(t)
	snapshot := after.awaitTaskStatus(t, suspendedTask.ID, "suspended")
	if snapshot.ActiveSuspension == nil || snapshot.ActiveSuspension.ID != suspended.ActiveSuspension.ID || snapshot.CheckpointRevision != 1 {
		t.Fatalf("suspension did not survive the PostgreSQL restart: %+v", snapshot)
	}
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: after.endpoint, APIKey: actor.key})
	if err != nil {
		t.Fatal(err)
	}
	startWorkflowOrchestration(t, after.ctx, reopened)
	awaitWorkerCondition(t, after.ctx, "workflow finalized after database restart", func() bool {
		run, err := client.GetWorkflowRun(after.ctx, workflowRun.ID)
		if err != nil {
			t.Fatal(err)
		}
		if run.Status == workflow.WorkflowRunRunning {
			return false
		}
		if run.Status != workflow.WorkflowRunFailed || run.ErrorCode != orchestration.TaskFailed || run.FinishedAt == nil {
			t.Fatalf("incorrect workflow outcome after database restart: %+v", run)
		}
		return true
	})
	skipped, err := client.GetWorkflowNode(after.ctx, workflowRun.ID, "dependent")
	if err != nil || skipped.Status != workflow.TaskStatusSkipped {
		t.Fatalf("dependency propagation did not recover after PostgreSQL restart: %+v, %v", skipped, err)
	}
	afterNode, err := client.GetWorkflowNode(after.ctx, workflowRun.ID, "root")
	if err != nil || afterNode.ID != failedNode.ID || afterNode.TaskID != failedNode.TaskID || afterNode.Status != "failed" {
		t.Fatalf("workflow DAG did not survive restart: %+v, %v", afterNode, err)
	}
	if _, err := client.ResumeTask(after.ctx, suspendedTask.ID, snapshot.ActiveSuspension.ID, workflow.ResumeTaskRequest{
		IdempotencyKey: "resume-after-database-restart", Input: json.RawMessage("null"),
	}); err != nil {
		t.Fatal(err)
	}
	startLifecycleWorker(t, after, brokerURL, "replacement-after-restart", time.Second,
		func(_ context.Context, task workflow.Task) (workflow.HandlerResult, error) {
			if task.TaskID != suspendedTask.ID || string(task.CheckpointState) != `{"retained":true}` ||
				task.PendingResume == nil || string(task.PendingResume.Input) != "null" {
				return workflow.HandlerResult{}, workflow.Permanent(fmt.Errorf("restart did not preserve the execution snapshot"))
			}
			return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
		})
	after.awaitTaskStatus(t, suspendedTask.ID, "succeeded")
}

func startRestartTestDatabase(t *testing.T) (postgres.Options, string) {
	t.Helper()
	password := rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	containerID := dockerRestartCommand(t, ctx, "run", "--detach",
		"--publish", "127.0.0.1::5432",
		"--env", "POSTGRES_PASSWORD="+password,
		"--env", "POSTGRES_USER=workflow",
		"--env", "POSTGRES_DB=workflow",
		"public.ecr.aws/docker/library/postgres:18.7",
	)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		dockerRestartCommand(t, ctx, "rm", "-f", "-v", containerID)
	})
	address := dockerRestartCommand(t, ctx, "port", containerID, "5432/tcp")
	databaseURL := (&url.URL{
		Scheme: "postgres", Host: address, User: url.UserPassword("workflow", password),
		Path: "/workflow", RawQuery: "sslmode=disable",
	}).String()
	options := postgres.Options{URL: databaseURL, ConnectTimeout: time.Second, MaxOpenConns: 8, MaxIdleConns: 2}
	awaitRestartTestDatabase(t, options)
	return options, containerID
}

func awaitRestartTestDatabase(t *testing.T, options postgres.Options) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	awaitWorkerCondition(t, ctx, "isolated PostgreSQL to start", func() bool {
		database, err := postgres.Open(ctx, options)
		if err != nil {
			return false
		}
		_ = database.Close()
		return true
	})
}

func dockerRestartCommand(t *testing.T, ctx context.Context, arguments ...string) string {
	t.Helper()
	output, err := exec.CommandContext(ctx, "docker", arguments...).Output()
	if err != nil {
		t.Fatalf("isolated PostgreSQL docker %s failed: %v", arguments[0], err)
	}
	return strings.TrimSpace(string(output))
}
