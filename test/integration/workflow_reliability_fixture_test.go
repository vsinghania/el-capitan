//go:build integration && reliability

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

type reliabilityFixture struct {
	database  *postgres.Database
	options   postgres.Options
	actor     integrationtest.Actor
	brokerURL string
	taskName  string
	versionID string
}

func newReliabilityFixture(t *testing.T, brokerURL string) reliabilityFixture {
	t.Helper()
	return newReliabilityFixtureForContract(t, brokerURL, integrationtest.DefaultContract(integrationtest.TaskName()))
}

func newReliabilityFixtureForContract(t *testing.T, brokerURL string, definition integrationtest.Contract) reliabilityFixture {
	t.Helper()
	database, options := postgrestest.New(t, true)
	actor := integrationtest.NewActor(t, database, "reliability")
	version := integrationtest.RegisterDefinition(t, integrationtest.DefinitionService(t, database), actor.Scope, definition)
	t.Cleanup(func() { integrationtest.RemoveQueues(t, brokerURL, string(actor.Scope.TenantID), version.ID) })
	return reliabilityFixture{database: database, options: options, actor: actor,
		brokerURL: brokerURL, taskName: definition.Name, versionID: version.ID}
}

func (fixture reliabilityFixture) startWorker(t *testing.T, ctx context.Context, endpoint, id string, handler workflow.Handler) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	return integrationtest.StartWorker(t, ctx, workflow.WorkerOptions{
		ServiceURL: endpoint, APIKey: fixture.actor.Key, BrokerURL: fixture.brokerURL, WorkerID: id,
		ShutdownDrain: time.Second,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			{Name: fixture.taskName, Version: 1}: {Handler: handler},
		},
	})
}

func (fixture reliabilityFixture) submit(t *testing.T, ctx context.Context, endpoint string) workflow.WorkflowRunNode {
	t.Helper()
	client := integrationtest.Client(t, endpoint, fixture.actor.Key)
	run, created, err := client.SubmitWorkflow(ctx, workflow.SubmitWorkflowRequest{
		IdempotencyKey: "commit-boundary", Input: json.RawMessage("{}"),
		InlineDefinition: &workflow.InlineWorkflowDefinition{
			Nodes:  []workflow.WorkflowNode{integrationtest.WorkflowNode("task", workflow.DefinitionReference{Name: fixture.taskName, Version: 1}, "{}")},
			Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"task","pointer":""}}`),
		},
	})
	if err != nil || !created {
		t.Fatalf("submit workflow: %+v, %t, %v", run, created, err)
	}
	node, err := client.GetWorkflowNode(ctx, run.ID, "task")
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func suspendReliabilityTask(context.Context, workflow.Task) (workflow.HandlerResult, error) {
	return workflow.Suspend(workflow.Suspension{
		Checkpoint: json.RawMessage(reliabilityCheckpoint), Request: json.RawMessage(`{"question":"continue?"}`),
	}), nil
}

func reliabilityResumeRequest() workflow.ResumeTaskRequest {
	return workflow.ResumeTaskRequest{IdempotencyKey: "resume-once", Input: json.RawMessage(reliabilityResume)}
}

func (fixture reliabilityFixture) requireSuspended(t *testing.T, ctx context.Context, client *workflow.Client, taskID, suspensionID string) {
	t.Helper()
	snapshot, err := client.GetTask(ctx, taskID)
	if err != nil || snapshot.Status != workflow.TaskStatusSuspended || snapshot.ActiveSuspension == nil ||
		snapshot.ActiveSuspension.ID != suspensionID || snapshot.AttemptCount != 1 ||
		snapshot.SuspensionCount != 1 || snapshot.FailureCount != 0 || snapshot.CheckpointRevision != 1 || snapshot.HasPendingResume {
		t.Fatalf("incorrect retained suspension: %+v, %v", snapshot, err)
	}
	attempts, err := client.ListTaskAttempts(ctx, taskID, workflow.ListTaskAttemptsOptions{})
	if err != nil || len(attempts.Items) != 1 || attempts.Items[0].Status != "suspended" ||
		attempts.Items[0].FinishedAt == nil || attempts.Items[0].FencingToken != 1 {
		t.Fatalf("original attempt was not terminated by suspension: %+v, %v", attempts, err)
	}
	history, err := client.GetTaskSuspension(ctx, taskID, suspensionID)
	if err != nil || history.Status != "waiting" || history.AttemptID != attempts.Items[0].ID ||
		string(history.Checkpoint) != reliabilityCheckpoint {
		t.Fatalf("incorrect retained suspension history: %+v, %v", history, err)
	}
	fixture.assertRecords(t, taskID, 1, 0)
}

func (fixture reliabilityFixture) requireQueuedResume(t *testing.T, ctx context.Context, client *workflow.Client, taskID string, resumed workflow.TaskSuspensionTransition) {
	t.Helper()
	snapshot, err := client.GetTask(ctx, taskID)
	if err != nil || snapshot.ID != taskID || snapshot.Status != workflow.TaskStatusQueued || !snapshot.HasPendingResume ||
		snapshot.ActiveSuspension != nil || snapshot.AttemptCount != 1 || snapshot.SuspensionCount != 1 || snapshot.FailureCount != 0 {
		t.Fatalf("incorrect retained resume: %+v, %v", snapshot, err)
	}
	history, err := client.GetTaskSuspension(ctx, taskID, resumed.SuspensionID)
	if err != nil || history.Status != "resumed" || history.ResumedAt == nil || history.ResumeInputAcknowledgedAt != nil ||
		string(history.ResumeInput) != reliabilityResume {
		t.Fatalf("resume input did not commit: %+v, %v", history, err)
	}
	var unpublishedCurrent bool
	err = fixture.database.ORM().WithContext(ctx).Raw(`
		SELECT EXISTS (
		    SELECT 1 FROM tasks t JOIN outbox o ON o.id = t.current_dispatch_id
		    WHERE t.id = ? AND o.id = ? AND o.published_at IS NULL
		)
	`, taskID, resumed.DispatchID).Row().Scan(&unpublishedCurrent)
	if err != nil || !unpublishedCurrent {
		t.Fatalf("resume did not leave an unpublished current dispatch: %t, %v", unpublishedCurrent, err)
	}
	fixture.assertRecords(t, taskID, 2, 0)
}

func (fixture reliabilityFixture) finishResume(t *testing.T, ctx context.Context, endpoint string, node workflow.WorkflowRunNode, resumed workflow.TaskSuspensionTransition) {
	t.Helper()
	client := integrationtest.Client(t, endpoint, fixture.actor.Key)
	integrationtest.Await(t, ctx, "retained resume dispatch published", func() bool {
		var published bool
		err := fixture.database.ORM().WithContext(ctx).Raw("SELECT published_at IS NOT NULL FROM outbox WHERE id = ?", resumed.DispatchID).Row().Scan(&published)
		if err != nil {
			t.Fatal(err)
		}
		return published
	})
	integrationtest.ReplayDelivery(t, ctx, fixture.brokerURL, workerwire.Notification{
		Version: 1, DispatchID: resumed.DispatchID, TaskID: node.TaskID,
		TenantID: string(fixture.actor.Scope.TenantID), DefinitionVersionID: fixture.versionID,
	})
	handler := func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
		if assignment.TaskID != node.TaskID || assignment.FencingToken != 2 || assignment.CheckpointRevision != 1 ||
			string(assignment.CheckpointState) != reliabilityCheckpoint || assignment.PendingResume == nil ||
			assignment.PendingResume.SuspensionID != resumed.SuspensionID || string(assignment.PendingResume.Input) != reliabilityResume {
			return workflow.HandlerResult{}, workflow.Permanent(errors.New("replacement assignment differs from durable resume"))
		}
		if err := assignment.Checkpoint(ctx, workflow.CheckpointRequest{State: json.RawMessage(`{"stage":2}`), ConsumeResumeInput: true}); err != nil {
			return workflow.HandlerResult{}, err
		}
		return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
	}
	fixture.startWorker(t, ctx, endpoint, "replacement-one", handler)
	fixture.startWorker(t, ctx, endpoint, "replacement-two", handler)
	finished := awaitReliabilityTask(t, ctx, client, node.TaskID, workflow.TaskStatusSucceeded)
	if finished.AttemptCount != 2 || finished.CheckpointRevision != 2 || finished.HasPendingResume ||
		finished.FailureCount != 0 || finished.SuspensionCount != 1 || string(finished.Result) != `{"sum":6}` {
		t.Fatalf("incorrect resumed outcome: %+v", finished)
	}
	history, err := client.GetTaskSuspension(ctx, node.TaskID, resumed.SuspensionID)
	if err != nil || history.ResumeInputAcknowledgedAt == nil || string(history.ResumeInput) != reliabilityResume {
		t.Fatalf("resume acknowledgement did not preserve history: %+v, %v", history, err)
	}
	fixture.assertRecords(t, node.TaskID, 2, 1)
	awaitReliabilityRun(t, ctx, client, finished.WorkflowRunID, workflow.WorkflowRunSucceeded, `{"sum":6}`)
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func (fixture reliabilityFixture) assertRecords(t *testing.T, taskID string, wantDispatches, wantEvents int) {
	t.Helper()
	var dispatches, events, suspensions, active int
	err := fixture.database.ORM().WithContext(t.Context()).Raw(`
		SELECT
		    (SELECT count(*) FROM outbox WHERE task_id = @task),
		    (SELECT count(*) FROM workflow_events WHERE task_id = @task),
		    (SELECT count(*) FROM task_suspensions WHERE task_id = @task),
		    (SELECT count(*) FROM attempts WHERE task_id = @task AND status = 'running')
	`, map[string]any{"task": taskID}).Row().Scan(&dispatches, &events, &suspensions, &active)
	if err != nil || dispatches != wantDispatches || events != wantEvents || suspensions != 1 || active != 0 {
		t.Fatalf("durable records: dispatches=%d events=%d suspensions=%d active attempts=%d: %v", dispatches, events, suspensions, active, err)
	}
}

func awaitReliabilityTask(t *testing.T, ctx context.Context, client *workflow.Client, taskID, status string) workflow.TaskExecution {
	t.Helper()
	var snapshot workflow.TaskExecution
	integrationtest.Await(t, ctx, "task "+taskID+" "+status, func() bool {
		var err error
		snapshot, err = client.GetTask(ctx, taskID)
		if err != nil {
			t.Fatal(err)
		}
		if status != workflow.TaskStatusFailed && snapshot.Status == workflow.TaskStatusFailed {
			t.Fatalf("task failed before reaching %s: %s", status, snapshot.ErrorCode)
		}
		return snapshot.Status == status
	})
	return snapshot
}

func compositeResult(sum int) workflow.HandlerResult {
	return workflow.Success(json.RawMessage(fmt.Sprintf(`{"sum":%d}`, sum)))
}

func awaitReliabilityRun(t *testing.T, ctx context.Context, client *workflow.Client, runID string, want workflow.WorkflowRunStatus, result string) workflow.WorkflowRun {
	t.Helper()
	var run workflow.WorkflowRun
	integrationtest.Await(t, ctx, "workflow "+runID+" "+string(want), func() bool {
		var err error
		run, err = client.GetWorkflowRun(ctx, runID)
		if err != nil {
			t.Fatal(err)
		}
		if run.Status == workflow.WorkflowRunRunning {
			return false
		}
		if run.Status != want || run.FinishedAt == nil || (result != "" && string(run.Result) != result) {
			t.Fatalf("unexpected workflow outcome: %+v", run)
		}
		return true
	})
	return run
}

func mustReliabilityNode(t *testing.T, ctx context.Context, client *workflow.Client, runID, key string) workflow.WorkflowRunNode {
	t.Helper()
	node, err := client.GetWorkflowNode(ctx, runID, key)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func requireReliabilityNodeStatus(t *testing.T, ctx context.Context, client *workflow.Client, runID, key, want string) {
	t.Helper()
	node := mustReliabilityNode(t, ctx, client, runID, key)
	if node.Status != want {
		t.Fatalf("node %s status %s, want %s", key, node.Status, want)
	}
}
