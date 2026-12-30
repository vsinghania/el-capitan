//go:build integration && reliability

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestReliabilityCompositeWorkflowRegisteredAndInline(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	contract := integrationtest.DefaultContract(integrationtest.TaskName())
	contract.Policy.RetryBase, contract.Policy.RetryCap = 25*time.Millisecond, 25*time.Millisecond
	reviewVersion := integrationtest.RegisterDefinition(t, integrationtest.DefinitionService(t, fixture.database), fixture.actor.Scope, contract)
	t.Cleanup(func() {
		integrationtest.RemoveQueues(t, fixture.brokerURL, string(fixture.actor.Scope.TenantID), reviewVersion.ID)
	})
	engine := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL,
		"EXECUTION_LEASE=1200ms", "EXECUTION_HEARTBEAT_INTERVAL=200ms", "EXECUTION_RECOVERY_INTERVAL=25ms", "EXECUTION_RETRY_INTERVAL=25ms")
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	fixture.startWorker(t, ctx, engine.endpoint, "composite-executor", executeCompositeNode)
	const result = `{"sum":16}`
	const contractSchema = `{"type":"object","required":["sum"],"properties":{"sum":{"type":"integer"}}}`
	ordinaryRef := elcapitan.DefinitionReference{Name: fixture.taskName, Version: 1}
	reviewRef := elcapitan.DefinitionReference{Name: contract.Name, Version: 1}
	output := json.RawMessage(`{"$ref":{"source":"node_output","node":"finalize","pointer":""}}`)
	nodes := []elcapitan.WorkflowNode{
		integrationtest.WorkflowNode("prepare", ordinaryRef, `{"$ref":{"source":"workflow_input","pointer":""}}`),
		integrationtest.WorkflowNode("analyze-a", ordinaryRef, `{"sum":{"$ref":{"source":"node_output","node":"prepare","pointer":"/sum"}},"retry":true}`, "prepare"),
		integrationtest.WorkflowNode("analyze-b", ordinaryRef, `{"sum":{"$ref":{"source":"node_output","node":"prepare","pointer":"/sum"}}}`, "prepare"),
		integrationtest.WorkflowNode("review", reviewRef, `{"$ref":{"source":"node_output","node":"analyze-a","pointer":""}}`, "analyze-a"),
		integrationtest.WorkflowNode("implement", ordinaryRef, `{"sum":{"$ref":{"source":"node_output","node":"review","pointer":"/sum"}},"add":{"$ref":{"source":"node_output","node":"prepare","pointer":"/sum"}}}`, "review"),
		integrationtest.WorkflowNode("verify", ordinaryRef, `{"$ref":{"source":"node_output","node":"analyze-b","pointer":""}}`, "analyze-b"),
		integrationtest.WorkflowNode("finalize", ordinaryRef, `{"sum":{"$ref":{"source":"node_output","node":"implement","pointer":"/sum"}},"add":{"$ref":{"source":"node_output","node":"verify","pointer":"/sum"}}}`, "implement", "verify"),
	}
	version, created, err := client.RegisterWorkflowDefinition(ctx, elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "composite-definition", Name: "reliability.composite",
		InputSchema: json.RawMessage(contractSchema), OutputSchema: json.RawMessage(contractSchema),
		Nodes: nodes, Output: output,
	})
	if err != nil || !created {
		t.Fatalf("register composite workflow: created=%t, %v", created, err)
	}

	for _, name := range []string{"registered", "inline"} {
		t.Run(name, func(t *testing.T) {
			request := elcapitan.SubmitWorkflowRequest{IdempotencyKey: "composite-" + name, Input: json.RawMessage(`{"sum":3}`)}
			if name == "registered" {
				request.Definition = &elcapitan.WorkflowDefinitionReference{Name: version.Name, Version: version.Version}
			} else {
				request.InlineDefinition = &elcapitan.InlineWorkflowDefinition{
					InputSchema: json.RawMessage(contractSchema), OutputSchema: json.RawMessage(contractSchema), Nodes: nodes, Output: output,
				}
			}
			run, created, err := client.SubmitWorkflow(ctx, request)
			if err != nil || !created {
				t.Fatalf("submit composite workflow: %+v, %t, %v", run, created, err)
			}
			review := mustReliabilityNode(t, ctx, client, run.ID, "review")
			child, assigned := integrationtest.StartWorkerProcess(t, ctx, integrationtest.WorkerProcessOptions{
				Endpoint: engine.endpoint, TaskName: contract.Name, APIKey: fixture.actor.Key, BrokerURL: fixture.brokerURL,
				WorkerID: "checkpoint-process", Mode: "checkpoint",
			})
			if assigned.TaskID != review.TaskID || assigned.FencingToken != 1 {
				t.Fatalf("unexpected first review assignment: task=%s fence=%d", assigned.TaskID, assigned.FencingToken)
			}
			integrationtest.Await(t, ctx, "review checkpoint committed by worker process", func() bool {
				reviewTask, err := client.GetTask(ctx, review.TaskID)
				if err != nil {
					t.Fatal(err)
				}
				return reviewTask.CheckpointRevision == 1
			})
			child.Kill(t)
			reviewFixture := fixture
			reviewFixture.taskName = contract.Name
			stopReview, reviewDone := reviewFixture.startWorker(t, ctx, engine.endpoint, "review-replacement", continueCompositeReview)

			for cycle := 1; cycle <= 2; cycle++ {
				waiting := awaitReliabilityTask(t, ctx, client, review.TaskID, elcapitan.TaskStatusSuspended)
				if waiting.ActiveSuspension == nil || waiting.SuspensionCount != cycle || waiting.FailureCount != 1 ||
					waiting.AttemptCount != cycle+1 || waiting.CheckpointRevision != int64(cycle+1) {
					t.Fatalf("review suspension cycle %d: %+v", cycle, waiting)
				}
				verify := mustReliabilityNode(t, ctx, client, run.ID, "verify")
				awaitReliabilityTask(t, ctx, client, verify.TaskID, elcapitan.TaskStatusSucceeded)
				requireReliabilityNodeStatus(t, ctx, client, run.ID, "finalize", elcapitan.TaskStatusBlocked)
				requireReliabilityNodeStatus(t, ctx, client, run.ID, "implement", elcapitan.TaskStatusBlocked)
				input := json.RawMessage(fmt.Sprintf(`{"value":%d,"notes":[null,true]}`, cycle*5))
				if _, err := client.ResumeTask(ctx, review.TaskID, waiting.ActiveSuspension.ID, elcapitan.ResumeTaskRequest{
					IdempotencyKey: fmt.Sprintf("review-resume-%d", cycle), Input: input,
				}); err != nil {
					t.Fatal(err)
				}
				integrationtest.Await(t, ctx, "resume input acknowledged by checkpoint", func() bool {
					history, err := client.GetTaskSuspension(ctx, review.TaskID, waiting.ActiveSuspension.ID)
					if err != nil {
						t.Fatal(err)
					}
					return history.ResumeInputAcknowledgedAt != nil && len(history.ResumeInput) != 0
				})
			}

			finished := awaitReliabilityRun(t, ctx, client, run.ID, elcapitan.WorkflowRunSucceeded, result)
			replay, created, err := client.SubmitWorkflow(ctx, request)
			if err != nil || created || replay.ID != run.ID || replay.Status != finished.Status {
				t.Fatalf("composite replay changed identity or outcome: %+v, %t, %v", replay, created, err)
			}
			assertCompositeHistory(t, ctx, client, fixture.database, run.ID, review.TaskID)
			stopReview()
			integrationtest.AwaitCleanup(t, reviewDone)
		})
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func TestReliabilityWorkflowFailureWaitsForIndependentSuspension(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	engine := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL, "EXECUTION_RETRY_INTERVAL=25ms")
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	fixture.startWorker(t, ctx, engine.endpoint, "failure-branch-worker", func(_ context.Context, item elcapitan.Task) (elcapitan.HandlerResult, error) {
		switch string(item.Input) {
		case `{"kind":"retry"}`:
			return elcapitan.HandlerResult{}, errors.New("retry until budget exhausted")
		case `{"kind":"suspend"}`:
			if item.PendingResume == nil {
				return suspendReliabilityTask(ctx, item)
			}
		}
		return compositeResult(6), nil
	})
	ref := elcapitan.DefinitionReference{Name: fixture.taskName, Version: 1}
	reject := integrationtest.WorkflowNode("failed", ref, `{"kind":"retry"}`)
	reject.ExecutionPolicy = &elcapitan.TaskDefinitionPolicyOverrides{
		MaxAttempts: new(2), RetryBaseMS: new(int64(25)), RetryCapMS: new(int64(25)),
	}
	run, created, err := client.SubmitWorkflow(ctx, elcapitan.SubmitWorkflowRequest{
		IdempotencyKey: "exhaust-and-suspend", Input: json.RawMessage("{}"),
		InlineDefinition: &elcapitan.InlineWorkflowDefinition{
			Nodes: []elcapitan.WorkflowNode{
				reject, integrationtest.WorkflowNode("waiting", ref, `{"kind":"suspend"}`), integrationtest.WorkflowNode("independent", ref, "{}"),
				integrationtest.WorkflowNode("shared", ref, "{}", "failed", "independent"), integrationtest.WorkflowNode("descendant", ref, "{}", "shared"),
			},
			Output: json.RawMessage("null"),
		},
	})
	if err != nil || !created {
		t.Fatalf("admit failure scenario: created=%t, %v", created, err)
	}

	failed := mustReliabilityNode(t, ctx, client, run.ID, "failed")
	rejected := awaitReliabilityTask(t, ctx, client, failed.TaskID, elcapitan.TaskStatusFailed)
	if rejected.AttemptCount != 2 || rejected.FailureCount != 2 || rejected.ErrorCode != "attempts_exhausted" {
		t.Fatalf("branch did not exhaust its retry budget: %+v", rejected)
	}
	for _, key := range []string{"shared", "descendant"} {
		node := mustReliabilityNode(t, ctx, client, run.ID, key)
		skipped := awaitReliabilityTask(t, ctx, client, node.TaskID, elcapitan.TaskStatusSkipped)
		if skipped.AttemptCount != 0 || skipped.CheckpointRevision != 0 || skipped.ErrorCode != "dependency_failed" {
			t.Fatalf("skipped descendant performed work: %+v", skipped)
		}
	}
	independent := mustReliabilityNode(t, ctx, client, run.ID, "independent")
	awaitReliabilityTask(t, ctx, client, independent.TaskID, elcapitan.TaskStatusSucceeded)
	waiting := mustReliabilityNode(t, ctx, client, run.ID, "waiting")
	suspended := awaitReliabilityTask(t, ctx, client, waiting.TaskID, elcapitan.TaskStatusSuspended)
	pending, err := client.GetWorkflowRun(ctx, run.ID)
	if err != nil || pending.Status != elcapitan.WorkflowRunRunning || suspended.ActiveSuspension == nil {
		t.Fatalf("run failed before independent suspension resolved: %+v, %v", pending, err)
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
	if _, err := client.ResumeTask(ctx, waiting.TaskID, suspended.ActiveSuspension.ID, reliabilityResumeRequest()); err != nil {
		t.Fatal(err)
	}
	terminal := awaitReliabilityRun(t, ctx, client, run.ID, elcapitan.WorkflowRunFailed, "")
	if terminal.ErrorCode != "task_failed" {
		t.Fatalf("unexpected run failure: %s", terminal.ErrorCode)
	}
	integrationtest.Await(t, ctx, "acknowledge remaining terminal events", func() bool {
		var pending int
		err := fixture.database.ORM().WithContext(ctx).Raw("SELECT count(*) FROM workflow_events WHERE processed_at IS NULL").Row().Scan(&pending)
		if err != nil {
			t.Fatal(err)
		}
		return pending == 0
	})
	afterAck := awaitReliabilityRun(t, ctx, client, run.ID, elcapitan.WorkflowRunFailed, "")
	success := awaitReliabilityTask(t, ctx, client, independent.TaskID, elcapitan.TaskStatusSucceeded)
	if !afterAck.FinishedAt.Equal(*terminal.FinishedAt) || afterAck.ErrorCode != terminal.ErrorCode || string(success.Result) != `{"sum":6}` {
		t.Fatal("acknowledging events changed the run outcome or independent result")
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func executeCompositeNode(_ context.Context, item elcapitan.Task) (elcapitan.HandlerResult, error) {
	var input struct {
		Sum   int
		Add   int
		Retry bool
	}
	if err := json.Unmarshal(item.Input, &input); err != nil {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
	}
	if input.Retry && item.FencingToken == 1 {
		return elcapitan.HandlerResult{}, errors.New("retry first analysis attempt")
	}
	return compositeResult(input.Sum + input.Add), nil
}

func continueCompositeReview(ctx context.Context, item elcapitan.Task) (elcapitan.HandlerResult, error) {
	if item.FencingToken == 2 && item.FailureCount == 1 && item.CheckpointRevision == 1 && string(item.CheckpointState) == `{"committed":true}` {
		return elcapitan.Suspend(elcapitan.Suspension{
			Checkpoint: json.RawMessage(`{"stage":1}`), Request: json.RawMessage(`{"question":"first review"}`),
		}), nil
	}
	if item.FailureCount != 1 || item.PendingResume == nil || item.FencingToken != int64(item.SuspensionCount+2) {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("review did not receive the expected fenced resume"))
	}
	switch item.SuspensionCount {
	case 1:
		if string(item.CheckpointState) != `{"stage":1}` || string(item.PendingResume.Input) != `{"notes":[null,true],"value":5}` {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("first review input and checkpoint did not survive"))
		}
		return elcapitan.Suspend(elcapitan.Suspension{
			Checkpoint: json.RawMessage(`{"stage":2}`), Request: json.RawMessage(`{"question":"second review"}`), ConsumeResumeInput: true,
		}), nil
	case 2:
		if string(item.CheckpointState) != `{"stage":2}` || string(item.PendingResume.Input) != `{"notes":[null,true],"value":10}` {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("second review input and checkpoint did not survive"))
		}
		if err := item.Checkpoint(ctx, elcapitan.CheckpointRequest{State: json.RawMessage(`{"stage":3}`), ConsumeResumeInput: true}); err != nil {
			return elcapitan.HandlerResult{}, err
		}
		return compositeResult(10), nil
	default:
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("unexpected review suspension count"))
	}
}

func assertCompositeHistory(t *testing.T, ctx context.Context, client *elcapitan.Client, database *postgres.Database, runID, reviewID string) {
	t.Helper()
	for key, wantAttempts := range map[string]int{"prepare": 1, "analyze-a": 2, "analyze-b": 1, "review": 4, "implement": 1, "verify": 1, "finalize": 1} {
		node := mustReliabilityNode(t, ctx, client, runID, key)
		status := awaitReliabilityTask(t, ctx, client, node.TaskID, elcapitan.TaskStatusSucceeded)
		attempts, err := client.ListTaskAttempts(ctx, node.TaskID, elcapitan.ListTaskAttemptsOptions{})
		if err != nil || status.AttemptCount != wantAttempts || len(attempts.Items) != wantAttempts {
			t.Fatalf("unexpected %s attempt count: %d task, %d history, want %d: %v", key, status.AttemptCount, len(attempts.Items), wantAttempts, err)
		}
		for index, attempt := range attempts.Items {
			if attempt.FencingToken != int64(index+1) {
				t.Fatalf("unexpected %s fence %d", key, attempt.FencingToken)
			}
		}
		if key == "review" && (node.TaskID != reviewID || status.CheckpointRevision != 4 || status.HasPendingResume ||
			status.FailureCount != 1 || status.SuspensionCount != 2 || string(status.Input) != `{"sum":3}` ||
			attempts.Items[0].Status != "lease_expired" || attempts.Items[1].Status != "suspended" || attempts.Items[2].Status != "suspended") {
			t.Fatalf("review identity, snapshots or transitions changed: %+v, %+v", status, attempts)
		}
		if key == "analyze-a" && (status.FailureCount != 1 || attempts.Items[0].ErrorCode != "retryable_failure") {
			t.Fatalf("analysis retry history: %+v, %+v", status, attempts)
		}
		var dispatches int
		err = database.ORM().WithContext(ctx).Raw("SELECT count(*) FROM outbox WHERE task_id = ?", node.TaskID).Row().Scan(&dispatches)
		if err != nil || dispatches != wantAttempts {
			t.Fatalf("%s dispatch generations: %d, want %d: %v", key, dispatches, wantAttempts, err)
		}
	}
}
