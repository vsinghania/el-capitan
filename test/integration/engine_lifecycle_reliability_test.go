//go:build integration && reliability

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestReliabilityWorkflowReplicaContinuesAfterProcessTermination(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	replicaOptions := []string{"EXECUTION_LEASE=1200ms", "EXECUTION_HEARTBEAT_INTERVAL=200ms", "EXECUTION_RECOVERY_INTERVAL=25ms", "EXECUTION_RETRY_INTERVAL=25ms"}
	first := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL, replicaOptions...)
	second := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL, replicaOptions...)
	clients := []*workflow.Client{integrationtest.Client(t, first.endpoint, fixture.actor.Key), integrationtest.Client(t, second.endpoint, fixture.actor.Key)}
	startWorker := func(endpoint, workerID, mode string) (*integrationtest.WorkerProcess, workflow.Task) {
		return integrationtest.StartWorkerProcess(t, ctx, integrationtest.WorkerProcessOptions{
			Endpoint: endpoint, APIKey: fixture.actor.Key, BrokerURL: fixture.brokerURL, TaskName: fixture.taskName,
			WorkerID: workerID, Mode: mode,
		})
	}

	const submissions = 12
	type admission struct {
		run     workflow.WorkflowRunSummary
		created bool
		err     error
	}
	admitted := make(chan admission, submissions)
	var submitters sync.WaitGroup
	ref := workflow.DefinitionReference{Name: fixture.taskName, Version: 1}
	for index := range submissions {
		submitters.Go(func() {
			run, created, err := clients[index%2].SubmitWorkflow(ctx, workflow.SubmitWorkflowRequest{
				IdempotencyKey: fmt.Sprintf("parallel-admission-%d", index/2), Input: json.RawMessage("{}"),
				InlineDefinition: &workflow.InlineWorkflowDefinition{
					Nodes: []workflow.WorkflowNode{
						integrationtest.WorkflowNode("root-a", ref, "{}"), integrationtest.WorkflowNode("root-b", ref, "{}"),
						integrationtest.WorkflowNode("join", ref, "{}", "root-a", "root-b"),
					},
					Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"join","pointer":""}}`),
				},
			})
			admitted <- admission{run: run, created: created, err: err}
		})
	}
	submitters.Wait()
	close(admitted)
	runs := make(map[string]struct{})
	var created int
	for result := range admitted {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.created {
			created++
		}
		runs[result.run.ID] = struct{}{}
	}
	if len(runs) != submissions/2 || created != submissions/2 {
		t.Fatalf("parallel matched admissions: distinct=%d created=%d", len(runs), created)
	}

	blocked, initial := startWorker(first.endpoint, "lost-replica-worker", "block")
	var dispatchID string
	if err := fixture.database.ORM().WithContext(ctx).Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", initial.TaskID).Row().Scan(&dispatchID); err != nil {
		t.Fatal(err)
	}
	integrationtest.ReplayDelivery(t, ctx, fixture.brokerURL, workerwire.Notification{
		Version: 1, DispatchID: dispatchID, TaskID: initial.TaskID,
		TenantID: string(fixture.actor.Scope.TenantID), DefinitionVersionID: fixture.versionID,
	})
	startWorker(second.endpoint, "surviving-worker", "slow")
	startWorker(second.endpoint, "competing-worker", "fast")
	first.stop(t, syscall.SIGKILL)
	blocked.Kill(t)
	for runID := range runs {
		awaitReliabilityRun(t, ctx, clients[1], runID, workflow.WorkflowRunSucceeded, `{"sum":6}`)
		nodes, err := clients[1].ListWorkflowNodes(ctx, runID, workflow.ListWorkflowNodesOptions{Limit: 5})
		if err != nil || len(nodes.Items) != 3 || nodes.NextAfterKey != "" {
			t.Fatalf("retained DAG for %s: %+v, %v", runID, nodes, err)
		}
	}
	history, err := clients[1].ListTaskAttempts(ctx, initial.TaskID, workflow.ListTaskAttemptsOptions{})
	if err != nil || len(history.Items) != 2 || history.Items[0].ID != initial.AttemptID ||
		history.Items[0].Status != "lease_expired" || history.Items[1].FencingToken != 2 || history.Items[1].Status != "succeeded" {
		t.Fatalf("retained ownership after losing a replica: %+v, %v", history, err)
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
	second.stop(t, syscall.SIGTERM)
}

func TestReliabilityEngineAndWorkerReleaseResourcesAcrossSuspendedRestarts(t *testing.T) {
	const sensitive = "phase6-private-application-data"
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	databaseURL, err := url.Parse(fixture.options.URL)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	query := databaseURL.Query()
	query.Set("application_name", "workflow-phase6-shutdown")
	databaseURL.RawQuery = query.Encode()
	input := json.RawMessage(`{"sensitive":"` + sensitive + `"}`)
	queue := workerwire.ReadyQueue(string(fixture.actor.Scope.TenantID), fixture.versionID)
	var taskID string
	var suspensionID string
	for cycle := range 3 {
		engine := startReliabilityEngine(t, ctx, binary, databaseURL.String(), fixture.brokerURL)
		client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
		stop, joined := fixture.startWorker(t, ctx, engine.endpoint, "shutdown-worker", func(ctx context.Context, item workflow.Task) (workflow.HandlerResult, error) {
			if err := item.Checkpoint(ctx, workflow.CheckpointRequest{State: input}); err != nil {
				return workflow.HandlerResult{}, err
			}
			return workflow.Suspend(workflow.Suspension{Checkpoint: input, Request: input}), nil
		})
		integrationtest.AwaitConsumers(t, ctx, fixture.brokerURL, queue, 1)
		if cycle == 0 {
			accepted, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
				IdempotencyKey: "suspended-across-shutdown", Definition: workflow.DefinitionReference{Name: fixture.taskName, Version: 1},
				Input: input,
			})
			if err != nil || !created {
				t.Fatalf("submit suspended task: created=%t, %v", created, err)
			}
			taskID = accepted.ID
		}
		waiting := awaitReliabilityTask(t, ctx, client, taskID, workflow.TaskStatusSuspended)
		if waiting.ActiveSuspension == nil || waiting.AttemptCount != 1 || waiting.CheckpointRevision != 2 {
			t.Fatalf("suspended state changed across restart: %+v", waiting)
		}
		if cycle == 0 {
			suspensionID = waiting.ActiveSuspension.ID
			assertReliabilityMetrics(t, ctx, engine.endpoint, taskID, sensitive)
		} else if waiting.ActiveSuspension.ID != suspensionID {
			t.Fatal("restart changed the suspension identity")
		}

		stop()
		integrationtest.AwaitCleanup(t, joined)
		integrationtest.AwaitConsumers(t, ctx, fixture.brokerURL, queue, 0)
		engine.stop(t, syscall.SIGTERM)
		integrationtest.Await(t, ctx, "engine PostgreSQL connections to close", func() bool {
			var connections int
			err := fixture.database.ORM().WithContext(ctx).Raw(`
				SELECT count(*) FROM pg_stat_activity WHERE application_name = 'workflow-phase6-shutdown'
			`).Row().Scan(&connections)
			if err != nil {
				t.Fatal(err)
			}
			return connections == 0
		})
		logs, err := os.ReadFile(engine.logPath)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(logs), fixture.actor.Key) || strings.Contains(string(logs), sensitive) {
			t.Fatal("engine logs exposed an API key or application payload")
		}
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func assertReliabilityMetrics(t *testing.T, ctx context.Context, endpoint, taskID, sensitive string) {
	t.Helper()
	integrationtest.Await(t, ctx, "checkpoint and suspension metrics after commit", func() bool {
		metrics := readReliabilityMetrics(t, ctx, endpoint)
		if strings.Contains(metrics, taskID) || strings.Contains(metrics, sensitive) {
			t.Fatal("metrics exposed a task ID or application payload")
		}
		return strings.Contains(metrics, `workflow_execution_events_total{event="checkpoint_accepted"} 1`) &&
			strings.Contains(metrics, `workflow_execution_events_total{event="task_suspended"} 1`)
	})
}

func TestReliabilityWorkflowSurvivesLiveDatabasePartition(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	partition := integrationtest.NewTCPPartition(t, fixture.options.URL, "5432")
	engine := startReliabilityEngine(t, ctx, binary, partition.URL, fixture.brokerURL,
		"HTTP_REQUEST_TIMEOUT=2s", "DATABASE_TIMEOUT=1s", "ORCHESTRATION_EVENT_TIMEOUT_MS=500")
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	node := fixture.submit(t, ctx, engine.endpoint)
	accepted := awaitReliabilityTask(t, ctx, client, node.TaskID, workflow.TaskStatusQueued)

	partition.SetOnline(false)
	integrationtest.Await(t, ctx, "database outage reported by readiness endpoint", func() bool {
		return reliabilityReadinessStatus(t, ctx, engine.endpoint) == http.StatusServiceUnavailable
	})
	fixture.startWorker(t, ctx, engine.endpoint, "worker-during-outage",
		func(context.Context, workflow.Task) (workflow.HandlerResult, error) { return compositeResult(6), nil })
	integrationtest.Await(t, ctx, "worker registration observes database outage", func() bool {
		metrics := readReliabilityMetrics(t, ctx, engine.endpoint)
		return strings.Contains(metrics, `workflow_http_requests_total{route="POST /v1/workers/register",status="503"}`)
	})
	partition.SetOnline(true)
	integrationtest.Await(t, ctx, "database readiness after connection recovery", func() bool {
		return reliabilityReadinessStatus(t, ctx, engine.endpoint) == http.StatusOK
	})
	finished := awaitReliabilityTask(t, ctx, client, node.TaskID, workflow.TaskStatusSucceeded)
	awaitReliabilityRun(t, ctx, client, accepted.WorkflowRunID, workflow.WorkflowRunSucceeded, `{"sum":6}`)
	if finished.AttemptCount != 1 || finished.FailureCount != 0 {
		t.Fatalf("database outage changed execution history: %+v", finished)
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func reliabilityReadinessStatus(t *testing.T, ctx context.Context, endpoint string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/readyz", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	return response.StatusCode
}

func readReliabilityMetrics(t *testing.T, ctx context.Context, endpoint string) string {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	_ = response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("read engine metrics: HTTP %d, %v", response.StatusCode, err)
	}
	return string(data)
}
