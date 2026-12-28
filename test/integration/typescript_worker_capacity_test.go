//go:build integration && reliability

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	workflow "github.com/vsinghania/el-capitan/sdk/go"
)

// verifySharedCapacityWithGo saturates one worker per SDK on the same queue.
func verifySharedCapacityWithGo(t *testing.T, ctx context.Context, fixture typeScriptWorkerFaultFixture) {
	t.Helper()
	const concurrency = 2
	node := startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, fixture.restricted, "node-capacity",
		fmt.Sprintf("SDK_CONCURRENCY=%d", concurrency))
	stopGo, goDone := integrationtest.StartWorker(t, ctx, workflow.WorkerOptions{
		ServiceURL:                 fixture.endpoint,
		APIKey:                     fixture.actor.Key,
		BrokerURL:                  fixture.restricted,
		WorkerID:                   "go-capacity",
		ConcurrencyPerSubscription: concurrency,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			fixture.ref: {Handler: awaitGateFile},
		},
	})
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 2)

	gates := filepath.Join(t.TempDir(), "gate")
	active := make(map[string][]int)
	taskIDs := make([]string, 0, 2*concurrency+2)
	for index := range 2 * concurrency {
		taskID := submitGated(t, ctx, fixture, gates, index)
		taskIDs = append(taskIDs, taskID)
		workerID := awaitRunningWorker(t, ctx, fixture, taskID)
		active[workerID] = append(active[workerID], index)
	}
	if len(active["node-capacity"]) != concurrency || len(active["go-capacity"]) != concurrency {
		t.Fatalf("workers did not fill their own capacity: %v", active)
	}
	for _, workerID := range []string{"node-capacity", "go-capacity"} {
		index := len(taskIDs)
		waiting := submitGated(t, ctx, fixture, gates, index)
		taskIDs = append(taskIDs, waiting)
		fixture.awaitReady(t, ctx, waiting, 1)
		if task, err := fixture.client.GetTask(ctx, waiting); err != nil || task.AttemptCount != 0 {
			t.Fatalf("a saturated worker claimed another task: %+v, %v", task, err)
		}
		openGate(t, gates, active[workerID][0])
		if owner := awaitRunningWorker(t, ctx, fixture, waiting); owner != workerID {
			t.Fatalf("waiting task went to %s, but %s freed a slot", owner, workerID)
		}
	}
	for index, taskID := range taskIDs {
		openGate(t, gates, index)
		if task := awaitReliabilityTask(t, ctx, fixture.client, taskID, workflow.TaskStatusSucceeded); task.AttemptCount != 1 {
			t.Fatalf("task ran more than once: %+v", task)
		}
	}
	stopGo()
	<-goDone
	node.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
}

// verifyAcknowledgementTimeout lets RabbitMQ cancel the consumer of a valid assignment.
func verifyAcknowledgementTimeout(t *testing.T, ctx context.Context, fixture typeScriptWorkerFaultFixture, container string) {
	t.Helper()
	const policy = "el-capitan-ready"
	integrationtest.BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "set_policy", "--apply-to", "quorum_queues",
		policy, "^workflow[.]v1[.]ready[.]", `{"consumer-timeout":1000}`)
	worker := startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, fixture.restricted, "node-ack-timeout")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)
	gates := filepath.Join(t.TempDir(), "gate")
	taskID := submitGated(t, ctx, fixture, gates, 0)
	awaitRunningWorker(t, ctx, fixture, taskID)
	integrationtest.Await(t, ctx, "worker lost its overdue subscription", func() bool {
		events, err := os.ReadFile(worker.logPath)
		return err == nil && strings.Contains(string(events), "worker subscription interrupted")
	})
	integrationtest.BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "clear_policy", policy)
	openGate(t, gates, 0)
	task := awaitReliabilityTask(t, ctx, fixture.client, taskID, workflow.TaskStatusSucceeded)
	if task.AttemptCount != 1 || task.FailureCount != 0 {
		t.Fatalf("acknowledgement timeout consumed another attempt: %+v", task)
	}
	worker.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
}

func submitGated(t *testing.T, ctx context.Context, fixture typeScriptWorkerFaultFixture, gates string, index int) string {
	t.Helper()
	input, err := json.Marshal(map[string]string{"action": "gate", "path": gatePath(gates, index)})
	if err != nil {
		t.Fatal(err)
	}
	return fixture.submit(t, ctx, fmt.Sprintf("%s-%d", filepath.Base(t.Name()), index), string(input))
}

func awaitRunningWorker(t *testing.T, ctx context.Context, fixture typeScriptWorkerFaultFixture, taskID string) string {
	t.Helper()
	awaitReliabilityTask(t, ctx, fixture.client, taskID, workflow.TaskStatusRunning)
	attempts, err := fixture.client.ListTaskAttempts(ctx, taskID, workflow.ListTaskAttemptsOptions{})
	if err != nil || len(attempts.Items) != 1 {
		t.Fatalf("expected one running attempt: %+v, %v", attempts, err)
	}
	return attempts.Items[0].WorkerID
}

func gatePath(gates string, index int) string {
	return fmt.Sprintf("%s-%d", gates, index)
}

func openGate(t *testing.T, gates string, index int) {
	t.Helper()
	if err := os.WriteFile(gatePath(gates, index), nil, 0600); err != nil {
		t.Fatal(err)
	}
}

func awaitGateFile(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	var input struct{ Path string }
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return workflow.HandlerResult{}, workflow.Permanent(err)
	}
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		if _, err := os.Stat(input.Path); err == nil {
			return workflow.Success(json.RawMessage(`{"released":true}`)), nil
		}
		select {
		case <-ctx.Done():
			return workflow.HandlerResult{}, ctx.Err()
		case <-poll.C:
		}
	}
}
