//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestSaturatedWorkersLeaveDispatchInBroker(t *testing.T) {
	const concurrency = 4
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)
	first, second := newGatedHandler(), newGatedHandler()
	startCapacityWorker(t, fixture, fixture.brokerURL, "first-worker", concurrency, map[string]*gatedHandler{definition.Name: first})
	startCapacityWorker(t, fixture, fixture.brokerURL, "second-worker", concurrency, map[string]*gatedHandler{definition.Name: second})
	awaitBrokerConsumers(t, fixture.ctx, fixture.brokerURL, fixture.queue, 2)

	workerByTask := make(map[string]string)
	for index := range 2 * concurrency {
		task := submitLifecycleTask(t, fixture, fmt.Sprintf("fill-%d", index), http.StatusAccepted)
		workerByTask[task.ID] = ""
	}
	for range concurrency {
		workerByTask[receiveAssignment(t, fixture.ctx, first.started).TaskID] = "first-worker"
		workerByTask[receiveAssignment(t, fixture.ctx, second.started).TaskID] = "second-worker"
	}

	// Freeing a slot on either worker must be enough to run the waiting task.
	for _, released := range []struct {
		workerID string
		handler  *gatedHandler
	}{
		{"second-worker", second},
		{"first-worker", first},
	} {
		waiting := submitLifecycleTask(t, fixture, "wait-for-"+released.workerID, http.StatusAccepted)
		// A worker that acknowledged at claim time would have prefetched this.
		awaitReadyMessages(t, fixture, channel, fixture.queue, waiting.ID, 1)
		if history := fixture.readHistory(t, waiting.ID); len(history) != 0 {
			t.Fatalf("saturated workers claimed another task: %+v", history)
		}
		released.handler.release <- struct{}{}
		if assignment := receiveAssignment(t, fixture.ctx, released.handler.started); assignment.TaskID != waiting.ID {
			t.Fatalf("%s started %s, want %s", released.workerID, assignment.TaskID, waiting.ID)
		}
		workerByTask[waiting.ID] = released.workerID
	}

	close(first.release)
	close(second.release)
	for taskID, workerID := range workerByTask {
		fixture.awaitTaskStatus(t, taskID, workflow.TaskStatusSucceeded)
		if history := fixture.readHistory(t, taskID); len(history) != 1 || history[0].WorkerID != workerID {
			t.Fatalf("task was not executed once by %s: %+v", workerID, history)
		}
	}
	first.requirePeak(t, concurrency)
	second.requirePeak(t, concurrency)
}

func TestSubscriptionsDoNotShareCapacity(t *testing.T) {
	const concurrency = 4
	busyDefinition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), busyDefinition, os.Getenv("TEST_BROKER_URL"))
	idleDefinition := integrationDefinition(integrationTaskType())
	idleVersion := registerIntegrationDefinition(t, testDefinitionService(t, fixture.database), fixture.actor.scope, idleDefinition)
	tenantID := string(fixture.actor.scope.TenantID)
	t.Cleanup(func() { removeOwnedQueues(t, fixture.brokerURL, tenantID, idleVersion.ID) })
	channel := fixture.openBrokerChannel(t)
	busy, idle := newGatedHandler(), newGatedHandler()
	startCapacityWorker(t, fixture, fixture.brokerURL, "two-subscriptions", concurrency, map[string]*gatedHandler{
		busyDefinition.Name: busy, idleDefinition.Name: idle,
	})

	var tasks []integrationTask
	for index := range concurrency {
		tasks = append(tasks, submitLifecycleTask(t, fixture, fmt.Sprintf("busy-%d", index), http.StatusAccepted))
		receiveAssignment(t, fixture.ctx, busy.started)
	}
	waiting := submitLifecycleTask(t, fixture, "busy-waiting", http.StatusAccepted)
	awaitReadyMessages(t, fixture, channel, fixture.queue, waiting.ID, 1)
	for index := range concurrency {
		tasks = append(tasks, submitDefinitionTask(t, fixture, idleDefinition.Name, fmt.Sprintf("idle-%d", index), http.StatusAccepted))
		receiveAssignment(t, fixture.ctx, idle.started)
	}
	if busy.active.Load() != concurrency || idle.active.Load() != concurrency {
		t.Fatalf("active assignments = %d and %d, want %d each", busy.active.Load(), idle.active.Load(), concurrency)
	}
	awaitReadyMessages(t, fixture, channel, fixture.queue, waiting.ID, 1)
	if history := fixture.readHistory(t, waiting.ID); len(history) != 0 {
		t.Fatalf("subscription borrowed another subscription's slot: %+v", history)
	}

	close(busy.release)
	close(idle.release)
	for _, task := range append(tasks, waiting) {
		if finished := fixture.awaitTaskStatus(t, task.ID, workflow.TaskStatusSucceeded); finished.AttemptCount != 1 {
			t.Fatalf("task ran more than once: %+v", finished)
		}
	}
	busy.requirePeak(t, concurrency)
	idle.requirePeak(t, concurrency)
}

func TestReconnectsKeepAssignmentsWithinSubscriptionCapacity(t *testing.T) {
	const concurrency = 2
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), definition, os.Getenv("TEST_BROKER_URL"))
	proxy := integrationtest.NewTCPPartition(t, fixture.brokerURL, "5672")
	channel := fixture.openBrokerChannel(t)
	handler := newGatedHandler()
	startCapacityWorker(t, fixture, proxy.URL, "reconnecting-worker", concurrency, map[string]*gatedHandler{definition.Name: handler})

	var tasks []integrationTask
	for index := range concurrency {
		tasks = append(tasks, submitLifecycleTask(t, fixture, fmt.Sprintf("active-%d", index), http.StatusAccepted))
		receiveAssignment(t, fixture.ctx, handler.started)
	}
	for range 2 {
		proxy.SetOnline(false)
		awaitBrokerConsumers(t, fixture.ctx, fixture.brokerURL, fixture.queue, 0)
		proxy.SetOnline(true)
		awaitBrokerConsumers(t, fixture.ctx, fixture.brokerURL, fixture.queue, 1)
	}
	// The new session buffers the redelivered notifications of active attempts.
	// They fill its prefetch, so later work stays in the broker.
	var waiting []integrationTask
	for index := range concurrency {
		waiting = append(waiting, submitLifecycleTask(t, fixture, fmt.Sprintf("waiting-%d", index), http.StatusAccepted))
	}
	for _, task := range waiting {
		awaitReadyMessages(t, fixture, channel, fixture.queue, task.ID, concurrency)
		if history := fixture.readHistory(t, task.ID); len(history) != 0 {
			t.Fatalf("reconnect exceeded the subscription's slots: %+v", history)
		}
	}
	if active := handler.active.Load(); active != concurrency {
		t.Fatalf("broker loss changed the active assignments to %d", active)
	}

	close(handler.release)
	for _, task := range append(tasks, waiting...) {
		finished := fixture.awaitTaskStatus(t, task.ID, workflow.TaskStatusSucceeded)
		if finished.AttemptCount != 1 || finished.FailureCount != 0 {
			t.Fatalf("broker redelivery created another attempt: %+v", finished)
		}
	}
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Messages == 0 })
	handler.requirePeak(t, concurrency)
}

func TestWorkerShutdownSettlesClaimedWorkAndLeavesTheRest(t *testing.T) {
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)
	handler := newGatedHandler()
	stop, done := startCapacityWorker(t, fixture, fixture.brokerURL, "stopping-worker", 2, map[string]*gatedHandler{definition.Name: handler})
	active := submitLifecycleTask(t, fixture, "active-at-shutdown", http.StatusAccepted)
	receiveAssignment(t, fixture.ctx, handler.started)
	stop()
	// The worker has a free slot and unused prefetch. It must return this
	// notification if it arrives before the consumer is cancelled. Closing the
	// channel early would make the claimed notification ready as well.
	waiting := submitLifecycleTask(t, fixture, "submitted-during-drain", http.StatusAccepted)
	awaitReadyMessages(t, fixture, channel, fixture.queue, waiting.ID, 1)
	if handler.active.Load() != 1 {
		t.Fatal("stopping intake interrupted the claimed assignment")
	}
	close(handler.release)
	select {
	case <-done:
	case <-fixture.ctx.Done():
		t.Fatal("worker did not stop after its assignment finished")
	}
	if finished := fixture.awaitTaskStatus(t, active.ID, workflow.TaskStatusSucceeded); finished.AttemptCount != 1 {
		t.Fatalf("shutdown repeated a finished assignment: %+v", finished)
	}
	delivery, ready, err := channel.Get(fixture.queue, false)
	if err != nil || !ready {
		t.Fatalf("unclaimed notification is missing after shutdown: %t, %v", ready, err)
	}
	var notification workerwire.Notification
	if err := json.Unmarshal(delivery.Body, &notification); err != nil || notification.TaskID != waiting.ID || delivery.MessageCount != 0 {
		t.Fatalf("shutdown did not acknowledge exactly the claimed notification: %+v, %d more, %v", notification, delivery.MessageCount, err)
	}
	if history := fixture.readHistory(t, waiting.ID); len(history) != 0 {
		t.Fatalf("stopped worker claimed another task: %+v", history)
	}
}

// gatedHandler holds each assignment until the test releases it.
type gatedHandler struct {
	started chan workflow.Task
	release chan struct{}
	active  atomic.Int32
	peak    atomic.Int32
}

func newGatedHandler() *gatedHandler {
	return &gatedHandler{started: make(chan workflow.Task, 16), release: make(chan struct{})}
}

func (gate *gatedHandler) handle(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	active := gate.active.Add(1)
	defer gate.active.Add(-1)
	for peak := gate.peak.Load(); active > peak && !gate.peak.CompareAndSwap(peak, active); peak = gate.peak.Load() {
	}
	gate.started <- task
	select {
	case <-ctx.Done():
		return workflow.HandlerResult{}, ctx.Err()
	case <-gate.release:
		return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
	}
}

func (gate *gatedHandler) requirePeak(t *testing.T, want int32) {
	t.Helper()
	if peak := gate.peak.Load(); peak != want {
		t.Fatalf("peak active assignments = %d, want %d", peak, want)
	}
}

func startCapacityWorker(t *testing.T, fixture lifecycleHTTPFixture, brokerURL, workerID string, concurrency int, handlers map[string]*gatedHandler) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	registrations := make(map[workflow.DefinitionReference]workflow.HandlerRegistration, len(handlers))
	for name, handler := range handlers {
		registrations[workflow.DefinitionReference{Name: name, Version: 1}] = workflow.HandlerRegistration{Handler: handler.handle}
	}
	return integrationtest.StartWorker(t, fixture.ctx, workflow.WorkerOptions{
		ServiceURL:                 fixture.endpoint,
		APIKey:                     fixture.actor.key,
		BrokerURL:                  brokerURL,
		WorkerID:                   workerID,
		ConcurrencyPerSubscription: concurrency,
		ShutdownDrain:              5 * time.Second,
		Handlers:                   registrations,
	})
}

// awaitReadyMessages waits for the task's dispatch to be published and for the
// queue to hold count notifications that no consumer has received.
func awaitReadyMessages(t *testing.T, fixture lifecycleHTTPFixture, channel *amqp.Channel, queueName, taskID string, count int) {
	t.Helper()
	awaitWorkerCondition(t, fixture.ctx, "dispatch waiting in the broker", func() bool {
		var published bool
		err := fixture.database.ORM().WithContext(fixture.ctx).
			Raw("SELECT published_at IS NOT NULL FROM outbox WHERE task_id = ?", taskID).Scan(&published).Error
		if err != nil {
			t.Fatal(err)
		}
		queue, err := channel.QueueInspect(queueName)
		if err != nil {
			t.Fatal(err)
		}
		return published && queue.Messages == count
	})
}
