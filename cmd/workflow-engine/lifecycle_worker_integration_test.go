//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestWorkerRenewsAndRetryQueuesWhileBrokerDisconnected(t *testing.T) {
	proxy := integrationtest.NewTCPPartition(t, os.Getenv("TEST_BROKER_URL"), "5672")
	options := execution.DefaultLifecycleOptions()
	// Leave room for several delayed heartbeats on a busy test machine.
	options.Lease = execution.LeasePolicy{Duration: 2 * time.Second, Heartbeat: 150 * time.Millisecond}
	options.RecoveryInterval = 25 * time.Millisecond
	options.RetryInterval = 25 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 100 * time.Millisecond
	definition.Policy.RetryCap = 100 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, proxy.URL)

	firstAttempt := make(chan workflow.Task, 1)
	var offlineID atomic.Value
	offlineID.Store("")
	finish := make(chan struct{})
	_, _ = startLifecycleWorker(t, fixture, proxy.URL, "partition-worker", time.Second, func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
		if assignment.FencingToken != 1 || assignment.TaskID == offlineID.Load() {
			return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
		}
		firstAttempt <- assignment
		select {
		case <-finish:
			return workflow.HandlerResult{}, errors.New("transient dependency failure")
		case <-ctx.Done():
			return workflow.HandlerResult{}, ctx.Err()
		}
	})
	accepted := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	assignment := receiveAssignment(t, fixture.ctx, firstAttempt)
	proxy.SetOnline(false)

	awaitWorkerCondition(t, fixture.ctx, "publisher to reflect the network outage", func() bool {
		request, err := http.NewRequestWithContext(fixture.ctx, http.MethodGet, fixture.endpoint+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		return err == nil && bytes.Contains(body, []byte("workflow_publisher_ready 0"))
	})
	workerHTTP(t, fixture.ctx, fixture.endpoint, "", http.MethodGet, "/readyz", nil, http.StatusOK, nil)
	admittedOffline := submitLifecycleTask(t, fixture, "new-key-during-outage", http.StatusAccepted)
	if admittedOffline.Status != "queued" {
		t.Fatalf("offline task: %+v", admittedOffline)
	}
	duplicate := submitLifecycleTask(t, fixture, definition.Name, http.StatusOK)
	if duplicate.ID != accepted.ID {
		t.Fatalf("duplicate during outage returned %+v, want %s", duplicate, accepted.ID)
	}

	awaitWorkerCondition(t, fixture.ctx, "renewal beyond the original lease during broker outage", func() bool {
		history := fixture.readHistory(t, accepted.ID)
		return len(history) == 1 && history[0].LastHeartbeatAt != nil && history[0].LastHeartbeatAt.After(assignment.LeaseExpiresAt)
	})
	close(finish)
	queued := fixture.awaitTaskStatus(t, accepted.ID, "queued")
	var pending bool
	if err := fixture.database.ORM().Raw(`
		SELECT o.published_at IS NULL FROM tasks t JOIN outbox o ON o.id = t.current_dispatch_id WHERE t.id = ?
	`, queued.ID).Row().Scan(&pending); err != nil || !pending || queued.AttemptCount != 1 {
		t.Fatalf("retry was not durably queued during broker outage: %+v, %t, %v", queued, pending, err)
	}
	offlineID.Store(admittedOffline.ID)
	proxy.SetOnline(true)
	finished := fixture.awaitTaskStatus(t, accepted.ID, "succeeded")
	fixture.awaitTaskStatus(t, admittedOffline.ID, "succeeded")
	history := fixture.readHistory(t, accepted.ID)
	if finished.AttemptCount != 2 || len(history) != 2 || history[0].ErrorCode != execution.RetryableFailure || history[1].FencingToken != 2 {
		t.Fatalf("publication did not resume after broker reconnection: %+v, %+v", finished, history)
	}
}

func TestWorkerDrainsWithRenewalsAndJoinsBeforeIgnoringHandlerReturns(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 500 * time.Millisecond, Heartbeat: 100 * time.Millisecond}
	options.RecoveryInterval = 30 * time.Millisecond
	options.RetryInterval = 30 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 10 * time.Millisecond
	definition.Policy.RetryCap = 10 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))

	started := make(chan workflow.Task, 2)
	cancelled := make(chan struct{}, 2)
	releaseHandler := make(chan struct{})
	cleanupHandler := sync.OnceFunc(func() { close(releaseHandler) })
	defer cleanupHandler()
	const drain = 1100 * time.Millisecond
	stop, done := startLifecycleWorker(t, fixture, fixture.brokerURL, "draining-worker", drain, func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
		started <- assignment
		<-ctx.Done()
		cancelled <- struct{}{}
		<-releaseHandler
		return workflow.Success(json.RawMessage(`{"sum":99}`)), nil
	})

	firstTask := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	assignment := receiveAssignment(t, fixture.ctx, started)
	waiting := submitLifecycleTask(t, fixture, "waiting-during-drain", http.StatusAccepted)
	stop()
	awaitWorkerCondition(t, fixture.ctx, "draining worker renewed past initial lease", func() bool {
		history := fixture.readHistory(t, firstTask.ID)
		return len(history) == 1 && history[0].LastHeartbeatAt != nil && history[0].LastHeartbeatAt.After(assignment.LeaseExpiresAt)
	})
	select {
	case <-done:
	case <-fixture.ctx.Done():
		t.Fatal("worker did not return after bounded drain")
	}
	select {
	case <-cancelled:
	case <-fixture.ctx.Done():
		t.Fatal("handler did not receive shutdown cancellation")
	}
	select {
	case second := <-started:
		t.Fatalf("worker started another handler during drain: %+v", second)
	default:
	}
	if history := fixture.readHistory(t, waiting.ID); len(history) != 0 {
		t.Fatalf("worker claimed more work after shutdown: %+v", history)
	}
	cleanupHandler()

	_, _ = startLifecycleWorker(t, fixture, fixture.brokerURL, "replacement-worker", time.Second, func(context.Context, workflow.Task) (workflow.HandlerResult, error) {
		return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
	})
	recovered := fixture.awaitTaskStatus(t, firstTask.ID, "succeeded")
	fixture.awaitTaskStatus(t, waiting.ID, "succeeded")
	if recovered.AttemptCount != 2 || string(recovered.Result) != `{"sum":6}` {
		t.Fatalf("abandoned handler output affected recovery: %+v", recovered)
	}
}

func TestWorkerSharesExecutionSlotsAcrossQueues(t *testing.T) {
	firstDefinition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), firstDefinition, os.Getenv("TEST_BROKER_URL"))
	secondDefinition := integrationDefinition(integrationTaskType())
	registry := testDefinitionService(t, fixture.database)
	secondVersion := registerIntegrationDefinition(t, registry, fixture.actor.scope, secondDefinition)
	tenantID := string(fixture.actor.scope.TenantID)
	t.Cleanup(func() { removeOwnedQueues(t, fixture.brokerURL, tenantID, secondVersion.ID) })

	started := make(chan workflow.Task, 1)
	release := make(chan struct{})
	releaseFirst := sync.OnceFunc(func() { close(release) })
	defer releaseFirst()
	integrationtest.StartWorker(t, fixture.ctx, workflow.WorkerOptions{
		ServiceURL:  fixture.endpoint,
		APIKey:      fixture.actor.key,
		BrokerURL:   fixture.brokerURL,
		WorkerID:    "shared-execution-slot",
		Concurrency: 1,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			{Name: firstDefinition.Name, Version: 1}: {Handler: func(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
				started <- task
				select {
				case <-ctx.Done():
					return workflow.HandlerResult{}, ctx.Err()
				case <-release:
					return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
				}
			}},
			{Name: secondDefinition.Name, Version: 1}: {Handler: func(context.Context, workflow.Task) (workflow.HandlerResult, error) {
				select {
				case <-release:
				default:
					t.Error("second queue started a handler while the only execution slot was occupied")
				}
				panic("simulated handler failure")
			}},
		},
	})

	first := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, firstDefinition.Name)
	if assignment := receiveAssignment(t, fixture.ctx, started); assignment.TaskID != first.ID {
		t.Fatalf("worker started unexpected assignment: %s", assignment.TaskID)
	}
	second := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, secondDefinition.Name)
	channel := fixture.openBrokerChannel(t)
	secondQueue := workerwire.ReadyQueue(tenantID, secondVersion.ID)
	awaitWorkerCondition(t, fixture.ctx, "second queue has prefetched its dispatch", func() bool {
		var published bool
		err := fixture.database.ORM().WithContext(fixture.ctx).
			Raw("SELECT published_at IS NOT NULL FROM outbox WHERE task_id = ?", second.ID).Scan(&published).Error
		if err != nil {
			t.Fatal(err)
		}
		queue, err := channel.QueueInspect(secondQueue)
		if err != nil {
			t.Fatal(err)
		}
		return published && queue.Consumers == 1 && queue.Messages == 0
	})
	if history := fixture.readHistory(t, second.ID); len(history) != 0 {
		t.Fatalf("worker claimed from another queue before freeing its slot: %+v", history)
	}

	releaseFirst()
	fixture.awaitTaskStatus(t, first.ID, workflow.TaskStatusSucceeded)
	failed := fixture.awaitTaskStatus(t, second.ID, workflow.TaskStatusFailed)
	if failed.ErrorCode != workerwire.HandlerPanicked || failed.AttemptCount != 1 {
		t.Fatalf("worker did not report the handler panic: %+v", failed)
	}
	followup := submitLifecycleTask(t, fixture, "after-handler-panic", http.StatusAccepted)
	fixture.awaitTaskStatus(t, followup.ID, workflow.TaskStatusSucceeded)
}

func submitLifecycleTask(t *testing.T, fixture lifecycleHTTPFixture, key string, status int) integrationTask {
	t.Helper()
	body := []byte(fmt.Sprintf(`{"definition":{"name":%q,"version":1},"input":{"numbers":[1,2,3]}}`, fixture.taskName))
	request, err := http.NewRequestWithContext(fixture.ctx, http.MethodPost, fixture.endpoint+"/v1/tasks", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	request.Header.Set("Authorization", "Bearer "+fixture.actor.key)
	var snapshot integrationTask
	integrationHTTP(t, request, status, &snapshot)
	return snapshot
}

func receiveAssignment(t *testing.T, ctx context.Context, assignments <-chan workflow.Task) workflow.Task {
	t.Helper()
	select {
	case assignment := <-assignments:
		return assignment
	case <-ctx.Done():
		t.Fatal("worker did not receive an assignment")
		return workflow.Task{}
	}
}

func TestRevokedWorkerReturnsDeliveryToHealthyWorker(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)

	active := make(chan workflow.Task, 1)
	// A separate gate holds the healthy worker's only execution slot while
	// RabbitMQ fills its one-message prefetch buffer.
	healthyGate := make(chan struct{})
	releaseHealthy := sync.OnceFunc(func() { close(healthyGate) })
	defer releaseHealthy()
	var handlerStarted atomic.Bool
	_, _ = startLifecycleWorker(t, fixture, fixture.brokerURL, "healthy-worker", time.Second, func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
		if handlerStarted.CompareAndSwap(false, true) {
			active <- assignment
			select {
			case <-healthyGate:
			case <-ctx.Done():
				return workflow.HandlerResult{}, ctx.Err()
			}
		}
		return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
	})
	first := submitLifecycleTask(t, fixture, "occupy-healthy-worker", http.StatusAccepted)
	if assignment := receiveAssignment(t, fixture.ctx, active); assignment.TaskID != first.ID {
		t.Fatalf("healthy worker started the wrong task: %s", assignment.TaskID)
	}
	buffered := submitLifecycleTask(t, fixture, "fill-healthy-prefetch", http.StatusAccepted)
	awaitWorkerCondition(t, fixture.ctx, "dispatch prefetched by the healthy worker", func() bool {
		var published bool
		err := fixture.database.ORM().Raw(
			"SELECT published_at IS NOT NULL FROM outbox WHERE task_id = ?", buffered.ID,
		).Scan(&published).Error
		if err != nil {
			t.Fatal(err)
		}
		queue, err := channel.QueueInspect(fixture.queue)
		if err != nil {
			t.Fatal(err)
		}
		return published && queue.Messages == 0 && queue.Consumers == 1
	})

	nearLimit := submitLifecycleTask(t, fixture, "at-quorum-delivery-limit", http.StatusAccepted)
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Messages == 1 })
	held := holdDeliveryAtLimit(t, fixture, channel, nearLimit.ID)

	credentials, err := authenticationServiceFactory.NewPostgresService(fixture.database)
	if err != nil {
		t.Fatal(err)
	}
	revokedKey, err := credentials.CreateTenantKey(fixture.ctx, fixture.actor.scope.TenantID, authentication.CreateKeyRequest{Name: "revoked-worker"})
	if err != nil {
		t.Fatal(err)
	}
	revokedWorker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: fixture.endpoint, APIKey: revokedKey.Token, BrokerURL: fixture.brokerURL,
		WorkerID: "revoked-worker", ShutdownDrain: time.Second,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			{Name: fixture.taskName, Version: 1}: {Handler: func(context.Context, workflow.Task) (workflow.HandlerResult, error) {
				t.Error("worker ran a handler after its API key was revoked")
				return workflow.HandlerResult{}, workflow.Permanent(errors.New("revoked worker ran a handler"))
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	revokedCtx, cancelRevoked := context.WithCancel(fixture.ctx)
	revokedResult := make(chan error, 1)
	revokedExited := make(chan struct{})
	go func() {
		defer close(revokedExited)
		revokedResult <- revokedWorker.Run(revokedCtx)
	}()
	t.Cleanup(func() { cancelRevoked(); <-revokedExited })
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 2 })

	if err := credentials.RevokeTenantKey(fixture.ctx, fixture.actor.scope.TenantID, tenant.APIKeyID(revokedKey.Metadata.ID)); err != nil {
		t.Fatal(err)
	}
	// Nack the held delivery without charging the quorum delivery count.
	// Only the revoked worker has spare prefetch capacity.
	if err := held.Nack(false, true); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-revokedResult:
		if !errors.Is(err, workflow.ErrWorkerAuthentication) {
			t.Fatalf("revoked worker returned %v, want authentication error", err)
		}
	case <-fixture.ctx.Done():
		t.Fatal("revoked worker did not stop after its claim was rejected")
	}
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 1 && queue.Messages == 1 })
	quarantine, err := channel.QueueInspect(workerwire.QuarantineQueue(string(fixture.actor.scope.TenantID)))
	if err != nil || quarantine.Messages != 0 {
		t.Fatalf("unclaimed delivery went to quarantine: messages=%d, err=%v", quarantine.Messages, err)
	}

	releaseHealthy()
	followup := submitLifecycleTask(t, fixture, "submitted-after-revoked-worker-exit", http.StatusAccepted)
	for _, accepted := range []integrationTask{first, buffered, nearLimit, followup} {
		snapshot := fixture.awaitTaskStatus(t, accepted.ID, "succeeded")
		history := fixture.readHistory(t, accepted.ID)
		if snapshot.AttemptCount != 1 || len(history) != 1 || history[0].WorkerID != "healthy-worker" {
			t.Fatalf("task was not completed once by the healthy worker: %+v, %+v", snapshot, history)
		}
	}
}

func holdDeliveryAtLimit(t *testing.T, fixture lifecycleHTTPFixture, channel *amqp.Channel, expectedTaskID string) amqp.Delivery {
	t.Helper()
	// A connection failure or Reject would consume the next delivery count
	// and dead-letter this message. This verifies that auth shutdown uses Nack.
	const deliveryLimit = 20
	var delivery amqp.Delivery
	for count := 0; count <= deliveryLimit; count++ {
		if count > 0 {
			if err := delivery.Reject(true); err != nil {
				t.Fatal(err)
			}
		}
		awaitWorkerCondition(t, fixture.ctx, "quorum delivery", func() bool {
			var ready bool
			var err error
			delivery, ready, err = channel.Get(fixture.queue, false)
			if err != nil {
				t.Fatal(err)
			}
			return ready
		})
		var notification workerwire.Notification
		if err := json.Unmarshal(delivery.Body, &notification); err != nil || notification.TaskID != expectedTaskID {
			t.Fatalf("unexpected held notification: %+v, %v", notification, err)
		}
	}
	if fmt.Sprint(delivery.Headers["x-delivery-count"]) != "20" {
		t.Fatalf("delivery count was not at the quorum limit: %v", delivery.Headers["x-delivery-count"])
	}
	return delivery
}
