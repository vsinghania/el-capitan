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

	"github.com/vsinghania/workflow-engine"
	"github.com/vsinghania/workflow-engine/internal/execution"
)

func TestWorkerRenewsAndRetryQueuesWhileBrokerDisconnected(t *testing.T) {
	proxy := newTCPPartition(t, os.Getenv("TEST_BROKER_URL"), "5672")
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 600 * time.Millisecond, Heartbeat: 150 * time.Millisecond}
	options.RecoveryInterval = 25 * time.Millisecond
	options.RetryInterval = 25 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 100 * time.Millisecond
	definition.Policy.RetryCap = 100 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, proxy.url)

	firstAttempt := make(chan workflow.Task, 1)
	var offlineID atomic.Value
	offlineID.Store("")
	finish := make(chan struct{})
	_, _ = startLifecycleWorker(t, fixture, proxy.url, "partition-worker", time.Second, func(ctx context.Context, assignment workflow.Task) (json.RawMessage, error) {
		if assignment.FencingToken != 1 || assignment.TaskID == offlineID.Load() {
			return json.RawMessage(`{"sum":6}`), nil
		}
		firstAttempt <- assignment
		select {
		case <-finish:
			return nil, errors.New("transient dependency failure")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	accepted := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	assignment := receiveAssignment(t, fixture.ctx, firstAttempt)
	proxy.setOnline(false)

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
	proxy.setOnline(true)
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
	stop, done := startLifecycleWorker(t, fixture, fixture.brokerURL, "draining-worker", drain, func(ctx context.Context, assignment workflow.Task) (json.RawMessage, error) {
		started <- assignment
		<-ctx.Done()
		cancelled <- struct{}{}
		<-releaseHandler
		return json.RawMessage(`{"sum":99}`), nil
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

	_, _ = startLifecycleWorker(t, fixture, fixture.brokerURL, "replacement-worker", time.Second, func(context.Context, workflow.Task) (json.RawMessage, error) {
		return json.RawMessage(`{"sum":6}`), nil
	})
	recovered := fixture.awaitTaskStatus(t, firstTask.ID, "succeeded")
	fixture.awaitTaskStatus(t, waiting.ID, "succeeded")
	if recovered.AttemptCount != 2 || string(recovered.Result) != `{"sum":6}` {
		t.Fatalf("abandoned handler output affected recovery: %+v", recovered)
	}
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

func startLifecycleWorker(t *testing.T, fixture lifecycleHTTPFixture, brokerURL, workerID string, drain time.Duration, handler workflow.Handler) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: fixture.endpoint, APIKey: fixture.actor.key, BrokerURL: brokerURL, WorkerID: workerID, ShutdownDrain: drain,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{{Name: fixture.taskName, Version: 1}: {Handler: handler}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(fixture.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := worker.Run(ctx); err != nil {
			t.Errorf("worker exited: %v", err)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return cancel, done
}
