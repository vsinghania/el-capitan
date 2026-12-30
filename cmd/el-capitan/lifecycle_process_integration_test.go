//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestWorkerProcessKilledAfterClaimRecoversAndRenewsLease(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 1300 * time.Millisecond, Heartbeat: 300 * time.Millisecond}
	options.RecoveryInterval = 30 * time.Millisecond
	options.RetryInterval = 30 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 200 * time.Millisecond
	definition.Policy.RetryCap = 200 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)
	accepted := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Messages == 1 })

	deadWorker, oldAssignment := startWorkerProcess(t, fixture, "crash-worker", "block")
	if oldAssignment.TaskID != accepted.ID || oldAssignment.FencingToken != 1 {
		t.Fatalf("unexpected first assignment: %+v", oldAssignment)
	}
	deadWorker.Kill(t)
	// The claimed notification was still unacknowledged, so RabbitMQ requeues it.
	// The engine answers it as obsolete and recovery supplies a new dispatch.
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 0 && queue.Messages == 1 })

	_, newAssignment := startWorkerProcess(t, fixture, "recovery-worker", "slow")
	if newAssignment.TaskID != oldAssignment.TaskID || newAssignment.AttemptID == oldAssignment.AttemptID ||
		newAssignment.FencingToken != 2 {
		t.Fatalf("unexpected recovery assignment: %+v", newAssignment)
	}

	oldHeartbeat := workerwire.Heartbeat{
		WorkerID: "crash-worker", TaskID: oldAssignment.TaskID,
		AttemptID: oldAssignment.AttemptID, FencingToken: oldAssignment.FencingToken,
	}
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodPost, workerwire.HeartbeatPath, oldHeartbeat, http.StatusConflict, nil)
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodPost, workerwire.CompletePath, workerwire.Completion{
		WorkerID: oldHeartbeat.WorkerID, TaskID: oldHeartbeat.TaskID, AttemptID: oldHeartbeat.AttemptID,
		FencingToken: oldHeartbeat.FencingToken, Result: json.RawMessage(`{"sum":99}`),
	}, http.StatusConflict, nil)

	finished := fixture.awaitTaskStatus(t, accepted.ID, "succeeded")
	history := fixture.readHistory(t, accepted.ID)
	if finished.AttemptCount != 2 || string(finished.Result) != `{"sum":6}` || len(history) != 2 ||
		history[0].Status != execution.LeaseExpired || history[0].ErrorCode != execution.LeaseExpired ||
		history[1].Status != "succeeded" || history[1].LastHeartbeatAt == nil || history[1].FinishedAt == nil ||
		!history[1].FinishedAt.After(newAssignment.LeaseExpiresAt) || !history[1].DeadlineAt.Equal(newAssignment.DeadlineAt) {
		t.Fatalf("crash recovery or healthy renewal failed: task=%+v attempts=%+v", finished, history)
	}
	var dispatches int64
	err := fixture.database.ORM().Table("outbox").Where("task_id = ?", accepted.ID).Count(&dispatches).Error
	if err != nil || dispatches != 2 {
		t.Fatalf("recovery used %d dispatches, want 2: %v", dispatches, err)
	}
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Messages == 0 })
}

func TestWorkerProcessKilledOnFinalAttemptIsNotRetriedByBroker(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 900 * time.Millisecond, Heartbeat: 200 * time.Millisecond}
	options.RecoveryInterval = 30 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.MaxAttempts = 1
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)
	accepted := submitLifecycleTask(t, fixture, "final-attempt", http.StatusAccepted)
	deadWorker, _ := startWorkerProcess(t, fixture, "crash-worker", "block")
	deadWorker.Kill(t)
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 0 && queue.Messages == 1 })

	requireNoRedeliveredExecution(t, fixture, channel, accepted.ID)
	failed := fixture.awaitTaskStatus(t, accepted.ID, elcapitan.TaskStatusFailed)
	history := fixture.readHistory(t, accepted.ID)
	if failed.ErrorCode != execution.AttemptsExhausted || len(history) != 1 || history[0].Status != execution.LeaseExpired {
		t.Fatalf("broker redelivery changed the final attempt: %+v, %+v", failed, history)
	}
}

func TestWorkerProcessKilledAfterOutcomeCommitDoesNotRunAgain(t *testing.T) {
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, execution.DefaultLifecycleOptions(), definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)
	target, err := url.Parse(fixture.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	engine := httputil.NewSingleHostReverseProxy(target)
	committed := make(chan struct{})
	reportCommit := sync.OnceFunc(func() { close(committed) })
	proxy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != workerwire.CompletePath {
			engine.ServeHTTP(writer, request)
			return
		}
		// Commit the outcome, then withhold the reply that precedes the ACK.
		engine.ServeHTTP(httptest.NewRecorder(), request)
		reportCommit()
		<-request.Context().Done()
	}))
	t.Cleanup(proxy.Close)
	accepted := submitLifecycleTask(t, fixture, "outcome-before-ack", http.StatusAccepted)
	worker, _ := integrationtest.StartWorkerProcess(t, fixture.ctx, integrationtest.WorkerProcessOptions{
		Endpoint: proxy.URL, APIKey: fixture.actor.key, BrokerURL: fixture.brokerURL,
		TaskName: fixture.taskName, WorkerID: "crash-worker", Mode: "fast",
	})
	select {
	case <-committed:
	case <-fixture.ctx.Done():
		t.Fatal("worker did not report its outcome")
	}
	worker.Kill(t)
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 0 && queue.Messages == 1 })

	requireNoRedeliveredExecution(t, fixture, channel, accepted.ID)
	finished := fixture.awaitTaskStatus(t, accepted.ID, elcapitan.TaskStatusSucceeded)
	if finished.AttemptCount != 1 || string(finished.Result) != `{"sum":6}` {
		t.Fatalf("redelivery changed the committed outcome: %+v", finished)
	}
}

// requireNoRedeliveredExecution gives the redelivered notification to a healthy
// worker, which must acknowledge it as obsolete and leave the queue empty.
func requireNoRedeliveredExecution(t *testing.T, fixture lifecycleHTTPFixture, channel *amqp.Channel, taskID string) {
	t.Helper()
	stop, done := startLifecycleWorker(t, fixture, fixture.brokerURL, "healthy-worker", time.Second, func(_ context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
		if task.TaskID == taskID {
			t.Error("broker redelivery executed the task again")
			return elcapitan.HandlerResult{}, errors.New("unexpected execution")
		}
		return elcapitan.Success(json.RawMessage(`{"sum":6}`)), nil
	})
	// With one delivery at a time, this runs after the redelivery is settled.
	followup := submitLifecycleTask(t, fixture, "after-redelivery", http.StatusAccepted)
	fixture.awaitTaskStatus(t, followup.ID, elcapitan.TaskStatusSucceeded)
	stop()
	<-done
	// An unacknowledged notification would return when the worker disconnects.
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 0 })
	queue, err := channel.QueueInspect(fixture.queue)
	if err != nil || queue.Messages != 0 {
		t.Fatalf("obsolete notification was not acknowledged: %+v, %v", queue, err)
	}
}

func TestPausedWorkerCannotResumeSupersededOwnership(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 900 * time.Millisecond, Heartbeat: 200 * time.Millisecond}
	options.RecoveryInterval = 25 * time.Millisecond
	options.RetryInterval = 25 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 25 * time.Millisecond
	definition.Policy.RetryCap = 25 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	accepted := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	paused, old := startWorkerProcess(t, fixture, "paused-worker", "pause")
	if err := paused.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	_, current := startWorkerProcess(t, fixture, "current-worker", "fast")
	if err := paused.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	awaitWorkerCondition(t, fixture.ctx, "resumed worker observed cancelled ownership", func() bool {
		_, err := os.Stat(paused.MarkerPath() + ".lost")
		return err == nil
	})
	owner := workerwire.Heartbeat{
		WorkerID: "paused-worker", TaskID: old.TaskID, AttemptID: old.AttemptID, FencingToken: old.FencingToken,
	}
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodPost, workerwire.HeartbeatPath, owner, http.StatusConflict, nil)
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodPost, workerwire.CompletePath, workerwire.Completion{
		WorkerID: owner.WorkerID, TaskID: owner.TaskID, AttemptID: owner.AttemptID,
		FencingToken: owner.FencingToken, Result: json.RawMessage(`{"sum":99}`),
	}, http.StatusConflict, nil)
	snapshot := fixture.awaitTaskStatus(t, accepted.ID, "succeeded")
	if current.FencingToken != 2 || snapshot.AttemptCount != 2 || string(snapshot.Result) != `{"sum":6}` {
		t.Fatalf("paused worker affected the current outcome: %+v %+v", current, snapshot)
	}
}

func TestActiveHeartbeatsStopAtAbsoluteDeadline(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 450 * time.Millisecond, Heartbeat: 100 * time.Millisecond}
	options.RecoveryInterval = 25 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.AttemptTimeout = 1200 * time.Millisecond
	definition.Policy.MaxAttempts = 1
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	accepted := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	_, assignment := startWorkerProcess(t, fixture, "timeout-worker", "block")
	failed := fixture.awaitTaskStatus(t, accepted.ID, "failed")
	history := fixture.readHistory(t, accepted.ID)
	if failed.ErrorCode != execution.AttemptsExhausted || len(history) != 1 ||
		history[0].Status != execution.TimedOut || history[0].LastHeartbeatAt == nil ||
		!history[0].LastHeartbeatAt.After(assignment.LeaseExpiresAt) ||
		!history[0].DeadlineAt.Equal(assignment.DeadlineAt) || !history[0].LeaseExpiresAt.Equal(assignment.DeadlineAt) {
		t.Fatalf("heartbeat extended the absolute deadline or timeout was misclassified: %+v, %+v", failed, history)
	}
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodPost, workerwire.HeartbeatPath, workerwire.Heartbeat{
		WorkerID: "timeout-worker", TaskID: assignment.TaskID, AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken,
	}, http.StatusConflict, nil)
}

func TestQuarantinedValidDispatchIsReconciled(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.ReconcileInterval = 25 * time.Millisecond
	options.ReconcileStaleAge = 700 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	channel := fixture.openBrokerChannel(t)
	accepted := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Messages == 1 })
	delivery, ready, err := channel.Get(fixture.queue, false)
	if err != nil || !ready || delivery.MessageId == "" {
		t.Fatalf("could not obtain valid confirmed notification: %v", err)
	}

	quarantine, err := channel.QueueInspect(workerwire.QuarantineQueue(string(fixture.actor.scope.TenantID)))
	if err != nil {
		t.Fatal(err)
	}
	if err := delivery.Reject(false); err != nil {
		t.Fatal(err)
	}
	awaitWorkerCondition(t, fixture.ctx, "test dispatch in RabbitMQ quarantine", func() bool {
		queue, err := channel.QueueInspect(workerwire.QuarantineQueue(string(fixture.actor.scope.TenantID)))
		if err != nil {
			t.Fatal(err)
		}
		return queue.Messages > quarantine.Messages
	})
	// When the test has sole use of quarantine, remove its evidence message.
	// With other data present the passive count leaves all deliveries intact.
	if quarantine.Messages == 0 {
		deadLetter, ready, err := channel.Get(workerwire.QuarantineQueue(string(fixture.actor.scope.TenantID)), false)
		if err != nil || !ready {
			t.Fatalf("expected dead letter: %t, %v", ready, err)
		}
		if deadLetter.MessageId != delivery.MessageId || string(deadLetter.Body) != string(delivery.Body) {
			_ = deadLetter.Nack(false, true)
			t.Fatal("quarantine returned a different delivery")
		}
		if err := deadLetter.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Messages == 1 })
	if history := fixture.readHistory(t, accepted.ID); len(history) != 0 {
		t.Fatalf("reconciliation consumed the attempt budget: %+v", history)
	}
	replayed, ready, err := channel.Get(fixture.queue, false)
	if err != nil || !ready || replayed.MessageId != delivery.MessageId {
		t.Fatalf("reconciliation did not republish the original dispatch: %v", err)
	}
	if err := replayed.Nack(false, true); err != nil {
		t.Fatal(err)
	}
	_, assignment := startWorkerProcess(t, fixture, "quarantine-worker", "fast")
	finished := fixture.awaitTaskStatus(t, accepted.ID, "succeeded")
	if assignment.FencingToken != 1 || finished.AttemptCount != 1 {
		t.Fatalf("unexpected recovered task or attempt: %+v %+v", finished, assignment)
	}
}
