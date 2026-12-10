//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/config"
	dispatchPublisherFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/execution"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	"github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestWorkerProcessKilledAfterACKRecoversAndRenewsLease(t *testing.T) {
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
	deadWorker.kill(t)
	// After the connection is gone RabbitMQ would have requeued any delivery
	// still unacknowledged. Reconciliation is configured well beyond this test.
	fixture.awaitQueue(t, channel, func(queue amqp.Queue) bool { return queue.Consumers == 0 })
	delivery, ready, err := channel.Get(fixture.queue, false)
	if ready {
		_ = delivery.Nack(false, true)
	}
	if err != nil || ready {
		t.Fatalf("original notification was requeued after kill: ready=%v, err=%v", ready, err)
	}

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
	if err := paused.command.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	_, current := startWorkerProcess(t, fixture, "current-worker", "fast")
	if err := paused.command.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	awaitWorkerCondition(t, fixture.ctx, "resumed worker observed cancelled ownership", func() bool {
		_, err := os.Stat(paused.marker + ".lost")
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

type lifecycleHTTPFixture struct {
	ctx       context.Context
	database  *postgres.Database
	brokerURL string
	endpoint  string
	taskName  string
	queue     string
	actor     integrationActor
	stop      func()
}

func newLifecycleHTTPFixture(t *testing.T, options execution.LifecycleOptions, definition integrationContract, publisherBrokerURL string) lifecycleHTTPFixture {
	t.Helper()
	database, _ := postgrestest.New(t, true)
	actor := newIntegrationActor(t, database, "lifecycle")
	return startLifecycleHTTPFixture(t, database, actor, options, definition, publisherBrokerURL)
}

func startLifecycleHTTPFixture(t *testing.T, database *postgres.Database, actor integrationActor, options execution.LifecycleOptions, definition integrationContract, publisherBrokerURL string) lifecycleHTTPFixture {
	t.Helper()
	brokerURL := os.Getenv("TEST_BROKER_URL")
	if brokerURL == "" {
		t.Fatal("TEST_BROKER_URL is required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	t.Cleanup(cancel)
	limits := taskpolicy.DefaultPolicyLimits()
	version := registerIntegrationDefinition(t, testDefinitionService(t, database), actor.scope, definition)
	tenantID := string(actor.scope.TenantID)
	t.Cleanup(func() { removeOwnedQueues(t, brokerURL, tenantID, version.ID) })
	publisher, err := dispatchPublisherFactory.NewRabbitMQPublisher(database, publisherBrokerURL)
	if err != nil {
		t.Fatal(err)
	}
	metrics := telemetry.New()
	metrics.ObservePublisherReadiness(publisher.Ready)
	maintenance, err := executionServiceFactory.NewPostgresMaintenance(database, options, metrics)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := buildHandler(database, serverOptions{
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
		Runtime:                  config.Server{RequestTimeout: 2 * time.Second, Lifecycle: options},
		PolicyLimits:             limits,
	}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	var background sync.WaitGroup
	background.Go(func() { publisher.Run(ctx) })
	background.Go(func() { maintenance.Run(ctx) })
	stop := sync.OnceFunc(func() {
		cancel()
		background.Wait()
		server.Close()
	})
	t.Cleanup(stop)
	awaitWorkerCondition(t, ctx, "publisher readiness", publisher.Ready)
	return lifecycleHTTPFixture{
		ctx: ctx, database: database, brokerURL: brokerURL, endpoint: server.URL, taskName: definition.Name, stop: stop,
		actor: actor, queue: workerwire.ReadyQueue(tenantID, version.ID),
	}
}

func (fixture lifecycleHTTPFixture) openBrokerChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	connection, err := rabbitmq.Open(fixture.ctx, fixture.brokerURL)
	if err != nil {
		t.Fatal("open test AMQP connection")
	}
	t.Cleanup(connection.Close)
	channel, err := rabbitmq.OpenChannel(fixture.ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	return channel
}

func (fixture lifecycleHTTPFixture) awaitQueue(t *testing.T, channel *amqp.Channel, match func(amqp.Queue) bool) {
	t.Helper()
	awaitWorkerCondition(t, fixture.ctx, "first confirmed dispatch", func() bool {
		var sent bool
		err := fixture.database.ORM().Raw("SELECT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NOT NULL)").Scan(&sent).Error
		if err != nil {
			t.Fatal(err)
		}
		return sent
	})
	awaitWorkerCondition(t, fixture.ctx, "broker queue state", func() bool {
		queue, err := channel.QueueInspect(fixture.queue)
		if err != nil {
			t.Fatal(err)
		}
		return match(queue)
	})
}

func (fixture lifecycleHTTPFixture) awaitTaskStatus(t *testing.T, taskID, status string) integrationTask {
	t.Helper()
	var snapshot integrationTask
	awaitWorkerCondition(t, fixture.ctx, "task "+status, func() bool {
		workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodGet, "/v1/tasks/"+taskID, nil, http.StatusOK, &snapshot)
		return snapshot.Status == status
	})
	return snapshot
}

func (fixture lifecycleHTTPFixture) readHistory(t *testing.T, taskID string) []integrationAttempt {
	t.Helper()
	var history integrationHistory
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodGet, "/v1/tasks/"+taskID+"/attempts", nil, http.StatusOK, &history)
	return history.Items
}

type workerProcess struct {
	command *exec.Cmd
	marker  string
	stopped bool
}

func startWorkerProcess(t *testing.T, fixture lifecycleHTTPFixture, workerID, mode string) (*workerProcess, workflow.Task) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(t.TempDir(), "assignment.json")
	command := exec.CommandContext(fixture.ctx, executable, "-test.run=^TestPhaseFourWorkerProcess$")
	command.Env = append(os.Environ(),
		"PHASE4_CHILD_MARKER="+marker, "PHASE4_CHILD_API="+fixture.endpoint, "PHASE4_CHILD_TYPE="+fixture.taskName,
		"PHASE4_CHILD_API_KEY="+fixture.actor.key, "PHASE4_CHILD_WORKER="+workerID, "PHASE4_CHILD_MODE="+mode,
	)
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	process := &workerProcess{command: command, marker: marker}
	t.Cleanup(func() { process.kill(t) })
	var assignment workflow.Task
	awaitWorkerCondition(t, fixture.ctx, "child worker handler start", func() bool {
		body, err := os.ReadFile(marker)
		if errors.Is(err, os.ErrNotExist) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &assignment); err != nil {
			t.Fatal(err)
		}
		return true
	})
	return process, assignment
}

func (process *workerProcess) kill(t *testing.T) {
	t.Helper()
	if process.stopped {
		return
	}
	process.stopped = true
	if err := process.command.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill worker process: %v", err)
	}
	var exit *exec.ExitError
	if err := process.command.Wait(); err != nil && !errors.As(err, &exit) {
		t.Errorf("wait for worker process: %v", err)
	}
}

// The parent starts this test in a separate OS process with a single public SDK
// handler. The marker is written after durable claim and broker ACK.
func TestPhaseFourWorkerProcess(t *testing.T) {
	marker := os.Getenv("PHASE4_CHILD_MARKER")
	if marker == "" {
		t.Skip("worker process helper")
	}
	handler := func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
		data, err := json.Marshal(assignment)
		if err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
		if err := os.WriteFile(marker+".tmp", data, 0600); err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
		if err := os.Rename(marker+".tmp", marker); err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
		switch os.Getenv("PHASE4_CHILD_MODE") {
		case "retry":
			return workflow.HandlerResult{}, errors.New("retryable test failure")
		case "checkpoint":
			if err := assignment.Checkpoint(ctx, workflow.CheckpointRequest{
				State: json.RawMessage(`{"committed":true}`), ConsumeResumeInput: assignment.PendingResume != nil,
			}); err != nil {
				return workflow.HandlerResult{}, err
			}
			<-ctx.Done()
			return workflow.HandlerResult{}, ctx.Err()
		case "block", "pause":
			<-ctx.Done()
			if os.Getenv("PHASE4_CHILD_MODE") == "pause" {
				if err := os.WriteFile(marker+".lost", nil, 0600); err != nil {
					return workflow.HandlerResult{}, workflow.Permanent(err)
				}
			}
			return workflow.HandlerResult{}, ctx.Err()
		case "slow":
			timer := time.NewTimer(1800 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return workflow.HandlerResult{}, ctx.Err()
			}
		}
		return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
	}
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: os.Getenv("PHASE4_CHILD_API"), BrokerURL: os.Getenv("TEST_BROKER_URL"),
		WorkerID: os.Getenv("PHASE4_CHILD_WORKER"), APIKey: os.Getenv("PHASE4_CHILD_API_KEY"),
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{{Name: os.Getenv("PHASE4_CHILD_TYPE"), Version: 1}: {Handler: handler}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}
