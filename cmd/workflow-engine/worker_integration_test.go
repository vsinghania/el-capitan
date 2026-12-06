//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine"
	"github.com/vsinghania/workflow-engine/internal/config"
	dispatchServiceFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/execution"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/job"
	jobServiceFactory "github.com/vsinghania/workflow-engine/internal/job/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/amqptransport"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

func TestDispatchThroughTwoWorkersWithLostResponses(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	firstType := integrationTaskType()
	secondType := integrationTaskType()
	definitions := []task.Definition{integrationDefinition(firstType), integrationDefinition(secondType)}
	registry, err := taskServiceFactory.NewPostgresService(database, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.RegisterCatalog(t.Context(), definitions); err != nil {
		t.Fatal(err)
	}

	brokerURL := os.Getenv("TEST_BROKER_URL")
	if brokerURL == "" {
		t.Fatal("TEST_BROKER_URL is required for integration tests")
	}
	outbox, err := dispatchServiceFactory.NewPostgresService(database)
	if err != nil {
		t.Fatal(err)
	}
	broker, err := rabbitmq.NewBroker(brokerURL, outbox)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	publisherDone := make(chan struct{})
	go func() {
		defer close(publisherDone)
		broker.Run(ctx)
	}()
	defer func() {
		cancel()
		<-publisherDone
		removeOwnedQueues(t, brokerURL, firstType, secondType)
	}()

	handler, err := buildHandler(database, broker, serverOptions{
		Runtime:     config.Server{RequestTimeout: 3 * time.Second},
		Definitions: definitions, PolicyLimits: task.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	proxy := &workerResponseLoss{handler: handler}
	server := httptest.NewServer(proxy)
	defer server.Close()
	awaitWorkerCondition(t, ctx, "publisher readiness", broker.Ready)

	// Accept before workers connect to verify that confirmed messages remain
	// queued. A claim with an incompatible type must leave the attempt untouched.
	first := submitIntegrationJob(t, ctx, server.URL, firstType)
	second := submitIntegrationJob(t, ctx, server.URL, secondType)
	var dispatchID string
	if err := database.ORM().WithContext(ctx).Raw("SELECT id FROM outbox WHERE task_id = ?", first.TaskID).
		Row().Scan(&dispatchID); err != nil {
		t.Fatal(err)
	}
	wrongType := workerwire.Claim{
		WorkerID: "wrong-type", RequestID: "wrong-type", DispatchID: dispatchID,
		TaskID: first.TaskID, Type: secondType,
	}
	workerHTTP(t, ctx, server.URL, http.MethodPost, workerwire.ClaimPath, wrongType, http.StatusNoContent, nil)

	seen := make(chan workflow.Task, 4)
	firstDone := startIntegrationWorker(t, ctx, server.URL, brokerURL, firstType, "first-worker", seen, json.RawMessage(`{"sum":6}`))
	secondDone := startIntegrationWorker(t, ctx, server.URL, brokerURL, secondType, "second-worker", seen, json.RawMessage(`{"wrong":true}`))
	defer func() {
		cancel()
		if err := <-firstDone; err != nil {
			t.Errorf("first worker stopped: %v", err)
		}
		if err := <-secondDone; err != nil {
			t.Errorf("second worker stopped: %v", err)
		}
	}()

	gotTasks := make(map[string]workflow.Task)
	for range 2 {
		select {
		case assignment := <-seen:
			gotTasks[assignment.Type] = assignment
		case <-ctx.Done():
			t.Fatal("both workers did not receive their compatible assignments")
		}
	}
	if gotTasks[firstType].JobID != first.ID || gotTasks[secondType].JobID != second.ID {
		t.Fatalf("workers received incompatible assignments: %v", gotTasks)
	}

	awaitWorkerCondition(t, ctx, "durable completion replay", func() bool {
		return proxy.successfulClaims.Load() >= 3 && proxy.successfulCompletions.Load() >= 3
	})
	for _, expected := range []struct {
		job    integrationJob
		status string
		worker string
	}{
		{first, "succeeded", "first-worker"},
		{second, "failed", "second-worker"},
	} {
		var found integrationJob
		workerHTTP(t, ctx, server.URL, http.MethodGet, "/v1/jobs/"+expected.job.ID, nil, http.StatusOK, &found)
		if found.Status != expected.status || found.AttemptCount != 1 {
			t.Fatalf("unexpected job state: %+v", found)
		}
		if expected.status == "succeeded" {
			var result struct{ Sum int }
			if err := json.Unmarshal(found.Result, &result); err != nil || result.Sum != 6 {
				t.Fatalf("unexpected success result: %q", found.Result)
			}
		} else if found.ErrorCode != workerwire.HandlerFailed {
			t.Fatalf("unexpected public error: %q", found.ErrorCode)
		}
		var history integrationHistory
		workerHTTP(t, ctx, server.URL, http.MethodGet, "/v1/jobs/"+found.ID+"/attempts", nil, http.StatusOK, &history)
		if len(history.Attempts) != 1 || history.Attempts[0].WorkerID != expected.worker ||
			history.Attempts[0].Status != expected.status || history.Attempts[0].FencingToken != 1 ||
			history.Attempts[0].FinishedAt == nil {
			t.Fatalf("unexpected attempt history: %+v", history)
		}
	}
	var marked int64
	if err := database.ORM().WithContext(ctx).Table("outbox").Where("published_at IS NOT NULL").Count(&marked).Error; err != nil || marked != 2 {
		t.Fatalf("confirmed publications: %d, %v", marked, err)
	}

	assignment := gotTasks[firstType]
	conflictingCompletion := workerwire.Completion{
		WorkerID: "first-worker", TaskID: assignment.TaskID, AttemptID: assignment.AttemptID,
		FencingToken: assignment.FencingToken, Result: json.RawMessage(`{"sum":99}`),
	}
	workerHTTP(t, ctx, server.URL, http.MethodPost, workerwire.CompletePath, conflictingCompletion, http.StatusConflict, nil)
	before := proxy.obsoleteClaims.Load()
	replayIntegrationDelivery(t, ctx, brokerURL, workerwire.Notification{
		Version: 1, Type: firstType, DispatchID: dispatchID, TaskID: first.TaskID,
	})
	awaitWorkerCondition(t, ctx, "duplicate dispatch acknowledged as obsolete", func() bool {
		return proxy.obsoleteClaims.Load() > before
	})
	select {
	case extra := <-seen:
		t.Fatalf("duplicate delivery executed again: %+v", extra)
	default:
	}
}

func TestPublicationReplayAndAtomicNamedClaim(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	ctx := t.Context()
	definition := integrationDefinition(integrationTaskType())
	definitions := []task.Definition{definition}
	limits := task.DefaultPolicyLimits()
	registry, err := taskServiceFactory.NewPostgresService(database, limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.RegisterCatalog(ctx, definitions); err != nil {
		t.Fatal(err)
	}
	inputs, err := taskServiceFactory.NewInputValidator(definitions)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := jobServiceFactory.NewPostgresService(database, inputs, readyIntegrationBroker{}, telemetry.New(),
		job.Options{Definitions: definitions, PolicyLimits: limits})
	if err != nil {
		t.Fatal(err)
	}
	accepted, _, err := admission.Submit(ctx, job.SubmitRequest{
		Key: "claim-race", Type: definition.Type, Input: []byte(`{"numbers":[1,2,3]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := dispatchServiceFactory.NewPostgresService(database)
	if err != nil {
		t.Fatal(err)
	}
	first, err := outbox.Reserve(ctx)
	if err != nil || first == nil {
		t.Fatalf("first reservation: %v, %v", first, err)
	}
	missing, err := outbox.Reserve(ctx)
	if err != nil || missing != nil {
		t.Fatalf("reserved dispatch was offered to another publisher: %v, %v", missing, err)
	}
	if err := database.ORM().WithContext(ctx).Exec(
		"UPDATE outbox SET reserved_until = clock_timestamp() - interval '1 second' WHERE id = ?", first.ID,
	).Error; err != nil {
		t.Fatal(err)
	}
	retried, err := outbox.Reserve(ctx)
	if err != nil || retried == nil || retried.ID != first.ID || retried.ReservationID == first.ReservationID {
		t.Fatalf("expired reservation replay: %v, %v", retried, err)
	}
	if err := outbox.Confirm(ctx, *first); err != nil {
		t.Fatal(err)
	}
	var marked bool
	if err := database.ORM().WithContext(ctx).Raw("SELECT published_at IS NOT NULL FROM outbox WHERE id = ?", first.ID).
		Row().Scan(&marked); err != nil || marked {
		t.Fatalf("old reservation marked a newer reservation published: %v, %v", marked, err)
	}
	if err := outbox.Confirm(ctx, *retried); err != nil {
		t.Fatal(err)
	}

	ownership, err := executionServiceFactory.NewPostgresService(database, taskServiceFactory.NewResultValidator())
	if err != nil {
		t.Fatal(err)
	}
	claim, winner := raceNamedClaims(t, ownership, accepted, first.ID)
	replayed, err := ownership.Claim(ctx, claim)
	if err != nil || replayed == nil || replayed.AttemptID != winner.AttemptID || replayed.FencingToken != winner.FencingToken {
		t.Fatalf("winning claim replay: %v, %v", replayed, err)
	}
	history, err := ownership.ListAttempts(ctx, accepted.ID)
	if err != nil || len(history) != 1 {
		t.Fatalf("one durable attempt expected, got %v, %v", history, err)
	}

	// Change only time in the owned test schema to exercise database-time
	// rejection without a sleep or a dependence on the worker's wall clock.
	err = database.ORM().WithContext(ctx).Exec(`
		UPDATE attempts
		SET started_at = clock_timestamp() - interval '2 seconds',
		    deadline_at = clock_timestamp() - interval '1 second'
		WHERE id = ?
	`, winner.AttemptID).Error
	if err != nil {
		t.Fatal(err)
	}
	expired, err := ownership.Claim(ctx, claim)
	if err != nil || expired != nil {
		t.Fatalf("expired claim replay: %v, %v", expired, err)
	}
	err = ownership.Complete(ctx, execution.Completion{
		TaskID: accepted.TaskID, AttemptID: winner.AttemptID, FencingToken: winner.FencingToken,
		WorkerID: claim.WorkerID, Result: []byte(`{"sum":6}`),
	})
	if !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late completion returned %v, want stale owner", err)
	}
	running, err := admission.GetJob(ctx, accepted.ID)
	if err != nil || running.Status != job.Running || running.AttemptCount != 1 {
		t.Fatalf("late completion changed job: %+v, %v", running, err)
	}
}

type readyIntegrationBroker struct{}

func (readyIntegrationBroker) Ready() bool { return true }

type claimOutcome struct {
	claim      execution.Claim
	assignment *execution.Assignment
	err        error
}

func raceNamedClaims(t *testing.T, executionService execution.IService, accepted job.Job, dispatchID string) (execution.Claim, *execution.Assignment) {
	t.Helper()
	const claims = 8
	start := make(chan struct{})
	outcomes := make(chan claimOutcome, claims)
	for index := range claims {
		go func() {
			<-start
			claim := execution.Claim{
				WorkerID: fmt.Sprintf("contender-%d", index), RequestID: fmt.Sprintf("request-%d", index),
				DispatchID: dispatchID, TaskID: accepted.TaskID, Type: accepted.Type,
			}
			assignment, err := executionService.Claim(t.Context(), claim)
			outcomes <- claimOutcome{claim: claim, assignment: assignment, err: err}
		}()
	}
	close(start)
	var winners []claimOutcome
	for range claims {
		outcome := <-outcomes
		if outcome.err != nil {
			t.Error(outcome.err)
		}
		if outcome.assignment != nil {
			winners = append(winners, outcome)
		}
	}
	if len(winners) != 1 {
		t.Fatalf("named dispatch had %d winning claims, want 1", len(winners))
	}
	return winners[0].claim, winners[0].assignment
}

type integrationJob struct {
	ID           string          `json:"id"`
	TaskID       string          `json:"task_id"`
	Status       string          `json:"status"`
	AttemptCount int             `json:"attempt_count"`
	Result       json.RawMessage `json:"result"`
	ErrorCode    string          `json:"error_code"`
}

type integrationHistory struct {
	Attempts []struct {
		WorkerID     string     `json:"worker_id"`
		Status       string     `json:"status"`
		FencingToken int64      `json:"fencing_token"`
		FinishedAt   *time.Time `json:"finished_at"`
	} `json:"attempts"`
}

type workerResponseLoss struct {
	handler               http.Handler
	successfulClaims      atomic.Int32
	successfulCompletions atomic.Int32
	obsoleteClaims        atomic.Int32
}

// Drop the first committed reply for each operation before sending HTTP headers.
func (proxy *workerResponseLoss) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	recorded := httptest.NewRecorder()
	proxy.handler.ServeHTTP(recorded, request)
	drop := false
	if request.URL.Path == workerwire.ClaimPath {
		switch recorded.Code {
		case http.StatusOK:
			drop = proxy.successfulClaims.Add(1) == 1
		case http.StatusNoContent:
			proxy.obsoleteClaims.Add(1)
		}
	}
	if request.URL.Path == workerwire.CompletePath && recorded.Code == http.StatusNoContent {
		drop = proxy.successfulCompletions.Add(1) == 1
	}
	if drop {
		connection, _, err := http.NewResponseController(writer).Hijack()
		if err == nil {
			_ = connection.Close()
			return
		}
	}
	for name, values := range recorded.Header() {
		writer.Header()[name] = values
	}
	writer.WriteHeader(recorded.Code)
	_, _ = recorded.Body.WriteTo(writer)
}

func integrationTaskType() string {
	return "test.phase3_" + strings.ToLower(rand.Text()) + ".v1"
}

func integrationDefinition(taskType string) task.Definition {
	return task.Definition{
		Type: taskType, Policy: task.DefaultPolicy(),
		InputSchema:  []byte(`{"type":"object"}`),
		OutputSchema: []byte(`{"type":"object","required":["sum"],"properties":{"sum":{"type":"integer"}}}`),
	}
}

func startIntegrationWorker(t *testing.T, ctx context.Context, endpoint, brokerURL, taskType, workerID string, seen chan<- workflow.Task, result json.RawMessage) <-chan error {
	t.Helper()
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint, BrokerURL: brokerURL, WorkerID: workerID,
		Handlers: map[string]workflow.Handler{
			taskType: func(ctx context.Context, assignment workflow.Task) (json.RawMessage, error) {
				select {
				case seen <- assignment:
					return result, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	return done
}

func submitIntegrationJob(t *testing.T, ctx context.Context, endpoint, taskType string) integrationJob {
	t.Helper()
	raw := []byte(fmt.Sprintf(`{"type":%q,"input":{"numbers":[1,2,3]}}`, taskType))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/jobs", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", taskType)
	var job integrationJob
	integrationHTTP(t, request, http.StatusAccepted, &job)
	return job
}

func workerHTTP(t *testing.T, ctx context.Context, endpoint, method, path string, payload any, expected int, output any) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(raw)
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint+path, body)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	integrationHTTP(t, request, expected, output)
}

func integrationHTTP(t *testing.T, request *http.Request, expected int, output any) {
	t.Helper()
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != expected {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		t.Fatalf("%s %s returned %d, want %d (%s)", request.Method, request.URL.Path, response.StatusCode, expected, body)
	}
	if output != nil {
		if err := json.NewDecoder(response.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	}
}

func awaitWorkerCondition(t *testing.T, ctx context.Context, reason string, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", reason)
		}
	}
}

func replayIntegrationDelivery(t *testing.T, ctx context.Context, brokerURL string, message workerwire.Notification) {
	t.Helper()
	connection, err := amqptransport.Open(ctx, brokerURL)
	if err != nil {
		t.Fatal("open AMQP test connection")
	}
	defer connection.Close()
	channel, err := connection.AMQP.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := channel.Confirm(false); err != nil {
		t.Fatal(err)
	}
	confirmed := channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	body, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	err = channel.PublishWithContext(ctx, "", workerwire.ReadyQueue(message.Type), true, false, amqp.Publishing{
		ContentType: "application/json", MessageId: message.DispatchID, Body: body,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case reply := <-confirmed:
		if !reply.Ack {
			t.Fatal("test dispatch was not confirmed")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for the test dispatch confirmation")
	}
}

func removeOwnedQueues(t *testing.T, brokerURL string, taskTypes ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := amqptransport.Open(ctx, brokerURL)
	if err != nil {
		t.Error("open AMQP connection for test queue cleanup")
		return
	}
	defer connection.Close()
	stopOnCancel := context.AfterFunc(ctx, connection.Close)
	defer stopOnCancel()
	channel, err := connection.AMQP.Channel()
	if err != nil {
		t.Error(err)
		return
	}
	for _, taskType := range taskTypes {
		if _, err := channel.QueueDelete(workerwire.ReadyQueue(taskType), false, false, false); err != nil {
			t.Errorf("remove owned queue for %s: %v", taskType, err)
			return
		}
	}
}
