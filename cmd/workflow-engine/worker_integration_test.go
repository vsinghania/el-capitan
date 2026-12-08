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
	dispatchFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/execution"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/job"
	jobServiceFactory "github.com/vsinghania/workflow-engine/internal/job/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

func TestDispatchThroughTwoWorkersWithLostResponses(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	successTaskType := integrationTaskType()
	invalidOutputTaskType := integrationTaskType()
	definitions := []task.Definition{integrationDefinition(successTaskType), integrationDefinition(invalidOutputTaskType)}
	catalogService, err := taskServiceFactory.NewPostgresService(database, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := catalogService.RegisterCatalog(t.Context(), definitions); err != nil {
		t.Fatal(err)
	}

	brokerURL := os.Getenv("TEST_BROKER_URL")
	if brokerURL == "" {
		t.Fatal("TEST_BROKER_URL is required for integration tests")
	}
	dispatchPublisher, err := dispatchFactory.NewRabbitMQPublisher(database, brokerURL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	publisherDone := make(chan struct{})
	go func() {
		defer close(publisherDone)
		dispatchPublisher.Run(ctx)
	}()
	defer func() {
		cancel()
		<-publisherDone
		removeOwnedQueues(t, brokerURL, successTaskType, invalidOutputTaskType)
	}()

	handler, err := buildHandler(database, dispatchPublisher, serverOptions{
		DefinitionPolicyDefaults: task.DefaultPolicy(),
		Runtime:                  config.Server{LegacyExecution: true, RequestTimeout: 3 * time.Second, Lifecycle: execution.DefaultLifecycleOptions()},
		Definitions:              definitions, PolicyLimits: task.DefaultPolicyLimits(),
	}, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	responseDroppingHandler := &workerResponseLoss{handler: handler}
	server := httptest.NewServer(responseDroppingHandler)
	defer server.Close()
	awaitWorkerCondition(t, ctx, "publisher readiness", dispatchPublisher.Ready)

	// Accept before workers connect to verify that confirmed messages remain
	// queued. A claim with an incompatible type must leave the attempt untouched.
	successJob := submitIntegrationJob(t, ctx, server.URL, successTaskType)
	invalidOutputJob := submitIntegrationJob(t, ctx, server.URL, invalidOutputTaskType)
	var dispatchID string
	if err := database.ORM().WithContext(ctx).Raw("SELECT id FROM outbox WHERE task_id = ?", successJob.TaskID).
		Row().Scan(&dispatchID); err != nil {
		t.Fatal(err)
	}
	incompatibleClaim := workerwire.Claim{
		WorkerID: "wrong-type", RequestID: "wrong-type", DispatchID: dispatchID,
		TaskID: successJob.TaskID, Type: invalidOutputTaskType,
	}
	workerHTTP(t, ctx, server.URL, http.MethodPost, workerwire.ClaimPath, incompatibleClaim, http.StatusNoContent, nil)

	receivedTasks := make(chan workflow.Task, 4)
	successWorkerDone := startIntegrationWorker(t, ctx, server.URL, brokerURL, successTaskType, "first-worker", receivedTasks, json.RawMessage(`{"sum":6}`))
	invalidOutputWorkerDone := startIntegrationWorker(t, ctx, server.URL, brokerURL, invalidOutputTaskType, "second-worker", receivedTasks, json.RawMessage(`{"wrong":true}`))
	defer func() {
		cancel()
		if err := <-successWorkerDone; err != nil {
			t.Errorf("first worker stopped: %v", err)
		}
		if err := <-invalidOutputWorkerDone; err != nil {
			t.Errorf("second worker stopped: %v", err)
		}
	}()

	assignmentsByTaskType := make(map[string]workflow.Task)
	for range 2 {
		select {
		case assignment := <-receivedTasks:
			assignmentsByTaskType[assignment.Type] = assignment
		case <-ctx.Done():
			t.Fatal("both workers did not receive their compatible assignments")
		}
	}
	if assignmentsByTaskType[successTaskType].JobID != successJob.ID || assignmentsByTaskType[invalidOutputTaskType].JobID != invalidOutputJob.ID {
		t.Fatalf("workers received incompatible assignments: %v", assignmentsByTaskType)
	}

	awaitWorkerCondition(t, ctx, "durable completion replay", func() bool {
		return responseDroppingHandler.successfulClaims.Load() >= 3 && responseDroppingHandler.successfulCompletions.Load() >= 3
	})
	for _, expected := range []struct {
		job    integrationJob
		status string
		worker string
	}{
		{successJob, "succeeded", "first-worker"},
		{invalidOutputJob, "failed", "second-worker"},
	} {
		var inspectedJob integrationJob
		workerHTTP(t, ctx, server.URL, http.MethodGet, "/v1/jobs/"+expected.job.ID, nil, http.StatusOK, &inspectedJob)
		if inspectedJob.Status != expected.status || inspectedJob.AttemptCount != 1 {
			t.Fatalf("unexpected job state: %+v", inspectedJob)
		}
		if expected.status == "succeeded" {
			var sumResult struct{ Sum int }
			if err := json.Unmarshal(inspectedJob.Result, &sumResult); err != nil || sumResult.Sum != 6 {
				t.Fatalf("unexpected success result: %q", inspectedJob.Result)
			}
		} else if inspectedJob.ErrorCode != workerwire.InvalidResult {
			t.Fatalf("unexpected public error: %q", inspectedJob.ErrorCode)
		}
		var history integrationHistory
		workerHTTP(t, ctx, server.URL, http.MethodGet, "/v1/jobs/"+inspectedJob.ID+"/attempts", nil, http.StatusOK, &history)
		if len(history.Attempts) != 1 || history.Attempts[0].WorkerID != expected.worker ||
			history.Attempts[0].Status != expected.status || history.Attempts[0].FencingToken != 1 ||
			history.Attempts[0].FinishedAt == nil {
			t.Fatalf("unexpected attempt history: %+v", history)
		}
	}
	var publishedDispatchCount int64
	if err := database.ORM().WithContext(ctx).Table("outbox").Where("published_at IS NOT NULL").Count(&publishedDispatchCount).Error; err != nil || publishedDispatchCount != 2 {
		t.Fatalf("confirmed publications: %d, %v", publishedDispatchCount, err)
	}

	assignment := assignmentsByTaskType[successTaskType]
	conflictingCompletion := workerwire.Completion{
		WorkerID: "first-worker", TaskID: assignment.TaskID, AttemptID: assignment.AttemptID,
		FencingToken: assignment.FencingToken, Result: json.RawMessage(`{"sum":99}`),
	}
	workerHTTP(t, ctx, server.URL, http.MethodPost, workerwire.CompletePath, conflictingCompletion, http.StatusConflict, nil)
	obsoleteClaimsBeforeReplay := responseDroppingHandler.obsoleteClaims.Load()
	replayIntegrationDelivery(t, ctx, brokerURL, workerwire.Notification{
		Version: 1, Type: successTaskType, DispatchID: dispatchID, TaskID: successJob.TaskID,
	})
	awaitWorkerCondition(t, ctx, "duplicate dispatch acknowledged as obsolete", func() bool {
		return responseDroppingHandler.obsoleteClaims.Load() > obsoleteClaimsBeforeReplay
	})
	select {
	case duplicateAssignment := <-receivedTasks:
		t.Fatalf("duplicate delivery executed again: %+v", duplicateAssignment)
	default:
	}
}

func TestPublicationReplayAndAtomicNamedClaim(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	ctx := t.Context()
	definition := integrationDefinition(integrationTaskType())
	definitions := []task.Definition{definition}
	limits := task.DefaultPolicyLimits()
	catalogService, err := taskServiceFactory.NewPostgresService(database, limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := catalogService.RegisterCatalog(ctx, definitions); err != nil {
		t.Fatal(err)
	}
	inputValidator, err := taskServiceFactory.NewInputValidator(definitions)
	if err != nil {
		t.Fatal(err)
	}
	jobService, err := jobServiceFactory.NewPostgresService(database, inputValidator, readyIntegrationBroker{}, telemetry.New(),
		job.Options{Definitions: definitions, PolicyLimits: limits})
	if err != nil {
		t.Fatal(err)
	}
	acceptedJob, _, err := jobService.Submit(ctx, job.SubmitRequest{
		Key: "claim-race", Type: definition.Type, Input: []byte(`{"numbers":[1,2,3]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	dispatchService, err := dispatchFactory.NewPostgresService(database)
	if err != nil {
		t.Fatal(err)
	}
	originalReservation, err := dispatchService.ReserveNextPublication(ctx)
	if err != nil || originalReservation == nil {
		t.Fatalf("first reservation: %v, %v", originalReservation, err)
	}
	competingReservation, err := dispatchService.ReserveNextPublication(ctx)
	if err != nil || competingReservation != nil {
		t.Fatalf("reserved dispatch was offered to another publisher: %v, %v", competingReservation, err)
	}
	if err := database.ORM().WithContext(ctx).Exec(
		"UPDATE outbox SET reserved_until = clock_timestamp() - interval '1 second' WHERE id = ?", originalReservation.DispatchID,
	).Error; err != nil {
		t.Fatal(err)
	}
	replacementReservation, err := dispatchService.ReserveNextPublication(ctx)
	if err != nil || replacementReservation == nil || replacementReservation.DispatchID != originalReservation.DispatchID || replacementReservation.ReservationID == originalReservation.ReservationID {
		t.Fatalf("expired reservation replay: %v, %v", replacementReservation, err)
	}
	if err := dispatchService.MarkPublished(ctx, *originalReservation); err != nil {
		t.Fatal(err)
	}
	var publicationMarked bool
	if err := database.ORM().WithContext(ctx).Raw("SELECT published_at IS NOT NULL FROM outbox WHERE id = ?", originalReservation.DispatchID).
		Row().Scan(&publicationMarked); err != nil || publicationMarked {
		t.Fatalf("old reservation marked a newer reservation published: %v, %v", publicationMarked, err)
	}
	if err := dispatchService.MarkPublished(ctx, *replacementReservation); err != nil {
		t.Fatal(err)
	}

	executionService, err := executionServiceFactory.NewPostgresService(database, taskServiceFactory.NewResultValidator(), execution.DefaultLifecycleOptions().Lease, nil)
	if err != nil {
		t.Fatal(err)
	}
	winningClaim, winningAssignment := raceNamedClaims(t, executionService, acceptedJob, originalReservation.DispatchID)
	replayedAssignment, err := executionService.ClaimDispatch(ctx, winningClaim)
	if err != nil || replayedAssignment == nil || replayedAssignment.AttemptID != winningAssignment.AttemptID || replayedAssignment.FencingToken != winningAssignment.FencingToken {
		t.Fatalf("winning claim replay: %v, %v", replayedAssignment, err)
	}
	history, err := executionService.ListJobAttempts(ctx, acceptedJob.ID)
	if err != nil || len(history) != 1 {
		t.Fatalf("one durable attempt expected, got %v, %v", history, err)
	}

	// Change only time in the owned test schema to exercise database-time
	// rejection without a sleep or a dependence on the worker's wall clock.
	err = database.ORM().WithContext(ctx).Exec(`
		UPDATE attempts
		SET started_at = clock_timestamp() - interval '2 seconds',
		    deadline_at = statement_timestamp() - interval '1 second',
		    lease_expires_at = statement_timestamp() - interval '1 second'
		WHERE id = ?
	`, winningAssignment.AttemptID).Error
	if err != nil {
		t.Fatal(err)
	}
	expiredAssignment, err := executionService.ClaimDispatch(ctx, winningClaim)
	if err != nil || expiredAssignment != nil {
		t.Fatalf("expired claim replay: %v, %v", expiredAssignment, err)
	}
	err = executionService.CompleteAttempt(ctx, execution.Completion{
		TaskID: acceptedJob.TaskID, AttemptID: winningAssignment.AttemptID, FencingToken: winningAssignment.FencingToken,
		WorkerID: winningClaim.WorkerID, Result: []byte(`{"sum":6}`),
	})
	if !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late completion returned %v, want stale owner", err)
	}
	inspectedJob, err := jobService.GetJob(ctx, acceptedJob.ID)
	if err != nil || inspectedJob.Status != job.Running || inspectedJob.AttemptCount != 1 {
		t.Fatalf("late completion changed job: %+v, %v", inspectedJob, err)
	}
}

type readyIntegrationBroker struct{}

func (readyIntegrationBroker) Ready() bool { return true }

type claimOutcome struct {
	claim      execution.Claim
	assignment *execution.Assignment
	err        error
}

func raceNamedClaims(t *testing.T, executionService execution.IService, acceptedJob job.Job, dispatchID string) (execution.Claim, *execution.Assignment) {
	t.Helper()
	const contenderCount = 8
	startClaims := make(chan struct{})
	claimOutcomes := make(chan claimOutcome, contenderCount)
	for index := range contenderCount {
		go func() {
			<-startClaims
			claimRequest := execution.Claim{
				WorkerID: fmt.Sprintf("contender-%d", index), RequestID: fmt.Sprintf("request-%d", index),
				DispatchID: dispatchID, TaskID: acceptedJob.TaskID, TaskType: acceptedJob.Type,
			}
			assignment, err := executionService.ClaimDispatch(t.Context(), claimRequest)
			claimOutcomes <- claimOutcome{claim: claimRequest, assignment: assignment, err: err}
		}()
	}
	close(startClaims)
	var winningClaims []claimOutcome
	for range contenderCount {
		outcome := <-claimOutcomes
		if outcome.err != nil {
			t.Error(outcome.err)
		}
		if outcome.assignment != nil {
			winningClaims = append(winningClaims, outcome)
		}
	}
	if len(winningClaims) != 1 {
		t.Fatalf("named dispatch had %d winning claims, want 1", len(winningClaims))
	}
	return winningClaims[0].claim, winningClaims[0].assignment
}

type integrationJob struct {
	ID             string          `json:"id"`
	TaskID         string          `json:"task_id"`
	Status         string          `json:"status"`
	AttemptCount   int             `json:"attempt_count"`
	NextEligibleAt *time.Time      `json:"next_eligible_at"`
	Result         json.RawMessage `json:"result"`
	ErrorCode      string          `json:"error_code"`
}

type integrationHistory struct {
	Attempts []integrationAttempt `json:"attempts"`
}

type integrationAttempt struct {
	ID              string     `json:"id"`
	Number          int        `json:"number"`
	WorkerID        string     `json:"worker_id"`
	Status          string     `json:"status"`
	FencingToken    int64      `json:"fencing_token"`
	StartedAt       time.Time  `json:"started_at"`
	DeadlineAt      time.Time  `json:"deadline_at"`
	LeaseExpiresAt  time.Time  `json:"lease_expires_at"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at"`
	FinishedAt      *time.Time `json:"finished_at"`
	ErrorCode       string     `json:"error_code"`
}

type workerResponseLoss struct {
	handler               http.Handler
	successfulClaims      atomic.Int32
	successfulCompletions atomic.Int32
	obsoleteClaims        atomic.Int32
}

// Drop the first committed reply for each operation before sending HTTP headers.
func (proxy *workerResponseLoss) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	recordedResponse := httptest.NewRecorder()
	proxy.handler.ServeHTTP(recordedResponse, request)
	dropCommittedResponse := false
	if request.URL.Path == workerwire.ClaimPath {
		switch recordedResponse.Code {
		case http.StatusOK:
			dropCommittedResponse = proxy.successfulClaims.Add(1) == 1
		case http.StatusNoContent:
			proxy.obsoleteClaims.Add(1)
		}
	}
	if request.URL.Path == workerwire.CompletePath && recordedResponse.Code == http.StatusNoContent {
		dropCommittedResponse = proxy.successfulCompletions.Add(1) == 1
	}
	if dropCommittedResponse {
		connection, _, err := http.NewResponseController(writer).Hijack()
		if err == nil {
			_ = connection.Close()
			return
		}
	}
	for name, values := range recordedResponse.Header() {
		writer.Header()[name] = values
	}
	writer.WriteHeader(recordedResponse.Code)
	_, _ = recordedResponse.Body.WriteTo(writer)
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

func startIntegrationWorker(t *testing.T, ctx context.Context, endpoint, brokerURL, taskType, workerID string, receivedTasks chan<- workflow.Task, handlerResult json.RawMessage) <-chan error {
	t.Helper()
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint, BrokerURL: brokerURL, WorkerID: workerID,
		Handlers: map[string]workflow.Handler{
			taskType: func(ctx context.Context, assignment workflow.Task) (json.RawMessage, error) {
				select {
				case receivedTasks <- assignment:
					return handlerResult, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerDone := make(chan error, 1)
	go func() { workerDone <- worker.Run(ctx) }()
	return workerDone
}

func submitIntegrationJob(t *testing.T, ctx context.Context, endpoint, taskType string) integrationJob {
	t.Helper()
	submissionBody := []byte(fmt.Sprintf(`{"type":%q,"input":{"numbers":[1,2,3]}}`, taskType))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/jobs", bytes.NewReader(submissionBody))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", taskType)
	var acceptedJob integrationJob
	integrationHTTP(t, request, http.StatusAccepted, &acceptedJob)
	return acceptedJob
}

func workerHTTP(t *testing.T, ctx context.Context, endpoint, method, path string, requestPayload any, expectedStatus int, responseTarget any) {
	t.Helper()
	var requestBody io.Reader
	if requestPayload != nil {
		requestJSON, err := json.Marshal(requestPayload)
		if err != nil {
			t.Fatal(err)
		}
		requestBody = bytes.NewReader(requestJSON)
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint+path, requestBody)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	integrationHTTP(t, request, expectedStatus, responseTarget)
}

func integrationHTTP(t *testing.T, request *http.Request, expectedStatus int, responseTarget any) {
	t.Helper()
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != expectedStatus {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		t.Fatalf("%s %s returned %d, want %d (%s)", request.Method, request.URL.Path, response.StatusCode, expectedStatus, body)
	}
	if responseTarget != nil {
		if err := json.NewDecoder(response.Body).Decode(responseTarget); err != nil {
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

func replayIntegrationDelivery(t *testing.T, ctx context.Context, brokerURL string, notification workerwire.Notification) {
	t.Helper()
	connection, err := rabbitmq.Open(ctx, brokerURL)
	if err != nil {
		t.Fatal("open AMQP test connection")
	}
	defer connection.Close()
	channel, err := rabbitmq.OpenChannel(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	if err := channel.Confirm(false); err != nil {
		t.Fatal(err)
	}
	publishConfirmations := channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	notificationBody, err := json.Marshal(notification)
	if err != nil {
		t.Fatal(err)
	}
	err = channel.PublishWithContext(ctx, "", workerwire.ReadyQueue(notification.Type), true, false, amqp.Publishing{
		ContentType: "application/json", MessageId: notification.DispatchID, Body: notificationBody,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case confirmation := <-publishConfirmations:
		if !confirmation.Ack {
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
	connection, err := rabbitmq.Open(ctx, brokerURL)
	if err != nil {
		t.Error("open AMQP connection for test queue cleanup")
		return
	}
	defer connection.Close()
	stopOnCancel := context.AfterFunc(ctx, connection.Close)
	defer stopOnCancel()
	channel, err := rabbitmq.OpenChannel(ctx, connection)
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
