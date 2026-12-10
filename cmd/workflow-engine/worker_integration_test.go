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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/config"
	dispatchFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/execution"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	"github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestDispatchThroughTwoWorkersWithLostResponses(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	successTaskType := integrationTaskType()
	invalidOutputTaskType := integrationTaskType()
	actor := newIntegrationActor(t, database, "dispatch-workers")
	registry := testDefinitionService(t, database)
	successVersion := registerIntegrationDefinition(t, registry, actor.scope, integrationDefinition(successTaskType))
	invalidVersion := registerIntegrationDefinition(t, registry, actor.scope, integrationDefinition(invalidOutputTaskType))
	tenantID := string(actor.scope.TenantID)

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
		removeOwnedQueues(t, brokerURL, tenantID, successVersion.ID, invalidVersion.ID)
	}()

	lifecycle := execution.DefaultLifecycleOptions()
	lifecycle.Lease.Heartbeat = 50 * time.Millisecond
	handler, err := buildHandler(database, serverOptions{
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
		Runtime:                  config.Server{RequestTimeout: 3 * time.Second, Lifecycle: lifecycle},
		PolicyLimits:             taskpolicy.DefaultPolicyLimits(),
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
	successTask := submitIntegrationTask(t, ctx, server.URL, actor.key, successTaskType)
	invalidOutputTask := submitIntegrationTask(t, ctx, server.URL, actor.key, invalidOutputTaskType)
	var dispatchID string
	if err := database.ORM().WithContext(ctx).Raw("SELECT id FROM outbox WHERE task_id = ?", successTask.ID).
		Row().Scan(&dispatchID); err != nil {
		t.Fatal(err)
	}
	incompatibleClaim := workerwire.Claim{
		WorkerID: "wrong-type", RequestID: "wrong-type", DispatchID: dispatchID,
		TaskID: successTask.ID, DefinitionVersionID: invalidVersion.ID,
	}
	workerHTTP(t, ctx, server.URL, actor.key, http.MethodPost, workerwire.ClaimPath, incompatibleClaim, http.StatusNoContent, nil)

	receivedTasks := make(chan workflow.Task, 4)
	successWorkerDone := startIntegrationWorker(t, ctx, server.URL, actor.key, brokerURL, successTaskType, "first-worker", receivedTasks, json.RawMessage(`{"sum":6}`))
	invalidOutputWorkerDone := startIntegrationWorker(t, ctx, server.URL, actor.key, brokerURL, invalidOutputTaskType, "second-worker", receivedTasks, json.RawMessage(`{"wrong":true}`))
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
			assignmentsByTaskType[assignment.Definition.Name] = assignment
		case <-ctx.Done():
			t.Fatal("both workers did not receive their compatible assignments")
		}
	}
	if assignmentsByTaskType[successTaskType].TaskID != successTask.ID || assignmentsByTaskType[invalidOutputTaskType].TaskID != invalidOutputTask.ID {
		t.Fatalf("workers received incompatible assignments: %v", assignmentsByTaskType)
	}

	awaitWorkerCondition(t, ctx, "durable completion replay", func() bool {
		return responseDroppingHandler.successfulClaims.Load() >= 3 && responseDroppingHandler.successfulCompletions.Load() >= 3 &&
			responseDroppingHandler.completionDroppedAfterHeartbeat.Load()
	})
	for _, expected := range []struct {
		task   integrationTask
		status string
		worker string
	}{
		{successTask, "succeeded", "first-worker"},
		{invalidOutputTask, "failed", "second-worker"},
	} {
		var inspectedTask integrationTask
		workerHTTP(t, ctx, server.URL, actor.key, http.MethodGet, "/v1/tasks/"+expected.task.ID, nil, http.StatusOK, &inspectedTask)
		if inspectedTask.Status != expected.status || inspectedTask.AttemptCount != 1 {
			t.Fatalf("unexpected task state: %+v", inspectedTask)
		}
		if expected.status == "succeeded" {
			var sumResult struct{ Sum int }
			if err := json.Unmarshal(inspectedTask.Result, &sumResult); err != nil || sumResult.Sum != 6 {
				t.Fatalf("unexpected success result: %q", inspectedTask.Result)
			}
		} else if inspectedTask.ErrorCode != workerwire.InvalidResult {
			t.Fatalf("unexpected public error: %q", inspectedTask.ErrorCode)
		}
		var history integrationHistory
		workerHTTP(t, ctx, server.URL, actor.key, http.MethodGet, "/v1/tasks/"+inspectedTask.ID+"/attempts", nil, http.StatusOK, &history)
		if len(history.Items) != 1 || history.Items[0].WorkerID != expected.worker ||
			history.Items[0].Status != expected.status || history.Items[0].FencingToken != 1 ||
			history.Items[0].FinishedAt == nil {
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
	workerHTTP(t, ctx, server.URL, actor.key, http.MethodPost, workerwire.CompletePath, conflictingCompletion, http.StatusConflict, nil)
	obsoleteClaimsBeforeReplay := responseDroppingHandler.obsoleteClaims.Load()
	replayIntegrationDelivery(t, ctx, brokerURL, workerwire.Notification{
		Version: 1, TenantID: tenantID, DefinitionVersionID: successVersion.ID, DispatchID: dispatchID, TaskID: successTask.ID,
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
	scope := tenant.TenantContext{TenantID: tenant.MigrationID}
	definitions := testDefinitionService(t, database)
	definition := registerIntegrationDefinition(t, definitions, scope, integrationDefinition(integrationTaskType()))
	taskService, err := taskServiceFactory.NewPostgresService(database, definitions, nil, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	accepted, _, err := taskService.Submit(ctx, scope, task.SubmitRequest{
		Key: "claim-race", Definition: taskdefinition.VersionReference{Name: definition.Name, Version: definition.Version},
		Input: []byte(`{"numbers":[1,2,3]}`),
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

	executionService, err := executionServiceFactory.NewPostgresService(database, definitions, execution.DefaultLifecycleOptions().Lease, nil)
	if err != nil {
		t.Fatal(err)
	}
	winningClaim, winningAssignment := raceNamedClaims(t, executionService, scope, accepted, originalReservation.DispatchID)
	replayedAssignment, err := executionService.ClaimDispatch(ctx, scope, winningClaim)
	if err != nil || replayedAssignment == nil || replayedAssignment.AttemptID != winningAssignment.AttemptID || replayedAssignment.FencingToken != winningAssignment.FencingToken {
		t.Fatalf("winning claim replay: %v, %v", replayedAssignment, err)
	}
	history, err := executionService.ListTaskAttempts(ctx, scope, accepted.ID, execution.AttemptQuery{})
	if err != nil || len(history.Items) != 1 {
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
	expiredAssignment, err := executionService.ClaimDispatch(ctx, scope, winningClaim)
	if err != nil || expiredAssignment != nil {
		t.Fatalf("expired claim replay: %v, %v", expiredAssignment, err)
	}
	err = executionService.CompleteAttempt(ctx, scope, execution.Completion{
		TaskID: accepted.ID, AttemptID: winningAssignment.AttemptID, FencingToken: winningAssignment.FencingToken,
		WorkerID: winningClaim.WorkerID, Result: []byte(`{"sum":6}`),
	})
	if !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late completion returned %v, want stale owner", err)
	}
	inspectedTask, err := taskService.GetTask(ctx, scope, accepted.ID)
	if err != nil || inspectedTask.Status != task.Running || inspectedTask.AttemptCount != 1 {
		t.Fatalf("late completion changed task: %+v, %v", inspectedTask, err)
	}
}

type claimOutcome struct {
	claim      execution.Claim
	assignment *execution.Assignment
	err        error
}

func raceNamedClaims(t *testing.T, executionService execution.IService, scope tenant.TenantContext, accepted task.Task, dispatchID string) (execution.Claim, *execution.Assignment) {
	t.Helper()
	const contenderCount = 8
	startClaims := make(chan struct{})
	claimOutcomes := make(chan claimOutcome, contenderCount)
	for index := range contenderCount {
		go func() {
			<-startClaims
			claimRequest := execution.Claim{
				WorkerID: fmt.Sprintf("contender-%d", index), RequestID: fmt.Sprintf("request-%d", index),
				DispatchID: dispatchID, TaskID: accepted.ID, DefinitionVersionID: accepted.DefinitionVersionID,
			}
			assignment, err := executionService.ClaimDispatch(t.Context(), scope, claimRequest)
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

type integrationTask = workflow.TaskExecution
type integrationHistory = workflow.TaskAttemptPage
type integrationAttempt = workflow.TaskAttempt

type workerResponseLoss struct {
	dropInteractions                bool
	successfulCheckpoints           atomic.Int32
	successfulSuspensions           atomic.Int32
	suspensionDroppedAfterHeartbeat atomic.Bool
	handler                         http.Handler
	successfulClaims                atomic.Int32
	successfulCompletions           atomic.Int32
	obsoleteClaims                  atomic.Int32
	staleHeartbeats                 sync.Map
	completionDroppedAfterHeartbeat atomic.Bool
}

// Drop the first committed reply for each operation before sending HTTP headers.
func (proxy *workerResponseLoss) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	var ownership workerwire.Heartbeat
	if request.URL.Path == workerwire.CompletePath || request.URL.Path == workerwire.HeartbeatPath || request.URL.Path == workerwire.SuspendPath {
		body, err := io.ReadAll(request.Body)
		if err != nil || json.Unmarshal(body, &ownership) != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = request.Body.Close()
		request.Body = io.NopCloser(bytes.NewReader(body))
	}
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
	if request.URL.Path == workerwire.HeartbeatPath && recordedResponse.Code == http.StatusConflict {
		signal := proxy.rejectionSignal(ownership.AttemptID)
		select {
		case signal <- struct{}{}:
		default:
		}
	}
	if request.URL.Path == workerwire.CompletePath && recordedResponse.Code == http.StatusNoContent {
		dropCommittedResponse = proxy.successfulCompletions.Add(1) == 1
		if dropCommittedResponse {
			select {
			case <-proxy.rejectionSignal(ownership.AttemptID):
				proxy.completionDroppedAfterHeartbeat.Store(true)
			case <-request.Context().Done():
				return
			}
		}
	}
	if proxy.dropInteractions && recordedResponse.Code == http.StatusOK {
		switch request.URL.Path {
		case workerwire.CheckpointPath:
			dropCommittedResponse = proxy.successfulCheckpoints.Add(1) == 1
		case workerwire.SuspendPath:
			dropCommittedResponse = proxy.successfulSuspensions.Add(1) == 1
			if dropCommittedResponse {
				select {
				case <-proxy.rejectionSignal(ownership.AttemptID):
					proxy.suspensionDroppedAfterHeartbeat.Store(true)
				case <-request.Context().Done():
					return
				}
			}
		}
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

func (proxy *workerResponseLoss) rejectionSignal(attemptID string) chan struct{} {
	signal, _ := proxy.staleHeartbeats.LoadOrStore(attemptID, make(chan struct{}, 1))
	return signal.(chan struct{})
}

func integrationTaskType() string {
	return "test.phase3_" + strings.ToLower(rand.Text())
}

func integrationDefinition(taskType string) integrationContract {
	return integrationContract{
		Name: taskType, Policy: taskpolicy.DefaultPolicy(),
		InputSchema:  []byte(`{"type":"object"}`),
		OutputSchema: []byte(`{"type":"object","required":["sum"],"properties":{"sum":{"type":"integer"}}}`),
	}
}

func startIntegrationWorker(t *testing.T, ctx context.Context, endpoint, apiKey, brokerURL, taskType, workerID string, receivedTasks chan<- workflow.Task, handlerResult json.RawMessage) <-chan error {
	t.Helper()
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint, APIKey: apiKey, BrokerURL: brokerURL, WorkerID: workerID,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			{Name: taskType, Version: 1}: {Handler: func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
				select {
				case receivedTasks <- assignment:
					return workflow.Success(handlerResult), nil
				case <-ctx.Done():
					return workflow.HandlerResult{}, ctx.Err()
				}
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerDone := make(chan error, 1)
	go func() { workerDone <- worker.Run(ctx) }()
	return workerDone
}

func submitIntegrationTask(t *testing.T, ctx context.Context, endpoint, apiKey, taskType string) integrationTask {
	t.Helper()
	submissionBody := []byte(fmt.Sprintf(`{"definition":{"name":%q,"version":1},"input":{"numbers":[1,2,3]}}`, taskType))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/tasks", bytes.NewReader(submissionBody))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", taskType)
	request.Header.Set("Authorization", "Bearer "+apiKey)
	var acceptedTask integrationTask
	integrationHTTP(t, request, http.StatusAccepted, &acceptedTask)
	return acceptedTask
}

func workerHTTP(t *testing.T, ctx context.Context, endpoint, apiKey, method, path string, requestPayload any, expectedStatus int, responseTarget any) {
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
	if apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+apiKey)
	}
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
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	verifyProtocolResponse(t, request, response.StatusCode, raw)
	if responseTarget != nil {
		if err := json.Unmarshal(raw, responseTarget); err != nil {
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
	err = channel.PublishWithContext(ctx, "", workerwire.ReadyQueue(notification.TenantID, notification.DefinitionVersionID), true, false, amqp.Publishing{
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

func removeOwnedQueues(t *testing.T, brokerURL, tenantID string, versionIDs ...string) {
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
	for _, versionID := range versionIDs {
		if _, err := channel.QueueDelete(workerwire.ReadyQueue(tenantID, versionID), false, false, false); err != nil {
			t.Errorf("remove owned queue for %s: %v", versionID, err)
			return
		}
	}
	if _, err := channel.QueueDelete(workerwire.QuarantineQueue(tenantID), false, false, false); err != nil {
		t.Error(err)
	}
	if err := channel.ExchangeDelete(workerwire.DeadLetterExchange(tenantID), false, false); err != nil {
		t.Error(err)
	}

}
