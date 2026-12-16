//go:build integration && reliability

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/workflow-engine/internal/authentication/factory"
	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestReliabilityRevokedCredentialsRejectLiveCheckpointAndSuspension(t *testing.T) {
	binary := buildReliabilityEngine(t)
	for _, path := range []string{workerwire.CheckpointPath, workerwire.SuspendPath} {
		t.Run(path, func(t *testing.T) {
			verifyRevokedInteraction(t, binary, path, false)
		})
	}
	t.Run("checkpoint during shutdown drain", func(t *testing.T) {
		verifyRevokedInteraction(t, binary, workerwire.CheckpointPath, true)
	})
}

func verifyRevokedInteraction(t *testing.T, binary, path string, draining bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	definition := integrationtest.DefaultContract(integrationtest.TaskName())
	definition.Policy.RetryBase, definition.Policy.RetryCap = 25*time.Millisecond, 25*time.Millisecond
	fixture := newReliabilityFixtureForContract(t, os.Getenv("TEST_BROKER_URL"), definition)
	engine := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL,
		"EXECUTION_LEASE=1500ms", "EXECUTION_HEARTBEAT_INTERVAL=250ms",
		"EXECUTION_RECOVERY_INTERVAL=25ms", "EXECUTION_RETRY_INTERVAL=25ms")
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	credentials, err := authenticationServiceFactory.NewPostgresService(fixture.database)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := credentials.CreateTenantKey(ctx, fixture.actor.Scope.TenantID, authentication.CreateKeyRequest{Name: "interaction-worker"})
	if err != nil {
		t.Fatal(err)
	}
	target, err := url.Parse(engine.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	var rejected atomic.Int32
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.URL.Path == path && response.StatusCode == http.StatusUnauthorized {
			rejected.Add(1)
		}
		return nil
	}
	// The injected heartbeat delay lets the operation itself observe
	// rejection first. The request context releases any withheld heartbeat
	// when the SDK shuts down or its request deadline expires.
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == workerwire.HeartbeatPath {
			<-request.Context().Done()
			return
		}
		proxy.ServeHTTP(writer, request)
	}))
	t.Cleanup(server.Close)

	assignment := make(chan workflow.Task, 1)
	proceed := make(chan struct{})
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: server.URL, APIKey: issued.Token, BrokerURL: fixture.brokerURL, WorkerID: "interaction-worker",
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			{Name: fixture.taskName, Version: 1}: {Handler: func(ctx context.Context, item workflow.Task) (workflow.HandlerResult, error) {
				assignment <- item
				select {
				case <-ctx.Done():
					return workflow.HandlerResult{}, ctx.Err()
				case <-proceed:
				}
				if path == workerwire.CheckpointPath {
					return workflow.HandlerResult{}, item.Checkpoint(ctx, workflow.CheckpointRequest{State: json.RawMessage("null")})
				}
				return suspendReliabilityTask(ctx, item)
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	result := make(chan error, 1)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		result <- worker.Run(workerCtx)
	}()
	t.Cleanup(func() { stopWorker(); <-joined })

	submit := func(key string) workflow.TaskExecution {
		t.Helper()
		accepted, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
			IdempotencyKey: key, Definition: workflow.DefinitionReference{Name: fixture.taskName, Version: 1},
			Input: json.RawMessage(`{"numbers":[1,2,3]}`),
		})
		if err != nil || !created {
			t.Fatalf("submit task: created=%t, %v", created, err)
		}
		return accepted
	}
	accepted := submit("revoked-active-attempt")
	select {
	case received := <-assignment:
		if received.TaskID != accepted.ID {
			t.Fatal("worker did not claim the expected task")
		}
	case <-ctx.Done():
		t.Fatal("worker did not receive an assignment")
	}
	if draining {
		stopWorker()
	}
	if err := credentials.RevokeTenantKey(ctx, fixture.actor.Scope.TenantID, tenant.APIKeyID(issued.Metadata.ID)); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	select {
	case err := <-result:
		if !errors.Is(err, workflow.ErrWorkerAuthentication) || rejected.Load() != 1 {
			t.Fatalf("expected one definitive authentication rejection: count=%d, %v", rejected.Load(), err)
		}
	case <-ctx.Done():
		t.Fatal("revoked interaction worker did not exit")
	}

	fixture.startWorker(t, ctx, engine.endpoint, "authorized-replacement",
		func(context.Context, workflow.Task) (workflow.HandlerResult, error) { return compositeResult(6), nil })
	unrelated := submit("unaffected-after-key-revocation")
	healthy := awaitReliabilityTask(t, ctx, client, unrelated.ID, workflow.TaskStatusSucceeded)
	if healthy.AttemptCount != 1 || healthy.FailureCount != 0 {
		t.Fatalf("revoked worker affected the valid worker's task: %+v", healthy)
	}
	recovered := awaitReliabilityTask(t, ctx, client, accepted.ID, workflow.TaskStatusSucceeded)
	attempts, err := client.ListTaskAttempts(ctx, accepted.ID, workflow.ListTaskAttemptsOptions{})
	if err != nil {
		t.Fatal(err)
	}
	history := attempts.Items
	if recovered.AttemptCount != 2 || recovered.FailureCount != 1 || recovered.CheckpointRevision != 0 ||
		recovered.SuspensionCount != 0 || len(history) != 2 || history[0].Status != "lease_expired" || history[1].WorkerID != "authorized-replacement" {
		t.Fatalf("revoked interaction mutated app state or prevented recovery: %+v, %+v", recovered, history)
	}
}

func TestReliabilityTenantCannotReplayAnotherTenantsWorkerOperations(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	foreign := integrationtest.NewActor(t, fixture.database, "foreign-worker-operations")
	engine := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL)
	node := fixture.submit(t, ctx, engine.endpoint)
	ownerClient := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	foreignClient := integrationtest.Client(t, engine.endpoint, foreign.Key)

	registration := workerwire.Registration{
		WorkerID: "same-worker", Capabilities: []workerwire.DefinitionReference{{Name: fixture.taskName, Version: 1}},
	}
	integrationtest.Request(t, ctx, engine.endpoint, foreign.Key, http.MethodPost, workerwire.RegisterPath, registration, http.StatusNotFound, nil)
	integrationtest.Request(t, ctx, engine.endpoint, fixture.actor.Key, http.MethodPost, workerwire.RegisterPath, registration, http.StatusOK, nil)
	claim := workerwire.Claim{
		WorkerID: registration.WorkerID, TaskID: node.TaskID, RequestID: "same-request", DefinitionVersionID: fixture.versionID,
	}
	err := fixture.database.ORM().WithContext(ctx).Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", node.TaskID).Row().Scan(&claim.DispatchID)
	if err != nil {
		t.Fatal(err)
	}
	integrationtest.Request(t, ctx, engine.endpoint, foreign.Key, http.MethodPost, workerwire.ClaimPath, claim, http.StatusNoContent, nil)
	var assigned workerwire.Assignment
	integrationtest.Request(t, ctx, engine.endpoint, fixture.actor.Key, http.MethodPost, workerwire.ClaimPath, claim, http.StatusOK, &assigned)
	integrationtest.Request(t, ctx, engine.endpoint, foreign.Key, http.MethodPost, workerwire.ClaimPath, claim, http.StatusNoContent, nil)
	ownership := workerwire.Heartbeat{
		WorkerID: registration.WorkerID, TaskID: node.TaskID, AttemptID: assigned.AttemptID, FencingToken: assigned.FencingToken,
	}
	checkpoint := workerwire.Checkpoint{Heartbeat: ownership, OperationID: "checkpoint", ExpectedRevision: new(int64), State: json.RawMessage("null")}
	suspend := workerwire.Suspension{
		Heartbeat: ownership, OperationID: "suspend", ExpectedRevision: new(int64),
		Checkpoint: json.RawMessage(reliabilityCheckpoint), Request: json.RawMessage("null"),
	}
	for _, operation := range []struct {
		path string
		body any
	}{
		{workerwire.HeartbeatPath, ownership},
		{workerwire.CheckpointPath, checkpoint},
		{workerwire.SuspendPath, suspend},
		{workerwire.CompletePath, workerwire.Completion{
			WorkerID: ownership.WorkerID, TaskID: ownership.TaskID, AttemptID: ownership.AttemptID,
			FencingToken: ownership.FencingToken, Result: json.RawMessage(`{"sum":6}`),
		}},
	} {
		integrationtest.Request(t, ctx, engine.endpoint, foreign.Key, http.MethodPost, operation.path, operation.body, http.StatusConflict, nil)
	}
	_, err = foreignClient.ListTaskAttempts(ctx, node.TaskID, workflow.ListTaskAttemptsOptions{})
	integrationtest.CheckAPIError(t, err, http.StatusNotFound, "not_found")

	var suspension workerwire.SuspensionResult
	integrationtest.Request(t, ctx, engine.endpoint, fixture.actor.Key, http.MethodPost, workerwire.SuspendPath, suspend, http.StatusOK, &suspension)
	_, err = foreignClient.GetTaskSuspension(ctx, node.TaskID, suspension.SuspensionID)
	integrationtest.CheckAPIError(t, err, http.StatusNotFound, "not_found")
	_, err = foreignClient.ResumeTask(ctx, node.TaskID, suspension.SuspensionID, reliabilityResumeRequest())
	integrationtest.CheckAPIError(t, err, http.StatusNotFound, "not_found")
	_, err = foreignClient.TerminateTaskSuspension(ctx, node.TaskID, suspension.SuspensionID,
		workflow.TerminateTaskSuspensionRequest{IdempotencyKey: "foreign-terminate", Reason: "test"})
	integrationtest.CheckAPIError(t, err, http.StatusNotFound, "not_found")
	fixture.requireSuspended(t, ctx, ownerClient, node.TaskID, suspension.SuspensionID)
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}
