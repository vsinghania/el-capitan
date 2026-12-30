//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/el-capitan/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"
	"github.com/vsinghania/el-capitan/internal/config"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task"
	taskServiceFactory "github.com/vsinghania/el-capitan/internal/task/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestStandaloneTaskAdmissionAndTenantIsolation(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	actorA := newIntegrationActor(t, database, "admission-a")
	actorB := newIntegrationActor(t, database, "admission-b")
	registry := testDefinitionService(t, database)
	contract := integrationDefinition("example.validate")
	contract.InputSchema = []byte(`{"type":"object","required":["numbers"]}`)
	aVersion := registerIntegrationDefinition(t, registry, actorA.scope, contract)
	bVersion := registerIntegrationDefinition(t, registry, actorB.scope, integrationDefinition("private.only"))
	global := registerIntegrationDefinition(t, registry, tenant.TenantContext{TenantID: tenant.SystemID}, contract)

	server := registryTestServer(t, database)
	clientA := registryTestClient(t, server.URL, actorA.key)
	clientB := registryTestClient(t, server.URL, actorB.key)
	ctx := t.Context()
	request := elcapitan.SubmitTaskRequest{
		IdempotencyKey: "same-key", Definition: elcapitan.DefinitionReference{Name: contract.Name, Version: 1},
		Input:           json.RawMessage(`{"numbers":[1,2,3],"label":"example"}`),
		ExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{MaxAttempts: new(2), AttemptTimeoutMS: new(int64(10000))},
	}
	private, created, err := clientA.SubmitTask(ctx, request)
	if err != nil || !created || private.DefinitionVersionID != aVersion.ID || private.Status != "queued" ||
		private.ExecutionPolicy.MaxAttempts != 2 || private.ExecutionPolicy.AttemptTimeoutMS != 10000 ||
		private.ExecutionPolicy.RetryBaseMS != contract.Policy.RetryBase.Milliseconds() {
		t.Fatalf("private submission did not pin the contract or policy: %+v, %t, %v", private, created, err)
	}
	replay := request
	replay.Input = json.RawMessage(`{ "label": "example", "numbers": [1,2,3] }`)
	replay.Definition.Scope = elcapitan.TenantScope
	matching, created, err := clientA.SubmitTask(ctx, replay)
	if err != nil || created || matching.ID != private.ID {
		t.Fatalf("canonical replay: %+v, %t, %v", matching, created, err)
	}

	for _, test := range []struct {
		name   string
		mutate func(*elcapitan.SubmitTaskRequest)
		status int
		code   string
	}{
		{"changed explicit policy", func(r *elcapitan.SubmitTaskRequest) { r.ExecutionPolicy = nil }, 409, "idempotency_conflict"},
		{"changed scope", func(r *elcapitan.SubmitTaskRequest) { r.Definition.Scope = elcapitan.GlobalScope }, 409, "idempotency_conflict"},
		{"changed input", func(r *elcapitan.SubmitTaskRequest) {
			r.Input = json.RawMessage(`{"numbers":[1.0,2,3],"label":"example"}`)
		}, 409, "idempotency_conflict"},
		{"unknown version", func(r *elcapitan.SubmitTaskRequest) { r.IdempotencyKey = "unknown"; r.Definition.Version = 2 }, 404, "not_found"},
		{"inaccessible private version", func(r *elcapitan.SubmitTaskRequest) {
			r.IdempotencyKey = "inaccessible"
			r.Definition.Name = bVersion.Name
		}, 404, "not_found"},
		{"invalid input", func(r *elcapitan.SubmitTaskRequest) { r.IdempotencyKey = "invalid"; r.Input = json.RawMessage(`{}`) }, 422, "invalid_input"},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := request
			test.mutate(&changed)
			_, _, err := clientA.SubmitTask(t.Context(), changed)
			checkRegistryError(t, err, test.status, test.code)
		})
	}
	registryHTTP(t, server.URL, http.MethodPost, "/v1/tasks", actorA.key, "spoofed", `{"tenant_id":"other","definition":{"name":"example.validate","version":1},"input":{}}`, http.StatusBadRequest)

	request.Definition.Scope = elcapitan.GlobalScope
	other, created, err := clientB.SubmitTask(ctx, request)
	if err != nil || !created || other.ID == private.ID || other.DefinitionVersionID != global.ID {
		t.Fatalf("global or tenant-idempotency submission: %+v, %t, %v", other, created, err)
	}
	_, err = clientB.GetTask(ctx, private.ID)
	checkRegistryError(t, err, 404, "not_found")
	_, err = clientB.ListTaskAttempts(ctx, private.ID, elcapitan.ListTaskAttemptsOptions{})
	checkRegistryError(t, err, 404, "not_found")
	own, err := clientB.ListTasks(ctx, elcapitan.ListTasksOptions{})
	if err != nil || len(own.Items) != 1 || own.Items[0].ID != other.ID {
		t.Fatalf("tenant task list: %+v, %v", own, err)
	}

	for _, path := range []string{workerwire.RegisterPath, workerwire.ClaimPath, workerwire.HeartbeatPath, workerwire.CompletePath, "/v1/tasks"} {
		workerHTTP(t, ctx, server.URL, "", http.MethodPost, path, map[string]string{}, http.StatusUnauthorized, nil)
	}
	workerHTTP(t, ctx, server.URL, actorA.key, http.MethodPost, workerwire.RegisterPath, workerwire.Registration{
		WorkerID: "shared-worker-id", Capabilities: []workerwire.DefinitionReference{{Name: bVersion.Name, Version: 1}},
	}, http.StatusNotFound, nil)

	var dispatchID string
	if err := database.ORM().Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", private.ID).Scan(&dispatchID).Error; err != nil {
		t.Fatal(err)
	}
	claim := workerwire.Claim{WorkerID: "shared-worker-id", RequestID: "claim", TaskID: private.ID, DispatchID: dispatchID, DefinitionVersionID: private.DefinitionVersionID}
	workerHTTP(t, ctx, server.URL, actorB.key, http.MethodPost, workerwire.ClaimPath, claim, http.StatusNoContent, nil)
	var assignment workerwire.Assignment
	workerHTTP(t, ctx, server.URL, actorA.key, http.MethodPost, workerwire.ClaimPath, claim, http.StatusOK, &assignment)
	heartbeat := workerwire.Heartbeat{WorkerID: claim.WorkerID, TaskID: private.ID, AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken}
	completion := workerwire.Completion{WorkerID: claim.WorkerID, TaskID: private.ID, AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken, Result: json.RawMessage(`{"sum":6}`)}
	workerHTTP(t, ctx, server.URL, actorB.key, http.MethodPost, workerwire.HeartbeatPath, heartbeat, http.StatusConflict, nil)
	workerHTTP(t, ctx, server.URL, actorB.key, http.MethodPost, workerwire.CompletePath, completion, http.StatusConflict, nil)
	workerHTTP(t, ctx, server.URL, actorA.key, http.MethodPost, workerwire.HeartbeatPath, heartbeat, http.StatusOK, nil)

	for _, mutation := range []struct {
		sql  string
		args []any
	}{
		{"UPDATE tasks SET definition_owner_id = ?, definition_version_id = ? WHERE id = ?", []any{actorB.scope.TenantID, bVersion.ID, private.ID}},
		{"UPDATE tasks SET definition_version_id = ? WHERE id = ?", []any{bVersion.ID, private.ID}},
		{"UPDATE tasks SET tenant_id = 'system', definition_owner_id = 'system', definition_version_id = ? WHERE id = ?", []any{global.ID, private.ID}},
		{"UPDATE outbox SET tenant_id = ? WHERE id = ?", []any{actorB.scope.TenantID, dispatchID}},
		{"UPDATE outbox SET definition_version_id = ? WHERE id = ?", []any{global.ID, dispatchID}},
		{"UPDATE attempts SET tenant_id = ? WHERE id = ?", []any{actorB.scope.TenantID, assignment.AttemptID}},
		{"UPDATE tasks SET current_dispatch_id = ? WHERE id = ?", []any{dispatchID, other.ID}},
	} {
		var violation *pgconn.PgError
		err := database.ORM().Exec(mutation.sql, mutation.args...).Error
		if !errors.As(err, &violation) || (violation.Code != "23503" && violation.Code != "23514") {
			t.Fatalf("ownership constraint did not reject %s: %v", mutation.sql, err)
		}
	}

	keyService, err := authenticationServiceFactory.NewPostgresService(database)
	if err != nil {
		t.Fatal(err)
	}
	principal, err := keyService.AuthenticateTenant(ctx, actorA.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyService.RevokeTenantKey(ctx, principal.TenantID, principal.APIKeyID); err != nil {
		t.Fatal(err)
	}
	workerHTTP(t, ctx, server.URL, actorA.key, http.MethodPost, workerwire.HeartbeatPath, heartbeat, http.StatusUnauthorized, nil)
	workerHTTP(t, ctx, server.URL, actorA.key, http.MethodPost, workerwire.CompletePath, completion, http.StatusUnauthorized, nil)
	workerHTTP(t, ctx, server.URL, actorA.key, http.MethodPost, workerwire.ClaimPath, claim, http.StatusUnauthorized, nil)
}

func TestStandaloneAdmissionAtomicIdempotencyAndPolicyReplay(t *testing.T) {
	database, dbOptions := postgrestest.New(t, true)
	scope := tenant.TenantContext{TenantID: tenant.MigrationID}
	registry := testDefinitionService(t, database)
	contract := registerIntegrationDefinition(t, registry, scope, integrationDefinition("atomic.input"))
	limits := taskpolicy.DefaultPolicyLimits()
	submitter, err := taskServiceFactory.NewPostgresService(database, registry, nil, limits)
	if err != nil {
		t.Fatal(err)
	}
	req := task.SubmitRequest{
		Key: "concurrent", Definition: taskdefinition.VersionReference{Name: contract.Name, Version: contract.Version},
		Input: []byte(`{}`), Policy: taskpolicy.Overrides{MaxAttempts: new(2)},
	}
	var callers sync.WaitGroup
	var acceptedCount atomic.Int32
	start := make(chan struct{})
	ids := make(chan string, 16)
	for range cap(ids) {
		callers.Go(func() {
			<-start
			accepted, created, err := submitter.Submit(t.Context(), scope, req)
			if err != nil {
				t.Error(err)
				return
			}
			if created {
				acceptedCount.Add(1)
			}
			ids <- accepted.ID
		})
	}
	close(start)
	callers.Wait()
	close(ids)
	id := <-ids
	for received := range ids {
		if received != id {
			t.Fatal("same key created multiple task identities")
		}
	}
	if id == "" || acceptedCount.Load() != 1 {
		t.Fatalf("unexpected creation count %d", acceptedCount.Load())
	}

	conflicting := req
	conflicting.Key = "conflicting"
	start = make(chan struct{})
	outcomes := make(chan error, 2)
	for _, input := range []string{`{"a":1}`, `{"a":2}`} {
		callers.Go(func() {
			<-start
			changed := conflicting
			changed.Input = []byte(input)
			_, _, err := submitter.Submit(t.Context(), scope, changed)
			outcomes <- err
		})
	}
	close(start)
	callers.Wait()
	first, second := <-outcomes, <-outcomes
	if !((first == nil && errors.Is(second, task.ErrConflict)) || (second == nil && errors.Is(first, task.ErrConflict))) {
		t.Fatalf("concurrent conflicts did not resolve to one winner: %v, %v", first, second)
	}

	if err := database.ORM().Exec(`ALTER TABLE outbox ADD CHECK (task_id = 'cannot-create-another-outbox') NOT VALID`).Error; err != nil {
		t.Fatal(err)
	}
	rejected := req
	rejected.Key = "outbox-failure"
	if _, _, err := submitter.Submit(t.Context(), scope, rejected); err == nil {
		t.Fatal("outbox fault did not reject acceptance")
	}
	for _, table := range []string{"tasks", "outbox"} {
		var count int64
		if err := database.ORM().Table(table).Count(&count).Error; err != nil || count != 2 {
			t.Fatalf("%s has %d rows after failed transaction: %v", table, count, err)
		}
	}
	if err := database.ORM().Exec(`
		DO $$ BEGIN
			BEGIN
				UPDATE tasks SET current_dispatch_id = 'missing-dispatch' WHERE submission_key = 'concurrent';
				SET CONSTRAINTS ALL IMMEDIATE;
				RAISE EXCEPTION 'missing dispatch unexpectedly accepted';
			EXCEPTION WHEN foreign_key_violation THEN
				NULL;
			END;
		END $$;
	`).Error; err != nil {
		t.Fatal(err)
	}

	readOptions := serverOptions{
		Runtime:      config.Server{RequestTimeout: time.Second, Lifecycle: execution.DefaultLifecycleOptions(), Schedules: schedule.DefaultServiceOptions()},
		PolicyLimits: limits, DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
	}
	readOptions.PolicyLimits.MaxAttempts = 1
	readOptions.DefinitionPolicyDefaults.MaxAttempts = 1
	reopened, err := openReadyDatabase(t.Context(), dbOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	credentials, err := authenticationServiceFactory.NewPostgresService(reopened)
	if err != nil {
		t.Fatal(err)
	}
	key, err := credentials.CreateTenantKey(t.Context(), scope.TenantID, authentication.CreateKeyRequest{Name: "policy-replay"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := buildHandler(reopened, readOptions, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	client := registryTestClient(t, server.URL, key.Token)
	publicRequest := elcapitan.SubmitTaskRequest{
		IdempotencyKey: req.Key, Definition: elcapitan.DefinitionReference{Name: req.Definition.Name, Version: req.Definition.Version},
		Input: req.Input, ExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{MaxAttempts: new(2)},
	}
	replayed, created, err := client.SubmitTask(t.Context(), publicRequest)
	if err != nil || created || replayed.ID != id || replayed.ExecutionPolicy.MaxAttempts != 2 {
		t.Fatalf("configuration change hid accepted task: %+v, %t, %v", replayed, created, err)
	}
	publicRequest.IdempotencyKey = "after-limit-change"
	_, _, err = client.SubmitTask(t.Context(), publicRequest)
	checkRegistryError(t, err, 422, "invalid_policy")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	page, err := client.ListTasks(ctx, elcapitan.ListTasksOptions{Limit: 1})
	if err != nil || len(page.Items) != 1 || page.NextAfterID != page.Items[0].ID {
		t.Fatalf("first task page: %+v, %v", page, err)
	}
	next, err := client.ListTasks(ctx, elcapitan.ListTasksOptions{Limit: 1, AfterID: page.NextAfterID})
	if err != nil || len(next.Items) != 1 || next.Items[0].ID <= page.Items[0].ID || next.NextAfterID != "" {
		t.Fatalf("next task page: %+v, %v", next, err)
	}
}
