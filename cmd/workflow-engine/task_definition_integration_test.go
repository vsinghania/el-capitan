//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine"
	"github.com/vsinghania/workflow-engine/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/workflow-engine/internal/authentication/factory"
	"github.com/vsinghania/workflow-engine/internal/config"
	dispatchPublisherFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

func TestTaskDefinitionAPIAndSDKDuringDependencyOutages(t *testing.T) {
	admin, databaseOptions := postgrestest.New(t, true)
	legacy := integrationDefinition(integrationTaskType())
	catalog, err := taskServiceFactory.NewPostgresService(admin, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.RegisterCatalog(t.Context(), []task.Definition{legacy}); err != nil {
		t.Fatal(err)
	}

	databaseProxy := newTCPPartition(t, databaseOptions.URL, "5432")
	databaseOptions.URL = databaseProxy.url
	database, err := postgres.Open(t.Context(), databaseOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	// Refuse every AMQP connection, including the publisher's first attempt.
	brokerProxy := newTCPPartition(t, "amqp://127.0.0.1:5672/", "5672")
	brokerProxy.setOnline(false)
	publisher, err := dispatchPublisherFactory.NewRabbitMQPublisher(database, brokerProxy.url)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	publisherDone := make(chan struct{})
	go func() {
		defer close(publisherDone)
		publisher.Run(ctx)
	}()
	defer func() {
		cancel()
		awaitCleanupSignal(t, publisherDone)
	}()
	options := serverOptions{
		Runtime:                  config.Server{LegacyExecution: true, RequestTimeout: 2 * time.Second, Lifecycle: execution.DefaultLifecycleOptions()},
		Definitions:              []task.Definition{legacy},
		PolicyLimits:             task.DefaultPolicyLimits(),
		DefinitionPolicyDefaults: task.DefaultPolicy(),
	}
	handler, err := buildHandler(database, publisher, options, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	credentials, err := authenticationServiceFactory.NewPostgresService(admin)
	if err != nil {
		t.Fatal(err)
	}
	key, err := credentials.CreateTenantKey(t.Context(), tenant.MigrationID, authentication.CreateKeyRequest{Name: "registry integration"})
	if err != nil {
		t.Fatal(err)
	}
	operator, err := credentials.CreateOperatorKey(t.Context(), authentication.CreateKeyRequest{Name: "registry outage operator"})
	if err != nil {
		t.Fatal(err)
	}
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: server.URL, APIKey: key.Token})
	if err != nil {
		t.Fatal(err)
	}

	body, _ := registryHTTP(t, server.URL, http.MethodGet, "/readyz", "", "", "", http.StatusServiceUnavailable)
	if !strings.Contains(body, "not_ready") {
		t.Fatalf("unexpected readiness response: %s", body)
	}

	empty, err := client.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{})
	if err != nil || empty.Items == nil || len(empty.Items) != 0 {
		t.Fatalf("registry should start empty with a registered legacy catalog: %+v, %v", empty, err)
	}
	firstRequest := workflow.RegisterTaskDefinitionRequest{
		IdempotencyKey: "parse-first", Name: "repository.parse",
		InputSchema: json.RawMessage(`{"const":9223372036854775807}`), OutputSchema: json.RawMessage("true"),
	}
	first, created, err := client.RegisterTaskDefinition(t.Context(), firstRequest)
	if err != nil || !created || first.Version != 1 || first.DefaultExecutionPolicy.MaxAttempts != 3 {
		t.Fatalf("cannot register during broker outage: %+v, %t, %v", first, created, err)
	}
	replayed, created, err := client.RegisterTaskDefinition(t.Context(), firstRequest)
	if err != nil || created || !reflect.DeepEqual(replayed, first) {
		t.Fatalf("registration did not replay: %+v, %t, %v", replayed, created, err)
	}
	changed := firstRequest
	changed.OutputSchema = json.RawMessage("false")
	_, _, err = client.RegisterTaskDefinition(t.Context(), changed)
	checkRegistryError(t, err, http.StatusConflict, "idempotency_conflict")

	changed.IdempotencyKey = "parse-second"
	second, created, err := client.RegisterTaskDefinition(t.Context(), changed)
	if err != nil || !created || second.Version != 2 || second.TaskDefinitionID != first.TaskDefinitionID {
		t.Fatalf("second version: %+v, %t, %v", second, created, err)
	}
	const cloneName = "repository.clone"
	_, headers := registryHTTP(t, server.URL, http.MethodPost, "/v1/task-definitions", key.Token, "clone-first",
		`{"name":"repository.clone","input_schema":true,"output_schema":true}`, http.StatusCreated)
	if headers.Get("Location") != "/v1/task-definitions/repository.clone/versions/1" {
		t.Fatalf("unexpected exact-version location: %q", headers.Get("Location"))
	}

	names, err := client.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{Limit: 1})
	if err != nil || len(names.Items) != 1 || names.Items[0].Name != cloneName || names.NextAfterName != cloneName {
		t.Fatalf("wrong first definition page: %+v, %v", names, err)
	}
	names, err = client.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{Limit: 1, AfterName: names.NextAfterName})
	if err != nil || len(names.Items) != 1 || names.Items[0].LatestVersion != 2 || names.Items[0].ID != first.TaskDefinitionID || names.NextAfterName != "" {
		t.Fatalf("wrong second definition page: %+v, %v", names, err)
	}
	versions, err := client.ListTaskDefinitionVersions(t.Context(), first.Name, workflow.ListTaskDefinitionVersionsOptions{Limit: 1})
	if err != nil || len(versions.Items) != 1 || versions.Items[0] != first || versions.NextAfterVersion != 1 {
		t.Fatalf("wrong first version page: %+v, %v", versions, err)
	}
	versions, err = client.ListTaskDefinitionVersions(t.Context(), first.Name, workflow.ListTaskDefinitionVersionsOptions{Limit: 1, AfterVersion: versions.NextAfterVersion})
	if err != nil || len(versions.Items) != 1 || versions.Items[0] != second || versions.NextAfterVersion != 0 {
		t.Fatalf("wrong version continuation: %+v, %v", versions, err)
	}

	exact, err := client.GetTaskDefinitionVersion(t.Context(), first.Name, 1, workflow.GetTaskDefinitionVersionOptions{})
	if err != nil || exact.TaskDefinitionVersionSummary != first ||
		string(exact.InputSchema) != string(firstRequest.InputSchema) || string(exact.OutputSchema) != "true" {
		t.Fatalf("cannot retrieve the original version during broker outage: %+v, %v", exact, err)
	}
	_, err = client.GetTaskDefinitionVersion(t.Context(), first.Name, 3, workflow.GetTaskDefinitionVersionOptions{})
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	_, err = client.ListTaskDefinitionVersions(t.Context(), "missing", workflow.ListTaskDefinitionVersionsOptions{})
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	_, err = client.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{Limit: 101})
	checkRegistryError(t, err, http.StatusBadRequest, "invalid_input")

	invalid := firstRequest
	invalid.IdempotencyKey = "invalid"
	invalid.InputSchema = json.RawMessage(`{"$ref":"https://example.invalid/schema"}`)
	_, _, err = client.RegisterTaskDefinition(t.Context(), invalid)
	checkRegistryError(t, err, http.StatusBadRequest, "invalid_schema")
	invalid.InputSchema = firstRequest.InputSchema
	invalid.DefaultExecutionPolicy = &workflow.TaskDefinitionPolicyOverrides{RetryCapMS: new(int64(999))}
	_, _, err = client.RegisterTaskDefinition(t.Context(), invalid)
	checkRegistryError(t, err, http.StatusBadRequest, "invalid_policy")

	body, _ = registryHTTP(t, server.URL, http.MethodGet, "/metrics", "", "", "", http.StatusOK)
	for _, signal := range []string{
		`workflow_task_definition_registrations_total{outcome="created"} 3`,
		`workflow_task_definition_registrations_total{outcome="replayed"} 1`,
		`workflow_task_definition_registrations_total{outcome="idempotency_conflict"} 1`,
		`workflow_task_definition_registrations_total{outcome="invalid_schema"} 1`,
		`workflow_task_definition_registrations_total{outcome="invalid_policy"} 1`,
		`workflow_http_duration_seconds_count{route="GET /v1/task-definitions/{name}/versions/{version}"}`,
	} {
		if !strings.Contains(body, signal) {
			t.Errorf("missing registry metric %s", signal)
		}
	}

	databaseProxy.setOnline(false)
	registryHTTP(t, server.URL, http.MethodGet, "/v1/admin/tenants", operator.Token, "", "", http.StatusServiceUnavailable)
	_, err = client.GetTaskDefinitionVersion(t.Context(), first.Name, 1, workflow.GetTaskDefinitionVersionOptions{})
	checkRegistryError(t, err, http.StatusServiceUnavailable, "temporarily_unavailable")
	_, _, err = client.RegisterTaskDefinition(t.Context(), firstRequest)
	checkRegistryError(t, err, http.StatusServiceUnavailable, "temporarily_unavailable")

	databaseProxy.setOnline(true)
	registryHTTP(t, server.URL, http.MethodGet, "/v1/admin/tenants", operator.Token, "", "", http.StatusOK)
	replayed, created, err = client.RegisterTaskDefinition(t.Context(), firstRequest)
	if err != nil || created || !reflect.DeepEqual(replayed, first) {
		t.Fatalf("registration did not recover after PostgreSQL returned: %+v, %t, %v", replayed, created, err)
	}
}

func registryHTTP(t *testing.T, endpoint, method, path, token, key, body string, status int) (string, http.Header) {
	t.Helper()
	return registryHTTPWithClient(t, http.DefaultClient, endpoint, method, path, token, key, body, status)
}

func registryHTTPWithClient(t *testing.T, client *http.Client, endpoint, method, path, token, key, body string, status int) (string, http.Header) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, endpoint+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != status {
		t.Fatalf("%s %s: got HTTP %d, want %d: %v", method, path, response.StatusCode, status, err)
	}
	return string(raw), response.Header
}

func checkRegistryError(t *testing.T, err error, status int, code string) {
	t.Helper()
	var apiError *workflow.APIError
	if !errors.As(err, &apiError) || apiError.StatusCode != status || apiError.Code != code {
		t.Fatalf("wanted HTTP %d (%s), got %v", status, code, err)
	}
}
