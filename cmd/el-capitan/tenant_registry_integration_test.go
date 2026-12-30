//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/sdk/go"
	"github.com/vsinghania/el-capitan/sdk/go/stdlib"
)

func TestTenantIsolationAndGlobalDiscovery(t *testing.T) {
	useManagementServer(t)
	database, options := postgrestest.New(t, true)
	server := registryTestServer(t, database)
	operator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "bootstrap")
	left := createTestTenant(t, server.URL, operator.APIKey, "left")
	right := createTestTenant(t, server.URL, operator.APIKey, "right")
	if left.ID == right.ID {
		t.Fatal("tenant identities collided")
	}
	leftKey := issueTestTenantKey(t, server.URL, operator.APIKey, left.ID)
	rightKey := issueTestTenantKey(t, server.URL, operator.APIKey, right.ID)
	leftClient := registryTestClient(t, server.URL, leftKey.APIKey)
	rightClient := registryTestClient(t, server.URL, rightKey.APIKey)

	const definitions = "/v1/task-definitions"
	const global = "/v1/admin/task-definitions"
	const tenantPath = "/v1/admin/tenants"
	for _, auth := range []string{"", "wrong format", operator.APIKey, leftKey.APIKey + "X"} {
		body, header := registryHTTP(t, server.URL, http.MethodGet, definitions, auth, "", "", http.StatusUnauthorized)
		if header.Get("WWW-Authenticate") != "Bearer" || !strings.Contains(body, "unauthorized") {
			t.Fatal("invalid credentials did not receive the generic bearer challenge")
		}
	}
	wrongSecret := leftKey.APIKey[:strings.IndexByte(leftKey.APIKey, '.')+1] + strings.Repeat("A", 43)
	registryHTTP(t, server.URL, http.MethodGet, definitions, wrongSecret, "", "", http.StatusUnauthorized)
	registryHTTP(t, server.URL, http.MethodGet, tenantPath, leftKey.APIKey, "", "", http.StatusUnauthorized)
	registryHTTP(t, server.URL, http.MethodPost, global, leftKey.APIKey, "shared", `{"name":"shared.parse","input_schema":true,"output_schema":true}`, http.StatusUnauthorized)
	registryHTTP(t, server.URL, http.MethodPost, tenantPath, operator.APIKey, "reserved", `{"name":"system"}`, http.StatusBadRequest)
	registryHTTP(t, server.URL, http.MethodPost, tenantPath+"/system/api-keys", operator.APIKey, "", `{"name":"reserved"}`, http.StatusBadRequest)
	registryHTTP(t, server.URL, http.MethodGet, "/v1/admin/operator-keys", operator.APIKey, "", "", http.StatusNotFound)

	request := workflow.RegisterTaskDefinitionRequest{
		IdempotencyKey: "shared", Name: "shared.parse", InputSchema: json.RawMessage("true"), OutputSchema: json.RawMessage("true"),
	}
	type result struct {
		version workflow.TaskDefinitionVersionSummary
		created bool
		err     error
	}
	registered := make([]result, 2)
	var workers sync.WaitGroup
	for index, client := range []*workflow.Client{leftClient, rightClient} {
		workers.Go(func() {
			version, created, err := client.RegisterTaskDefinition(t.Context(), request)
			registered[index] = result{version: version, created: created, err: err}
		})
	}
	workers.Wait()
	for _, entry := range registered {
		if entry.err != nil || !entry.created || entry.version.Version != 1 || entry.version.Scope != workflow.TenantScope {
			t.Fatalf("independent tenant registration failed: %+v", entry)
		}
	}
	if registered[0].version.ID == registered[1].version.ID ||
		registered[0].version.TaskDefinitionID == registered[1].version.TaskDefinitionID ||
		registered[0].version.ContentHash != registered[1].version.ContentHash {
		t.Fatal("tenant registrations did not own independent identities for identical content")
	}

	own := request
	own.IdempotencyKey, own.Name = "only-left", "private.left"
	if _, created, err := leftClient.RegisterTaskDefinition(t.Context(), own); err != nil || !created {
		t.Fatalf("register private contract: %t, %v", created, err)
	}
	_, err := rightClient.GetTaskDefinitionVersion(t.Context(), own.Name, 1, workflow.GetTaskDefinitionVersionOptions{})
	checkRegistryError(t, err, http.StatusNotFound, "not_found")
	rightPage, err := rightClient.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{})
	if err != nil || len(rightPage.Items) != 1 || rightPage.Items[0].ID != registered[1].version.TaskDefinitionID {
		t.Fatalf("unexpected authenticated discovery: %+v, %v", rightPage, err)
	}
	replay, created, err := rightClient.RegisterTaskDefinition(t.Context(), request)
	if err != nil || created || replay != registered[1].version {
		t.Fatalf("replay crossed tenant ownership: %+v, %t, %v", replay, created, err)
	}

	attempt := httptest.NewRequest(http.MethodGet, definitions, nil)
	attempt.Header.Set("Authorization", "Bearer "+rightKey.APIKey)
	attempt.Header.Set("X-Tenant-ID", string(left.ID))
	outcome := httptest.NewRecorder()
	server.Config.Handler.ServeHTTP(outcome, attempt)
	if outcome.Code != http.StatusOK || strings.Contains(outcome.Body.String(), own.Name) {
		t.Fatal("caller-supplied header changed tenant ownership")
	}
	registryHTTP(t, server.URL, http.MethodGet, definitions+"?tenant_id="+string(left.ID), rightKey.APIKey, "", "", http.StatusBadRequest)
	registryHTTP(t, server.URL, http.MethodPost, definitions+"?scope=global", rightKey.APIKey, "global", `{"name":"global.parse","input_schema":true,"output_schema":true}`, http.StatusBadRequest)

	globalBody := `{"name":"shared.parse","input_schema":false,"output_schema":true}`
	body, header := registryHTTP(t, server.URL, http.MethodPost, global, operator.APIKey, "shared", globalBody, http.StatusCreated)
	if !strings.Contains(body, `"scope":"global"`) || header.Get("Location") != global+"/shared.parse/versions/1" {
		t.Fatal("global registration returned the wrong scope or location")
	}
	registryHTTP(t, server.URL, http.MethodPost, global, operator.APIKey, "another-global", `{"name":"a.global","input_schema":true,"output_schema":true}`, http.StatusCreated)
	registryHTTP(t, server.URL, http.MethodGet, global+"/shared.parse/versions/1", operator.APIKey, "", "", http.StatusOK)
	for _, client := range []*workflow.Client{leftClient, rightClient} {
		first, err := client.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{Limit: 1, Scope: workflow.GlobalScope})
		if err != nil || len(first.Items) != 1 || first.Items[0].Name != "a.global" || first.NextAfterName != "a.global" {
			t.Fatalf("first global page: %+v, %v", first, err)
		}
		second, err := client.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{Limit: 1, Scope: workflow.GlobalScope, AfterName: first.NextAfterName})
		if err != nil || len(second.Items) != 1 || second.Items[0].Name != request.Name || second.Items[0].Scope != workflow.GlobalScope {
			t.Fatalf("next global page: %+v, %v", second, err)
		}
		private, err := client.GetTaskDefinitionVersion(t.Context(), request.Name, 1, workflow.GetTaskDefinitionVersionOptions{})
		if err != nil || private.Scope != workflow.TenantScope || string(private.InputSchema) != "true" {
			t.Fatalf("default scope did not select the private definition: %+v, %v", private, err)
		}
		exact, err := client.GetTaskDefinitionVersion(t.Context(), request.Name, 1, workflow.GetTaskDefinitionVersionOptions{Scope: workflow.GlobalScope})
		if err != nil || exact.Scope != workflow.GlobalScope || string(exact.InputSchema) != "false" || exact.ID == private.ID {
			t.Fatalf("explicit scope did not select the global definition: %+v, %v", exact, err)
		}
	}

	resultSQL := database.ORM().WithContext(t.Context()).Exec(
		"UPDATE task_definition_versions SET task_definition_id = ? WHERE id = ?", registered[1].version.TaskDefinitionID, registered[0].version.ID,
	)
	if resultSQL.Error == nil {
		t.Fatal("composite foreign key allowed a cross-tenant version")
	}
}

func TestCredentialLifecycleAcrossEngineInstances(t *testing.T) {
	useManagementServer(t)
	database, options := postgrestest.New(t, true)
	secondDatabase, err := postgres.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer secondDatabase.Close()
	first := registryTestServer(t, database)
	second := registryTestServer(t, secondDatabase)
	operator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "cli-admin")
	left := runRegistryCLI[cliCreatedTenant](t, options, "tenant", "create", "--name", "cli-tenant", "--idempotency-key", "cli-tenant").Tenant
	right := createTestTenant(t, first.URL, operator.APIKey, "http-tenant")
	ownerPath := "/v1/admin/tenants/" + string(left.ID)
	httpResponse, _ := registryHTTP(t, first.URL, http.MethodGet, ownerPath, operator.APIKey, "", "", http.StatusOK)
	if !strings.Contains(httpResponse, string(left.ID)) {
		t.Fatal("HTTP tenant lookup did not return the CLI tenant")
	}
	got := runRegistryCLI[cliTenant](t, options, "tenant", "get", "--tenant-id", string(right.ID))
	if got.ID != right.ID {
		t.Fatal("CLI tenant lookup did not return the HTTP tenant")
	}
	runRegistryCLI[cliPage[cliTenant]](t, options, "tenant", "list", "--limit", "1")
	registryHTTP(t, first.URL, http.MethodGet, "/v1/admin/tenants?limit=1", operator.APIKey, "", "", http.StatusOK)

	issued := issueTestTenantKey(t, first.URL, operator.APIKey, left.ID)
	secondKey := runRegistryCLI[cliIssuedKey](t, options, "api-key", "create", "--tenant-id", string(left.ID), "--name", "cli-key")
	scopeClient := registryTestClient(t, second.URL, issued.APIKey)
	if _, err := scopeClient.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{}); err != nil {
		t.Fatal("valid tenant credential was rejected")
	}

	_, encoded, ok := strings.Cut(issued.APIKey, ".")
	secret, err := base64.RawURLEncoding.DecodeString(encoded)
	if !ok || err != nil || len(secret) != 32 {
		t.Fatal("issued secret does not encode 256 random bits")
	}
	expected := sha256.Sum256(secret)
	var stored []byte
	err = database.ORM().WithContext(t.Context()).Raw("SELECT secret_hash FROM api_keys WHERE id = ?", issued.ID).Row().Scan(&stored)
	if err != nil || !bytes.Equal(stored, expected[:]) {
		t.Fatal("tenant key did not store the SHA-256 digest")
	}
	_, operatorEncoded, _ := strings.Cut(operator.APIKey, ".")
	operatorSecret, err := base64.RawURLEncoding.DecodeString(operatorEncoded)
	if err != nil || len(operatorSecret) != 32 {
		t.Fatal("invalid operator secret encoding")
	}
	adminDigest := sha256.Sum256(operatorSecret)
	err = database.ORM().WithContext(t.Context()).Raw("SELECT secret_hash FROM operator_api_keys WHERE id = ?", operator.ID).Row().Scan(&stored)
	if err != nil || !bytes.Equal(stored, adminDigest[:]) {
		t.Fatal("operator key did not store the SHA-256 digest")
	}

	list, _ := registryHTTP(t, first.URL, http.MethodGet, ownerPath+"/api-keys?limit=1", operator.APIKey, "", "", http.StatusOK)
	if strings.Contains(list, issued.APIKey) || strings.Contains(list, "secret_hash") || strings.Contains(list, `"api_key":`) || !strings.Contains(list, "next_after") {
		t.Fatal("credential listing leaked a secret or missed pagination")
	}
	keyPage := runRegistryCLI[cliPage[cliKey]](t, options, "api-key", "list", "--tenant-id", string(left.ID))
	if len(keyPage.Items) != 3 {
		t.Fatal("CLI key list did not return the initial and both issued credentials")
	}
	operatorPage := runRegistryCLI[cliPage[cliKey]](t, options, "operator-key", "list")
	if len(operatorPage.Items) != 1 || operatorPage.Items[0].ID != operator.ID {
		t.Fatal("CLI operator credentials are not discoverable")
	}

	wrongPath := "/v1/admin/tenants/" + string(right.ID) + "/api-keys/" + issued.ID
	registryHTTP(t, first.URL, http.MethodDelete, wrongPath, operator.APIKey, "", "", http.StatusNotFound)
	if _, err := scopeClient.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{}); err != nil {
		t.Fatal("cross-tenant revocation disabled a valid key")
	}
	ownedPath := ownerPath + "/api-keys/" + issued.ID
	for range 2 {
		registryHTTP(t, first.URL, http.MethodDelete, ownedPath, operator.APIKey, "", "", http.StatusNoContent)
	}
	_, err = scopeClient.ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{})
	checkRegistryError(t, err, http.StatusUnauthorized, "unauthorized")

	runRegistryCLI[struct{}](t, options, "api-key", "revoke", "--key-id", secondKey.ID)
	_, err = registryTestClient(t, second.URL, secondKey.APIKey).ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{})
	checkRegistryError(t, err, http.StatusUnauthorized, "unauthorized")
	expiration := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	expiring := runRegistryCLI[cliIssuedKey](t, options, "api-key", "create", "--tenant-id", string(left.ID), "--name", "expiring", "--expires-at", expiration)
	if expiring.ExpiresAt == nil {
		t.Fatal("CLI did not honor the expiration")
	}
	if err := database.ORM().Exec("UPDATE api_keys SET expires_at = clock_timestamp() - interval '1 second' WHERE id = ?", expiring.ID).Error; err != nil {
		t.Fatal(err)
	}
	_, err = registryTestClient(t, second.URL, expiring.APIKey).ListTaskDefinitions(t.Context(), workflow.ListTaskDefinitionsOptions{})
	checkRegistryError(t, err, http.StatusUnauthorized, "unauthorized")
	tempOperator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "expiring", "--expires-at", expiration)
	if err := database.ORM().Exec("UPDATE operator_api_keys SET expires_at = clock_timestamp() - interval '1 second' WHERE id = ?", tempOperator.ID).Error; err != nil {
		t.Fatal(err)
	}
	registryHTTP(t, second.URL, http.MethodGet, ownerPath, tempOperator.APIKey, "", "", http.StatusUnauthorized)
	runRegistryCLI[struct{}](t, options, "operator-key", "revoke", "--key-id", operator.ID)
	registryHTTP(t, second.URL, http.MethodGet, ownerPath, operator.APIKey, "", "", http.StatusUnauthorized)
}

func TestBuiltinInstallationPinsVersionAndRejectsIncompatibleContract(t *testing.T) {
	t.Run("idempotent install", func(t *testing.T) {
		useManagementServer(t)
		database, options := postgrestest.New(t, true)
		first := runRegistryCLI[cliRegistration](t, options, "builtin", "install")
		replay := runRegistryCLI[cliRegistration](t, options, "builtin", "install")
		if first.Name != "data.sha256" || first.Version != 1 || first.Scope != taskdefinition.GlobalScope || !first.Created ||
			replay.Created || replay.ID != first.ID || replay.ContentHash != first.ContentHash {
			t.Fatalf("unexpected built-in result: %+v, %+v", first, replay)
		}

		contractFile := filepath.Join(t.TempDir(), "contract.json")
		if err := os.WriteFile(contractFile, []byte(`{"name":"cli.global","input_schema":true,"output_schema":false}`), 0600); err != nil {
			t.Fatal(err)
		}
		global := runRegistryCLI[cliRegistration](t, options, "global-definition", "register", "--file", contractFile, "--idempotency-key", "cli-global")
		list := runRegistryCLI[workflow.TaskDefinitionPage](t, options, "global-definition", "list")
		exact := runRegistryCLI[cliContract](t, options, "global-definition", "get", "--name", global.Name, "--version", "1")
		versions := runRegistryCLI[workflow.TaskDefinitionVersionPage](t, options, "global-definition", "versions", "--name", global.Name)
		if !global.Created || global.Scope != taskdefinition.GlobalScope || len(list.Items) != 2 ||
			exact.ID != global.ID || string(exact.OutputSchema) != "false" || len(versions.Items) != 1 || versions.Items[0].ID != global.ID {
			t.Fatal("global definition CLI did not register and discover the same contract")
		}

		owner := runRegistryCLI[cliCreatedTenant](t, options, "tenant", "create", "--name", "builtin-consumer", "--idempotency-key", "builtin-consumer")
		server := registryTestServer(t, database)
		contract, err := registryTestClient(t, server.URL, owner.APIKey.Key).GetTaskDefinitionVersion(t.Context(), first.Name, 1,
			workflow.GetTaskDefinitionVersionOptions{Scope: workflow.GlobalScope})
		if err != nil || contract.ID != first.ID {
			t.Fatalf("tenant could not discover the installed built-in: %+v, %v", contract, err)
		}
		verifyInstalledSHA256Contract(t, contract)
	})
	t.Run("occupied version", func(t *testing.T) {
		database, options := postgrestest.New(t, true)
		server := registryTestServer(t, database)
		operator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "admin")
		registryHTTP(t, server.URL, http.MethodPost, "/v1/admin/task-definitions", operator.APIKey, "incompatible",
			`{"name":"data.sha256","input_schema":false,"output_schema":true}`, http.StatusCreated)
		command, err := parseAdminCommand([]string{"builtin", "install"})
		if err != nil {
			t.Fatal(err)
		}
		if err := runAdministration(t.Context(), registryCLIConfig(options), command, &bytes.Buffer{}); !errors.Is(err, taskdefinition.ErrUnexpectedVersion) {
			t.Fatalf("incompatible identity was not rejected: %v", err)
		}
		registryHTTP(t, server.URL, http.MethodGet, "/v1/admin/task-definitions/data.sha256/versions/2", operator.APIKey, "", "", http.StatusNotFound)
		actor := newIntegrationActor(t, database, "incompatible-builtin")
		reference, registration := stdlib.SHA256Registration()
		worker, err := workflow.NewWorker(workflow.WorkerOptions{
			ServiceURL: server.URL, APIKey: actor.key, BrokerURL: "amqp://127.0.0.1:1/", WorkerID: "builtin-worker",
			Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{reference: registration},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := worker.Run(ctx); err == nil || !strings.Contains(err.Error(), "registered definition content does not match") {
			t.Fatalf("worker accepted incompatible built-in definition: %v", err)
		}

	})
}

func verifyInstalledSHA256Contract(t *testing.T, installed workflow.TaskDefinitionVersion) {
	t.Helper()
	manifest := stdlib.SHA256Manifest()
	reference, registration := stdlib.SHA256Registration()
	const versionOneHash = "e09bface94a04f66ae7ca77093f1defc798925638b83b52f135208f3a94bee7f"
	if reference != (workflow.DefinitionReference{Scope: installed.Scope, Name: installed.Name, Version: installed.Version}) ||
		manifest.Name != installed.Name || manifest.Version != installed.Version ||
		manifest.DefaultExecutionPolicy != installed.DefaultExecutionPolicy ||
		installed.Suspension != nil || len(installed.CheckpointSchema) != 0 {
		t.Fatalf("installed SHA-256 identity or policy disagrees with SDK registration and manifest: %+v", installed)
	}
	if installed.ContentHash != versionOneHash || registration.ExpectedContentHash != versionOneHash {
		t.Fatalf("SHA-256 v1 hash mismatch: installed %s, SDK %s", installed.ContentHash, registration.ExpectedContentHash)
	}
	for _, pair := range []struct {
		name           string
		installed, sdk json.RawMessage
	}{
		{"input", installed.InputSchema, manifest.InputSchema},
		{"output", installed.OutputSchema, manifest.OutputSchema},
	} {
		canonical, err := jsondocument.Canonicalize(pair.sdk)
		if err != nil {
			t.Fatalf("SDK SHA-256 %s schema is invalid: %v", pair.name, err)
		}
		installedSchema, err := jsondocument.Canonicalize(pair.installed)
		if err != nil || !bytes.Equal(installedSchema, canonical) {
			t.Fatalf("installed SHA-256 %s schema disagrees with the SDK manifest: %s, %v", pair.name, pair.installed, err)
		}
	}
}

func TestServerStartsDuringBrokerOutage(t *testing.T) {
	t.Run("provisioning is not configured", func(t *testing.T) {
		clearProvisioningSettings(t)
		testServerDuringBrokerOutage(t, http.StatusServiceUnavailable, 2)
	})
	// Provisioning uses the management API only.
	t.Run("management is reachable", func(t *testing.T) {
		useManagementServer(t)
		testServerDuringBrokerOutage(t, http.StatusCreated, 3)
	})
}

// testServerDuringBrokerOutage serves without an AMQP connection. The number of
// tenants includes the two reserved ones.
func testServerDuringBrokerOutage(t *testing.T, creationStatus, tenants int) {
	t.Helper()
	const (
		requestTimeout  = 5 * time.Second
		shutdownTimeout = 2 * time.Second
	)
	_, database := postgrestest.New(t, true)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	t.Setenv("HTTP_ADDRESS", address)
	t.Setenv("HTTP_TLS_CERT_FILE", "")
	t.Setenv("HTTP_TLS_KEY_FILE", "")
	t.Setenv("HTTP_REQUEST_TIMEOUT", requestTimeout.String())
	t.Setenv("HTTP_SHUTDOWN_TIMEOUT", shutdownTimeout.String())
	broker := integrationtest.NewTCPPartition(t, "amqp://127.0.0.1:5672/", "5672")
	broker.SetOnline(false)
	t.Setenv("BROKER_URL", broker.URL)
	configuration := registryCLIConfig(database)
	// All probes share one test-owned connection pool so an unused dial
	// cannot outlive the client and keep the server waiting for headers.
	transport := &http.Transport{
		DialContext:     (&net.Dialer{Timeout: requestTimeout}).DialContext,
		MaxConnsPerHost: 1,
	}
	client := &http.Client{Transport: transport, Timeout: requestTimeout}
	serveCtx, stopServer := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() {
		served <- serveEngine(serveCtx, configuration)
	}()
	defer func() {
		transport.CloseIdleConnections()
		stopServer()
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("default registry failed to serve or drain: %v", err)
			}
		case <-time.After(shutdownTimeout + time.Second):
			t.Error("default registry did not finish its bounded shutdown")
		}
	}()

	startupCtx, cancelStartup := context.WithTimeout(serveCtx, requestTimeout)
	defer cancelStartup()
	endpoint := "http://" + address
	awaitWorkerCondition(t, startupCtx, "database-only readiness", func() bool {
		request, err := http.NewRequestWithContext(startupCtx, http.MethodGet, endpoint+"/readyz", nil)
		if err != nil {
			return false
		}
		response, err := client.Do(request)
		if err != nil {
			return false
		}
		_, readErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		return readErr == nil && closeErr == nil && response.StatusCode == http.StatusOK
	})
	cancelStartup()

	registryHTTPWithClient(t, client, endpoint, http.MethodPost, "/v1/jobs", "", "", "{}", http.StatusNotFound)
	registryHTTPWithClient(t, client, endpoint, http.MethodPost, "/v1/workers/register", "", "", "{}", http.StatusUnauthorized)
	operator := runRegistryCLI[cliIssuedKey](t, database, "operator-key", "create", "--name", "default-owner")
	registryHTTPWithClient(t, client, endpoint, http.MethodPost, "/v1/admin/tenants",
		operator.APIKey, "default-tenant", `{"name":"default-tenant"}`, creationStatus)
	if page := runRegistryCLI[cliPage[cliTenant]](t, database, "tenant", "list"); len(page.Items) != tenants {
		t.Fatalf("creation with HTTP %d left %d tenants", creationStatus, len(page.Items))
	}
}

func registryTestServer(t *testing.T, database *postgres.Database) *httptest.Server {
	t.Helper()
	broker, err := config.LoadProvisioning()
	if err != nil {
		t.Fatal(err)
	}
	handler, err := buildHandler(database, serverOptions{
		Runtime: config.Server{
			RequestTimeout: 5 * time.Second, Provisioning: broker,
			Lifecycle: execution.DefaultLifecycleOptions(), Schedules: schedule.DefaultServiceOptions(),
		},
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(), PolicyLimits: taskpolicy.DefaultPolicyLimits(),
	}, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func registryTestClient(t *testing.T, endpoint, key string) *workflow.Client {
	t.Helper()
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: key})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func createTestTenant(t *testing.T, endpoint, operator, name string) cliTenant {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"name": name})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := registryHTTP(t, endpoint, http.MethodPost, "/v1/admin/tenants", operator, name, string(payload), http.StatusCreated)
	var created cliCreatedTenant
	if err := json.Unmarshal([]byte(body), &created); err != nil || created.Tenant.ID == "" {
		t.Fatal("invalid tenant creation response")
	}
	return created.Tenant
}

// useManagementServer configures servers and commands started later in the test.
func useManagementServer(t *testing.T) *integrationtest.ManagementServer {
	t.Helper()
	clearProvisioningSettings(t)
	management := integrationtest.NewManagementServer(t)
	for name, value := range management.Environment() {
		t.Setenv(name, value)
	}
	return management
}

// clearProvisioningSettings hides the settings of the development broker, which
// make exports from .env.
func clearProvisioningSettings(t *testing.T) {
	t.Helper()
	for _, name := range []string{"BROKER_MANAGEMENT_URL", "WORKER_BROKER_URL", "BROKER_CREDENTIALS_ENCRYPTION_KEY"} {
		t.Setenv(name, "")
	}
}

func issueTestTenantKey(t *testing.T, endpoint, operator string, owner tenant.TenantID) cliIssuedKey {
	t.Helper()
	body, headers := registryHTTP(t, endpoint, http.MethodPost, "/v1/admin/tenants/"+string(owner)+"/api-keys",
		operator, "", `{"name":"http-key"}`, http.StatusCreated)
	var issued cliIssuedKey
	if err := json.Unmarshal([]byte(body), &issued); err != nil || issued.ID == "" || !strings.HasPrefix(issued.APIKey, "wfe_tnt_") ||
		headers.Get("Cache-Control") != "no-store" || strings.Contains(body, "secret_hash") {
		t.Fatal("invalid one-time key response")
	}
	return issued
}

func registryCLIConfig(options postgres.Options) config.Config {
	return config.Config{
		DatabaseURL: options.URL, DatabaseTimeout: options.ConnectTimeout,
		MaxOpenConns: options.MaxOpenConns, MaxIdleConns: options.MaxIdleConns,
		PolicyLimits: taskpolicy.DefaultPolicyLimits(), DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
	}
}

func runRegistryCLI[T any](t *testing.T, options postgres.Options, arguments ...string) T {
	t.Helper()
	command, err := parseAdminCommand(arguments)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runAdministration(t.Context(), registryCLIConfig(options), command, &output); err != nil {
		t.Fatalf("CLI %s %s failed: %v", command.resource, command.action, err)
	}
	var result T
	if output.Len() != 0 {
		if err := json.Unmarshal(output.Bytes(), &result); err != nil {
			t.Fatalf("CLI %s %s returned invalid JSON", command.resource, command.action)
		}
	}
	return result
}
