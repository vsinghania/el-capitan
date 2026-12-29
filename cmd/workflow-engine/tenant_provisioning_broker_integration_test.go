//go:build integration

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/rabbitmq"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

// Covers what the management test server cannot: real permissions, policies and
// connection handling.
func TestTenantProvisioningAgainstRabbitMQ(t *testing.T) {
	requireDisposableBroker(t)
	broker := integrationtest.StartManagedBroker(t)
	clearProvisioningSettings(t)
	t.Setenv("BROKER_URL", broker.OperatorURL)
	t.Setenv("TEST_BROKER_URL", broker.OperatorURL)
	t.Setenv("BROKER_MANAGEMENT_URL", broker.ManagementURL)
	t.Setenv("BROKER_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	database, options := postgrestest.New(t, true)
	operator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "operator").APIKey

	ctx, server := startWorkflowEngine(t, database, newIntegrationActor(t, database, "engine"), 70*time.Second)
	admin := registryTestServer(t, database)
	send := func(path, key, body string, status int, target any) {
		t.Helper()
		raw, _ := registryHTTP(t, admin.URL, http.MethodPost, path, operator, key, body, status)
		if err := json.Unmarshal([]byte(raw), target); err != nil {
			t.Fatal(err)
		}
	}
	var refused provisioningError
	send(adminTenantsPath, "left", `{"name":"left"}`, http.StatusServiceUnavailable, &refused)
	if refused.Error.Code != "broker_policy_missing" {
		t.Fatalf("creation without the queue policy returned %q", refused.Error.Code)
	}
	if output, err := runAckTimeoutScript(t, broker.Container); err != nil {
		t.Fatalf("acknowledgement timeout was not applied: %v: %s", err, output)
	}
	var left, right cliCreatedTenant
	send(adminTenantsPath, "left", `{"name":"left"}`, http.StatusCreated, &left)
	send(adminTenantsPath, "right", `{"name":"right"}`, http.StatusCreated, &right)
	if left.Tenant.ID != refused.TenantID {
		t.Fatal("retry created another tenant")
	}
	leftUser, leftPassword := brokerIdentity(t, left.BrokerCredentials.URL)
	users := brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "--quiet", "list_users", "--no-table-headers")
	if !strings.Contains(users+"\n", leftUser+"\t[]\n") {
		t.Fatalf("tenant user is missing or has tags: %s", users)
	}

	// Each tenant declares its own topology. The policy applies to a new queue.
	rightActor := integrationActor{scope: tenant.TenantContext{TenantID: right.Tenant.ID}, key: right.APIKey.Key}
	ready := workerwire.ReadyQueue(string(right.Tenant.ID), "isolation")
	if err := rabbitmq.NewTaskTopology(openUpgradeChannel(t, right.BrokerCredentials.URL)).Declare(string(right.Tenant.ID), ready); err != nil {
		t.Fatalf("tenant could not declare its own queues: %v", err)
	}
	if policy := effectiveQueuePolicy(t, broker.Container, ready); !strings.Contains(policy, "10800000") {
		t.Fatalf("new tenant queue has effective policy %q", policy)
	}
	assertBrokerTenantPermissions(t, ctx, left.BrokerCredentials.URL, rightActor, ready)

	client := registryTestClient(t, server.URL, left.APIKey.Key)
	definition := registerRunTestTask(t, client, "provisioned.task", "true")
	startWorker := func(brokerURL string) {
		worker := newBrokerTestWorker(t, server.URL, brokerURL, left.APIKey.Key,
			map[workflow.DefinitionReference]workflow.HandlerRegistration{definition: privateResult(7)})
		workerCtx, cancel := context.WithCancel(ctx)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			// After the rotation the first worker retries its old password until
			// it is cancelled.
			_ = worker.Run(workerCtx)
		}()
		t.Cleanup(func() { cancel(); <-stopped })
	}
	runTask := func(key string) {
		t.Helper()
		accepted := submitHashTask(t, ctx, client, definition, key)
		awaitSucceededResult(t, ctx, client, accepted.ID, "7")
	}
	startWorker(left.BrokerCredentials.URL)
	runTask("before-rotation")

	idle, err := rabbitmq.Open(ctx, left.BrokerCredentials.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer idle.Close()
	var rotated rotatedCredentials
	send(adminTenantsPath+"/"+string(left.Tenant.ID)+"/broker-credentials/rotate", "", "", http.StatusOK, &rotated)
	if _, err := rabbitmq.OpenChannel(ctx, idle); err == nil {
		t.Fatal("a connection with the previous password survived the rotation")
	}
	if connection, err := rabbitmq.Open(ctx, left.BrokerCredentials.URL); err == nil {
		connection.Close()
		t.Fatal("the previous password still works")
	}
	newUser, newPassword := brokerIdentity(t, rotated.BrokerCredentials.URL)
	if newUser != leftUser || newPassword == leftPassword {
		t.Fatal("rotation did not replace only the password")
	}
	startWorker(rotated.BrokerCredentials.URL)
	runTask("after-rotation")
	if connection, err := rabbitmq.Open(ctx, right.BrokerCredentials.URL); err != nil {
		t.Fatal("rotation affected another tenant")
	} else {
		connection.Close()
	}

	managementURL, err := url.Parse(broker.ManagementURL)
	if err != nil {
		t.Fatal(err)
	}
	brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "stop_app")
	send(adminTenantsPath, "outage", `{"name":"outage"}`, http.StatusServiceUnavailable, &refused)
	if refused.Error.Code != "broker_unavailable" || refused.TenantID == "" {
		t.Fatalf("outage returned %+v from %s", refused, managementURL.Scheme)
	}
	brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "start_app")
	integrationtest.Await(t, ctx, "RabbitMQ management after the outage", func() bool {
		response, err := http.Get(managementURL.Scheme + "://" + managementURL.Host + "/")
		if err != nil {
			return false
		}
		return response.Body.Close() == nil && response.StatusCode == http.StatusOK
	})
	var recovered cliCreatedTenant
	send(adminTenantsPath, "outage", `{"name":"outage"}`, http.StatusCreated, &recovered)
	if recovered.Tenant.ID != refused.TenantID {
		t.Fatal("recovery created another tenant")
	}
}
