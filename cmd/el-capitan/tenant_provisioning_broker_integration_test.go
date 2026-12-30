//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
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
	t.Setenv("BROKER_CREDENTIALS_ENCRYPTION_KEY", integrationtest.CredentialsKey)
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
	const leftTenant = `{"name":"left","initial_api_key_can_read_broker_credentials":true}`
	send(adminTenantsPath, "left", leftTenant, http.StatusServiceUnavailable, &refused)
	if refused.Error.Code != "broker_policy_missing" {
		t.Fatalf("creation without the queue policy returned %q", refused.Error.Code)
	}
	if output, err := runAckTimeoutScript(t, broker.Container); err != nil {
		t.Fatalf("acknowledgement timeout was not applied: %v: %s", err, output)
	}
	// This policy matches no queue yet, but would take over one of a later
	// definition. The engine rejects it without evaluating the pattern.
	const definitionPolicy = "definition"
	brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "set_policy", "--priority", "200", "--apply-to", "queues",
		definitionPolicy, "[.]isolation$", `{"consumer-timeout":60000}`)
	send(adminTenantsPath, "left", leftTenant, http.StatusServiceUnavailable, &refused)
	if refused.Error.Code != "broker_policy_missing" {
		t.Fatalf("creation with a conflicting policy returned %q", refused.Error.Code)
	}
	brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "set_policy", "--priority", "99", "--apply-to", "queues",
		definitionPolicy, "[.]isolation$", `{"consumer-timeout":60000}`)
	var left, right cliCreatedTenant
	send(adminTenantsPath, "left", leftTenant, http.StatusCreated, &left)
	send(adminTenantsPath, "right", `{"name":"right","initial_api_key_can_read_broker_credentials":true}`, http.StatusCreated, &right)
	if left.Tenant.ID != refused.TenantID {
		t.Fatal("retry created another tenant")
	}
	// Each tenant uses only the URL that it reads with its own key.
	readBrokerURL := func(created cliCreatedTenant) string {
		t.Helper()
		credentials, err := registryTestClient(t, admin.URL, created.APIKey.Key).GetBrokerCredentials(ctx)
		if err != nil || credentials.TenantID != string(created.Tenant.ID) {
			t.Fatalf("tenant could not read its broker credentials: %v", err)
		}
		return credentials.BrokerCredentials.URL
	}
	leftURL, rightURL := readBrokerURL(left), readBrokerURL(right)
	if leftURL != left.BrokerCredentials.URL || rightURL != right.BrokerCredentials.URL {
		t.Fatal("the credentials that were read are not those that were issued")
	}
	leftUser, _ := brokerIdentity(t, leftURL)
	users := brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "--quiet", "list_users", "--no-table-headers")
	if !strings.Contains(users+"\n", leftUser+"\t[]\n") {
		t.Fatalf("tenant user is missing or has tags: %s", users)
	}

	// Each tenant declares its own topology. The policy applies to a new queue.
	rightActor := integrationActor{scope: tenant.TenantContext{TenantID: right.Tenant.ID}, key: right.APIKey.Key}
	ready := workerwire.ReadyQueue(string(right.Tenant.ID), "isolation")
	if err := rabbitmq.NewTaskTopology(openUpgradeChannel(t, rightURL)).Declare(string(right.Tenant.ID), ready); err != nil {
		t.Fatalf("tenant could not declare its own queues: %v", err)
	}
	if policy := effectiveQueuePolicy(t, broker.Container, ready); !strings.Contains(policy, "10800000") {
		t.Fatalf("new tenant queue has effective policy %q", policy)
	}
	assertBrokerTenantPermissions(t, ctx, leftURL, rightActor, ready)

	client := registryTestClient(t, server.URL, left.APIKey.Key)
	definition := registerRunTestTask(t, client, "provisioned.task", "true")
	startWorker := func(brokerURL string) {
		worker := newBrokerTestWorker(t, server.URL, brokerURL, left.APIKey.Key,
			map[workflow.DefinitionReference]workflow.HandlerRegistration{definition: privateResult(7)})
		workerCtx, cancel := context.WithCancel(ctx)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			// After the rotation the first worker retries its old credentials until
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
	startWorker(leftURL)
	runTask("before-rotation")

	idle, err := rabbitmq.Open(ctx, left.BrokerCredentials.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer idle.Close()
	finishLogin := holdBrokerLogin(t, left.BrokerCredentials.URL)
	var rotated rotatedCredentials
	send(adminTenantsPath+"/"+string(left.Tenant.ID)+"/broker-credentials/rotate", "", "", http.StatusOK, &rotated)
	if _, err := rabbitmq.OpenChannel(ctx, idle); err == nil {
		t.Fatal("a connection with the previous password survived the rotation")
	}
	if err := finishLogin(); err == nil {
		t.Fatal("a login that started before the rotation finished after it")
	} else if !strings.Contains(err.Error(), "refused") {
		t.Fatalf("RabbitMQ did not refuse the held login: %v", err)
	}
	if connection, err := rabbitmq.Open(ctx, left.BrokerCredentials.URL); err == nil {
		connection.Close()
		t.Fatal("the previous password still works")
	}
	users = brokerCommand(t, ctx, nil, "exec", broker.Container, "rabbitmqctl", "--quiet", "list_users", "--no-table-headers")
	newUser, _ := brokerIdentity(t, rotated.BrokerCredentials.URL)
	if strings.Contains(users, leftUser) || !strings.Contains(users+"\n", newUser+"\t[]\n") {
		t.Fatalf("rotation did not replace the broker user: %s", users)
	}
	if readBrokerURL(left) != rotated.BrokerCredentials.URL || readBrokerURL(right) != rightURL {
		t.Fatal("a read after the rotation returned other credentials")
	}
	startWorker(readBrokerURL(left))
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
	if readBrokerURL(left) != rotated.BrokerCredentials.URL {
		t.Fatal("reading credentials depends on RabbitMQ")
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

// openingMethod is the class and method ID of connection.open. The client sends
// it after RabbitMQ accepted the password.
const openingMethod = "\x00\x0a\x00\x28"

// heldLogin blocks a connection before it sends connection.open.
type heldLogin struct {
	net.Conn
	reached, release chan struct{}
}

func (login *heldLogin) Write(data []byte) (int, error) {
	const frameHeaderBytes = 7
	if len(data) > frameHeaderBytes && strings.HasPrefix(string(data[frameHeaderBytes:]), openingMethod) {
		close(login.reached)
		<-login.release
	}
	return login.Conn.Write(data)
}

// holdBrokerLogin logs in and stops short of opening the connection. The
// returned function continues and reports the result.
func holdBrokerLogin(t *testing.T, brokerURL string) func() error {
	t.Helper()
	login := &heldLogin{reached: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan error, 1)
	go func() {
		connection, err := amqp.DialConfig(brokerURL, amqp.Config{Dial: func(network, address string) (net.Conn, error) {
			socket, err := net.DialTimeout(network, address, 5*time.Second)
			login.Conn = socket
			return login, err
		}})
		if err == nil {
			_ = connection.Close()
		}
		finished <- err
	}()
	release := sync.OnceFunc(func() { close(login.release) })
	t.Cleanup(release)
	select {
	case <-login.reached:
	case err := <-finished:
		t.Fatalf("login ended before it was held: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("login did not reach the opening step")
	}
	return func() error {
		release()
		select {
		case err := <-finished:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("held login did not end")
		}
	}
}
