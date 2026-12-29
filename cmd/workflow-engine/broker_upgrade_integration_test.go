//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/platform/rabbitmq"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workerwire"
)

const workerAckTimeoutPolicy = "el-capitan-worker-ack-timeout"

// An existing development stack must keep its broker node when make infra-up
// raises the acknowledgement timeout.
func TestDevelopmentBrokerUpgradeKeepsUsersAndQueues(t *testing.T) {
	requireDisposableBroker(t)
	project := "el-capitan-upgrade-test-" + strings.ToLower(rand.Text()[:10])
	brokerPassword := rand.Text()
	previous := isolatedComposeEnvironment(t, project, brokerPassword, "testdata/compose-v0.3.0.yaml")
	current := isolatedComposeEnvironment(t, project, brokerPassword, "../../compose.yaml")
	for _, environment := range [][]string{previous, current} {
		if config := runUpgradeCommand(t, environment, "docker", "compose", "config"); !strings.Contains(config, "name: "+project+"\n") {
			t.Fatal("upgrade test is not isolated from other Compose projects")
		}
	}
	t.Cleanup(func() { runUpgradeCommand(t, previous, "docker", "compose", "down", "--volumes") })

	runUpgradeCommand(t, previous, "docker", "compose", "up", "--detach", "--wait", "postgres", "rabbitmq")
	container := runUpgradeCommand(t, previous, "docker", "compose", "ps", "--quiet", "rabbitmq")
	address := runUpgradeCommand(t, previous, "docker", "compose", "port", "rabbitmq", "5672")
	operatorURL := (&url.URL{Scheme: "amqp", Host: address, User: url.UserPassword("workflow", brokerPassword), Path: "/"}).String()
	const tenantID = "upgrade-tenant"
	workerURL := provisionBrokerWorker(t, container, operatorURL, integrationActor{scope: tenant.TenantContext{TenantID: tenantID}})
	queue := workerwire.ReadyQueue(tenantID, "upgrade-version")
	declareReadyQueueWithMessage(t, workerURL, operatorURL, tenantID, queue)

	runUpgradeCommand(t, current, "make", "-C", "../..", "infra-up")

	if upgraded := runUpgradeCommand(t, current, "docker", "compose", "ps", "--quiet", "rabbitmq"); upgraded != container {
		t.Fatal("make infra-up replaced the existing RabbitMQ container")
	}
	if policy := effectiveQueuePolicy(t, container, queue); !strings.Contains(policy, "10800000") {
		t.Fatalf("existing ready queue has effective policy %q", policy)
	}
	delivery, received, err := openUpgradeChannel(t, workerURL).Get(queue, true)
	if err != nil || !received || string(delivery.Body) != "retained" {
		t.Fatalf("tenant user could not read the retained message: received=%t, error=%v", received, err)
	}
	runUpgradeCommand(t, current, "make", "-C", "../..", "infra-up")
}

func TestAcknowledgementTimeoutPolicyKeepsOtherSettings(t *testing.T) {
	requireDisposableBroker(t)
	container, operatorURL := startBrokerTestContainer(t)
	const tenantID = "policy-tenant"
	queue := workerwire.ReadyQueue(tenantID, "policy-version")
	declareReadyQueueWithMessage(t, operatorURL, operatorURL, tenantID, queue)
	setPolicy := func(name, pattern, priority, definition string) {
		t.Helper()
		brokerCommand(t, t.Context(), nil, "exec", container, "rabbitmqctl", "set_policy", "--apply-to", "quorum_queues",
			"--priority", priority, name, pattern, definition)
	}
	listPolicies := func() string {
		return brokerCommand(t, t.Context(), nil, "exec", container, "rabbitmqctl", "--quiet", "list_policies")
	}
	const readyQueues = "^workflow[.]v1[.]ready[.]"
	refuse := func(reason string) {
		t.Helper()
		before := listPolicies()
		if output, err := runAckTimeoutScript(t, container); err == nil || !strings.Contains(output, reason) {
			t.Fatalf("script did not refuse the policies: %v: %s", err, output)
		}
		if after := listPolicies(); after != before {
			t.Fatalf("refusal changed the policies from\n%s\nto\n%s", before, after)
		}
	}

	setPolicy("operator", readyQueues, "0", `{"max-length":1000}`)
	refuse("Policy operator applies to the ready queues")
	// The operator moves the settings into the deployment's policy, as advised.
	setPolicy(workerAckTimeoutPolicy, readyQueues, "100", `{"max-length":1000,"consumer-timeout":10800000}`)
	for range 2 {
		before := listPolicies()
		if output, err := runAckTimeoutScript(t, container); err != nil || listPolicies() != before {
			t.Fatalf("script changed or rejected a sufficient policy: %v: %s", err, output)
		}
	}
	if policy := effectiveQueuePolicy(t, container, queue); !strings.Contains(policy, "max-length") || !strings.Contains(policy, "10800000") {
		t.Fatalf("ready queue has effective policy %q", policy)
	}
	// This pattern matches a queue that does not exist yet.
	setPolicy("operator", "^workflow[.]v1[.]ready[.]policy-tenant[.]later$", "200", `{"consumer-timeout":1000}`)
	refuse("Policy operator has priority 200")
	brokerCommand(t, t.Context(), nil, "exec", container, "rabbitmqctl", "clear_policy", "operator")
	brokerCommand(t, t.Context(), nil, "exec", container, "rabbitmqctl", "clear_policy", workerAckTimeoutPolicy)

	for _, timeout := range []string{"20000000", "10800000"} {
		if output, err := runAckTimeoutScript(t, container, "/", timeout); err != nil {
			t.Fatalf("script failed: %v: %s", err, output)
		}
		if policy := effectiveQueuePolicy(t, container, queue); !strings.Contains(policy, "20000000") {
			t.Fatalf("script lowered a longer timeout: %s", policy)
		}
	}
	delivery, received, err := openUpgradeChannel(t, operatorURL).Get(queue, true)
	if err != nil || !received || string(delivery.Body) != "retained" {
		t.Fatalf("policy changes lost the queued message: received=%t, error=%v", received, err)
	}
	if _, err := runAckTimeoutScript(t, container, "missing-vhost"); err == nil {
		t.Fatal("script reported success for a missing virtual host")
	}
}

func requireDisposableBroker(t *testing.T) {
	t.Helper()
	if os.Getenv("PHASE2_TEST_BROKER_RESTART") != "1" {
		t.Skip("run make test-phase2-broker for a disposable RabbitMQ instance")
	}
}

// isolatedComposeEnvironment overrides every value that could select the
// developer's own stack. Process variables take precedence over .env.
func isolatedComposeEnvironment(t *testing.T, project, brokerPassword, composeFile string) []string {
	t.Helper()
	files := make([]string, 0, 2)
	for _, file := range []string{composeFile, "testdata/compose-isolated.yaml"} {
		path, err := filepath.Abs(file)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, path)
	}
	return append(os.Environ(),
		"COMPOSE_PROJECT_NAME="+project,
		"COMPOSE_FILE="+strings.Join(files, string(os.PathListSeparator)),
		"COMPOSE_PATH_SEPARATOR="+string(os.PathListSeparator),
		"POSTGRES_PASSWORD=upgrade-test",
		"RABBITMQ_PASSWORD="+brokerPassword,
		"POSTGRES_PORT=0",
		"RABBITMQ_PORT=0",
		"RABBITMQ_MANAGEMENT_PASSWORD=",
	)
}

func runUpgradeCommand(t *testing.T, environment []string, name string, arguments ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 60*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, name, arguments...)
	command.Env = environment
	var diagnostics strings.Builder
	command.Stderr = &diagnostics
	output, err := command.Output()
	if err != nil {
		t.Fatalf("%s %s failed: %v: %s", name, arguments[0], err, diagnostics.String())
	}
	return strings.TrimSpace(string(output))
}

func runAckTimeoutScript(t *testing.T, container string, arguments ...string) (string, error) {
	t.Helper()
	script, err := os.Open("../../scripts/worker-ack-timeout.sh")
	if err != nil {
		t.Fatal(err)
	}
	defer script.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "docker", append([]string{"exec", "--interactive", container, "sh", "-s", "--"}, arguments...)...)
	command.Stdin = script
	output, err := command.CombinedOutput()
	return string(output), err
}

func effectiveQueuePolicy(t *testing.T, container, queue string) string {
	t.Helper()
	queues := brokerCommand(t, t.Context(), nil, "exec", container, "rabbitmqctl", "--quiet", "list_queues",
		"--no-table-headers", "name", "effective_policy_definition")
	for line := range strings.Lines(queues) {
		if name, policy, _ := strings.Cut(strings.TrimSpace(line), "\t"); name == queue {
			return policy
		}
	}
	t.Fatalf("ready queue %s no longer exists", queue)
	return ""
}

func declareReadyQueueWithMessage(t *testing.T, workerURL, operatorURL, tenantID, queue string) {
	t.Helper()
	if err := rabbitmq.NewTaskTopology(openUpgradeChannel(t, workerURL)).Declare(tenantID, queue); err != nil {
		t.Fatal(err)
	}
	channel := openUpgradeChannel(t, operatorURL)
	if err := channel.Confirm(false); err != nil {
		t.Fatal(err)
	}
	confirmation, err := channel.PublishWithDeferredConfirmWithContext(t.Context(), "", queue, true, false,
		amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte("retained")})
	if err != nil {
		t.Fatal(err)
	}
	if confirmed, err := confirmation.WaitContext(t.Context()); err != nil || !confirmed {
		t.Fatalf("test message was not stored: confirmed=%t, error=%v", confirmed, err)
	}
}

func openUpgradeChannel(t *testing.T, brokerURL string) *amqp.Channel {
	t.Helper()
	connection, err := rabbitmq.Open(t.Context(), brokerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(connection.Close)
	channel, err := rabbitmq.OpenChannel(t.Context(), connection)
	if err != nil {
		t.Fatal(err)
	}
	return channel
}
