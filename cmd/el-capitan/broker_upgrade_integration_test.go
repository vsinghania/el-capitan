//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"net/http"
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

// Release v0.3.0 named the broker node after its container. make infra-up replaces
// that container once and must bring its data along.
func TestDevelopmentBrokerUpgradeKeepsUsersAndQueues(t *testing.T) {
	requireDisposableBroker(t)
	project := "el-capitan-upgrade-test-" + strings.ToLower(rand.Text()[:10])
	brokerPassword, managementPassword := rand.Text(), rand.Text()
	previous := isolatedComposeEnvironment(t, project, brokerPassword, managementPassword, "testdata/compose-v0.3.0.yaml")
	current := isolatedComposeEnvironment(t, project, brokerPassword, managementPassword, "../../compose.yaml", "../../compose.host.yaml")
	for _, environment := range [][]string{previous, current} {
		config := runUpgradeCommand(t, environment, "docker", "compose", "config")
		if !strings.Contains(config, "name: "+project+"\n") || strings.Contains(config, "el-capitan-rabbitmq") {
			t.Fatal("upgrade test is not isolated from other Compose projects")
		}
	}
	t.Cleanup(func() { runUpgradeCommand(t, current, "docker", "compose", "down", "--volumes") })
	broker := func(environment []string) (string, string) {
		t.Helper()
		container := runUpgradeCommand(t, environment, "docker", "compose", "ps", "--quiet", "rabbitmq")
		address := runUpgradeCommand(t, environment, "docker", "compose", "port", "rabbitmq", "5672")
		return container, address
	}
	withUser := func(address string, user *url.Userinfo) string {
		return (&url.URL{Scheme: "amqp", Host: address, User: user, Path: "/"}).String()
	}

	runUpgradeCommand(t, previous, "docker", "compose", "up", "--detach", "--wait", "postgres", "rabbitmq")
	replaced, address := broker(previous)
	operator := url.UserPassword("workflow", brokerPassword)
	const tenantID = "upgrade-tenant"
	workerURL, err := url.Parse(provisionBrokerWorker(t, replaced, withUser(address, operator), integrationActor{scope: tenant.TenantContext{TenantID: tenantID}}))
	if err != nil {
		t.Fatal(err)
	}
	queue := workerwire.ReadyQueue(tenantID, "upgrade-version")
	declareReadyQueueWithMessage(t, workerURL.String(), withUser(address, operator), tenantID, queue)

	runUpgradeCommand(t, current, "make", "-C", "../..", "infra-up")

	container, address := broker(current)
	if policy := effectiveQueuePolicy(t, container, queue); !strings.Contains(policy, "10800000") {
		t.Fatalf("existing ready queue has effective policy %q", policy)
	}
	delivery, received, err := openUpgradeChannel(t, withUser(address, workerURL.User)).Get(queue, true)
	if err != nil || !received || string(delivery.Body) != "retained" {
		t.Fatalf("tenant user could not read the retained message: received=%t, error=%v", received, err)
	}
	management := runUpgradeCommand(t, current, "docker", "compose", "port", "rabbitmq", "15672")
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+management+"/api/users/provisioner", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.SetBasicAuth("provisioner", managementPassword)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.Body.Close() != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("management identity returned HTTP %d", response.StatusCode)
	}

	runUpgradeCommand(t, current, "make", "-C", "../..", "infra-up")
	if repeated, _ := broker(current); repeated != container {
		t.Fatal("repeated make infra-up replaced the RabbitMQ container")
	}
}

// Starting a node that the volume does not hold would hide the stored data.
func TestBrokerStartsOnlyAStoredNode(t *testing.T) {
	requireDisposableBroker(t)
	scripts, err := filepath.Abs("../../scripts")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ name, stored, selected, node, failure string }{
		{"new volume", "", "", "", ""},
		{"new volume with a chosen name", "", "chosen", "chosen", ""},
		{"one node", "first", "", "first", ""},
		{"one node, selected", "first", "first", "first", ""},
		{"one node, mistyped", "first", "firs", "", "only holds data of: first"},
		{"several nodes", "first second", "", "", "several nodes: first second"},
		{"several nodes, selected", "first second", "second", "second", ""},
		{"several nodes, mistyped", "first second", "first second", "", "only holds data of: first second"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			output, err := exec.CommandContext(ctx, "docker", "run", "--rm", "--volume", scripts+":/scripts:ro",
				"--env", "BROKER_NODE_HOST="+test.selected, "--env", "STORED="+test.stored, "--entrypoint", "sh",
				"public.ecr.aws/docker/library/rabbitmq:4.4.1-management", "-c", `
				mkdir -p /var/lib/rabbitmq/mnesia && cd /var/lib/rabbitmq/mnesia
				for node in $STORED; do mkdir "rabbit@$node" "rabbit@$node-plugins-expand"; done
				exec sh /scripts/broker-entrypoint.sh sh -c 'cat /etc/rabbitmq/rabbitmq-env.conf 2> /dev/null || true'`).CombinedOutput()
			if test.failure != "" {
				if err == nil || !strings.Contains(string(output), test.failure) {
					t.Fatalf("broker accepted the selection: %v: %s", err, output)
				}
				return
			}
			wanted := ""
			if test.node != "" {
				wanted = "NODENAME=rabbit@" + test.node
			}
			if err != nil || strings.TrimSpace(string(output)) != wanted {
				t.Fatalf("broker uses %q, want %q: %v", output, wanted, err)
			}
		})
	}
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
func isolatedComposeEnvironment(t *testing.T, project, brokerPassword, managementPassword string, composeFiles ...string) []string {
	t.Helper()
	files := make([]string, 0, len(composeFiles)+1)
	for _, file := range append(composeFiles, "testdata/compose-isolated.yaml") {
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
		"RABBITMQ_MANAGEMENT_PORT=0",
		"RABBITMQ_MANAGEMENT_PASSWORD="+managementPassword,
		"BROKER_CREDENTIALS_ENCRYPTION_KEY="+strings.Repeat("0a", 32),
		"BROKER_NODE_HOST=",
		"MAX_ATTEMPT_TIMEOUT=",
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
