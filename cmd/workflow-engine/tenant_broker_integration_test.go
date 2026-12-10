//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	dispatchPublisherFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	"github.com/vsinghania/workflow-engine/worker-sdk/go"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/stdlib"
)

func TestRestrictedWorkerCredentialsAndRabbitMQRestart(t *testing.T) {
	if os.Getenv("PHASE2_TEST_BROKER_RESTART") != "1" {
		t.Skip("run make test-phase2-broker for a disposable RabbitMQ instance")
	}
	broker, operatorURL := startBrokerTestContainer(t)
	database, _ := postgrestest.New(t, true)
	actorA := newIntegrationActor(t, database, "broker-a")
	actorB := newIntegrationActor(t, database, "broker-b")
	workerURLA := provisionBrokerWorker(t, broker, operatorURL, actorA)
	workerURLB := provisionBrokerWorker(t, broker, operatorURL, actorB)

	definitions := testDefinitionService(t, database)
	globalVersion, err := installBuiltin(t.Context(), definitions)
	if err != nil {
		t.Fatal(err)
	}
	server := registryTestServer(t, database)
	clientA := registryTestClient(t, server.URL, actorA.key)
	clientB := registryTestClient(t, server.URL, actorB.key)
	globalRef, globalHandler := stdlib.SHA256Registration()
	if globalVersion.ContentHash != globalHandler.ExpectedContentHash {
		t.Fatal("built-in handler hash did not match the installed manifest")
	}
	privateOne, privateTwo := registerPrivateVersions(t, clientA)

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	var running sync.WaitGroup
	t.Cleanup(func() { cancel(); running.Wait() })
	publisher, err := dispatchPublisherFactory.NewRabbitMQPublisher(database, operatorURL)
	if err != nil {
		t.Fatal(err)
	}
	running.Go(func() { publisher.Run(ctx) })
	awaitWorkerCondition(t, ctx, "trusted publisher connection", publisher.Ready)

	workerA := newBrokerTestWorker(t, server.URL, workerURLA, actorA.key, map[workflow.DefinitionReference]workflow.HandlerRegistration{
		globalRef: globalHandler, privateOne: privateResult(1), privateTwo: privateResult(2),
	})
	running.Go(func() {
		if err := workerA.Run(ctx); err != nil {
			t.Error(err)
		}
	})

	aQueue := workerwire.ReadyQueue(string(actorA.scope.TenantID), globalVersion.ID)
	bQueue := workerwire.ReadyQueue(string(actorB.scope.TenantID), globalVersion.ID)
	awaitBrokerConsumer(t, ctx, operatorURL, aQueue)

	// Tenant B has no worker yet. The publisher creates its topology and
	// confirms the global dispatch before B declares the same queues.
	bTask := submitHashTask(t, ctx, clientB, globalRef, "shared-example")
	awaitWorkerCondition(t, ctx, "tenant B dispatch confirmed", func() bool {
		var published bool
		err := database.ORM().Raw("SELECT published_at IS NOT NULL FROM outbox WHERE task_id = ?", bTask.ID).Scan(&published).Error
		return err == nil && published
	})
	assertBrokerTenantPermissions(t, ctx, workerURLA, actorB, bQueue)
	workerB := newBrokerTestWorker(t, server.URL, workerURLB, actorB.key,
		map[workflow.DefinitionReference]workflow.HandlerRegistration{globalRef: globalHandler})
	running.Go(func() {
		if err := workerB.Run(ctx); err != nil {
			t.Error(err)
		}
	})
	awaitBrokerConsumer(t, ctx, operatorURL, bQueue)

	aTask := submitHashTask(t, ctx, clientA, globalRef, "shared-example")
	const hashed = `{"sha256":"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"}`
	for _, test := range []struct {
		client  *workflow.Client
		other   *workflow.Client
		task    workflow.TaskExecution
		otherID string
	}{
		{clientA, clientB, aTask, bTask.ID},
		{clientB, clientA, bTask, aTask.ID},
	} {
		awaitSucceededResult(t, ctx, test.client, test.task.ID, hashed)
		history, err := test.client.ListTaskAttempts(ctx, test.task.ID, workflow.ListTaskAttemptsOptions{Limit: 1})
		if err != nil || len(history.Items) != 1 || history.Items[0].WorkerID != "same-worker" {
			t.Fatalf("unexpected global execution history: %+v, %v", history, err)
		}
		_, err = test.other.GetTask(ctx, test.task.ID)
		checkRegistryError(t, err, 404, "not_found")
		_, err = test.client.ListTaskAttempts(ctx, test.otherID, workflow.ListTaskAttemptsOptions{})
		checkRegistryError(t, err, 404, "not_found")
	}
	for _, ref := range []workflow.DefinitionReference{privateOne, privateTwo} {
		private, created, err := clientA.SubmitTask(ctx, workflow.SubmitTaskRequest{
			IdempotencyKey: "private-" + strconv.FormatInt(ref.Version, 10), Definition: ref, Input: json.RawMessage(`{}`),
		})
		if err != nil || !created {
			t.Fatalf("private submission: %t, %v", created, err)
		}
		expected, _ := json.Marshal(ref.Version)
		awaitSucceededResult(t, ctx, clientA, private.ID, string(expected))
	}

	// Restart only the RabbitMQ application in this test-owned container.
	// Existing workers and the publisher must reconnect without restarts.
	brokerCommand(t, ctx, nil, "exec", broker, "rabbitmqctl", "stop_app")
	awaitWorkerCondition(t, ctx, "publisher to detect RabbitMQ stop", func() bool { return !publisher.Ready() })
	offline := submitHashTask(t, ctx, clientA, globalRef, "during-restart")
	if offline.Status != "queued" {
		t.Fatalf("submission during broker restart: %+v", offline)
	}
	brokerCommand(t, ctx, nil, "exec", broker, "rabbitmqctl", "start_app")
	awaitSucceededResult(t, ctx, clientA, offline.ID, hashed)
	awaitBrokerConsumer(t, ctx, operatorURL, aQueue)
	awaitBrokerConsumer(t, ctx, operatorURL, bQueue)
	secondB := submitHashTask(t, ctx, clientB, globalRef, "after-restart")
	awaitSucceededResult(t, ctx, clientB, secondB.ID, hashed)
}

func registerPrivateVersions(t *testing.T, client *workflow.Client) (workflow.DefinitionReference, workflow.DefinitionReference) {
	t.Helper()
	refs := make([]workflow.DefinitionReference, 0, 2)
	for _, key := range []string{"private-one", "private-two"} {
		version, created, err := client.RegisterTaskDefinition(t.Context(), workflow.RegisterTaskDefinitionRequest{
			IdempotencyKey: key, Name: "data.sha256", InputSchema: json.RawMessage("true"), OutputSchema: json.RawMessage(`{"type":"integer"}`),
		})
		if err != nil || !created {
			t.Fatalf("private version registration: %+v, %t, %v", version, created, err)
		}
		refs = append(refs, workflow.DefinitionReference{Scope: workflow.TenantScope, Name: version.Name, Version: version.Version})
	}
	return refs[0], refs[1]
}

func privateResult(value int) workflow.HandlerRegistration {
	return workflow.HandlerRegistration{Handler: func(context.Context, workflow.Task) (workflow.HandlerResult, error) {
		output, err := json.Marshal(value)
		if err != nil {
			return workflow.HandlerResult{}, err
		}
		return workflow.Success(output), nil
	}}
}

func submitHashTask(t *testing.T, ctx context.Context, client *workflow.Client, reference workflow.DefinitionReference, key string) workflow.TaskExecution {
	t.Helper()
	accepted, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
		IdempotencyKey: key, Definition: reference, Input: json.RawMessage(`{"value":"hello"}`),
	})
	if err != nil || !created {
		t.Fatalf("global admission: %+v, %t, %v", accepted, created, err)
	}
	return accepted
}

func awaitSucceededResult(t *testing.T, ctx context.Context, client *workflow.Client, taskID, expected string) {
	t.Helper()
	awaitWorkerCondition(t, ctx, "successful task "+taskID, func() bool {
		task, err := client.GetTask(ctx, taskID)
		if err != nil {
			t.Fatal(err)
		}
		if task.Status == "failed" {
			t.Fatalf("task failed: %+v", task)
		}
		if task.Status == "succeeded" && string(task.Result) != expected {
			t.Fatalf("result = %s, expected %s", task.Result, expected)
		}
		return task.Status == "succeeded"
	})
}

func newBrokerTestWorker(t *testing.T, endpoint, brokerURL, apiKey string, registrations map[workflow.DefinitionReference]workflow.HandlerRegistration) *workflow.Worker {
	t.Helper()
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint, BrokerURL: brokerURL, APIKey: apiKey, WorkerID: "same-worker", Handlers: registrations,
	})
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func awaitBrokerConsumer(t *testing.T, ctx context.Context, operatorURL, queueName string) {
	t.Helper()
	awaitWorkerCondition(t, ctx, "consumer on "+queueName, func() bool {
		connection, err := rabbitmq.Open(ctx, operatorURL)
		if err != nil {
			return false
		}
		defer connection.Close()
		channel, err := rabbitmq.OpenChannel(ctx, connection)
		if err != nil {
			return false
		}
		queue, err := channel.QueueInspect(queueName)
		return err == nil && queue.Consumers == 1
	})
}

func assertBrokerTenantPermissions(t *testing.T, ctx context.Context, workerURL string, other integrationActor, ready string) {
	t.Helper()
	tenantID := string(other.scope.TenantID)
	quarantine, dlx := workerwire.QuarantineQueue(tenantID), workerwire.DeadLetterExchange(tenantID)
	for _, test := range []struct {
		name    string
		attempt func(*amqp.Channel) error
	}{
		{"consume another ready queue", func(c *amqp.Channel) error {
			_, err := c.Consume(ready, "", false, false, false, false, nil)
			return err
		}},
		{"declare another ready queue", func(c *amqp.Channel) error {
			_, err := c.QueueDeclare(ready, true, false, false, false, nil)
			return err
		}},
		{"delete another ready queue", func(c *amqp.Channel) error { _, err := c.QueueDelete(ready, false, false, false); return err }},
		{"read another quarantine", func(c *amqp.Channel) error { _, _, err := c.Get(quarantine, false); return err }},
		{"bind another quarantine", func(c *amqp.Channel) error { return c.QueueBind(quarantine, quarantine, dlx, false, nil) }},
		{"declare another tenant subscription topology", func(c *amqp.Channel) error { return rabbitmq.NewTaskTopology(c).Declare(tenantID, ready) }},
		{"publish through the default exchange", func(c *amqp.Channel) error { return forbiddenPublish(ctx, c, "", ready) }},
		{"publish through another dead-letter exchange", func(c *amqp.Channel) error { return forbiddenPublish(ctx, c, dlx, quarantine) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			connection, err := rabbitmq.Open(ctx, workerURL)
			if err != nil {
				t.Fatal("could not apply restricted broker credentials")
			}
			defer connection.Close()
			channel, err := rabbitmq.OpenChannel(ctx, connection)
			if err != nil {
				t.Fatal(err)
			}
			var brokerError *amqp.Error
			if err := test.attempt(channel); !errors.As(err, &brokerError) || brokerError.Code != 403 {
				t.Fatalf("wanted broker access denial, got %v", err)
			}
		})
	}
}

func forbiddenPublish(ctx context.Context, channel *amqp.Channel, exchange, key string) error {
	if err := channel.Confirm(false); err != nil {
		return err
	}
	closed := channel.NotifyClose(make(chan *amqp.Error, 1))
	confirmed := channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	if err := channel.PublishWithContext(ctx, exchange, key, true, false, amqp.Publishing{Body: []byte("test")}); err != nil {
		return err
	}
	select {
	case err := <-closed:
		if err == nil {
			return errors.New("publish channel closed without broker denial")
		}
		return err
	case _, ok := <-confirmed:
		if !ok {
			if err := <-closed; err != nil {
				return err
			}
		}
		return errors.New("broker did not deny publication")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func startBrokerTestContainer(t *testing.T) (string, string) {
	t.Helper()
	password := rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	container := brokerCommand(t, ctx, nil, "run", "--detach", "--publish", "127.0.0.1::5672",
		"--env", "RABBITMQ_DEFAULT_USER=workflow", "--env", "RABBITMQ_DEFAULT_PASS="+password, "rabbitmq:4.4.1")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		brokerCommand(t, ctx, nil, "rm", "-f", "-v", container)
	})
	address := brokerCommand(t, ctx, nil, "port", container, "5672/tcp")
	operatorURL := (&url.URL{Scheme: "amqp", Host: address, User: url.UserPassword("workflow", password), Path: "/"}).String()
	awaitWorkerCondition(t, ctx, "disposable RabbitMQ", func() bool {
		connection, err := rabbitmq.Open(ctx, operatorURL)
		if err != nil {
			return false
		}
		connection.Close()
		return true
	})
	return container, operatorURL
}

func provisionBrokerWorker(t *testing.T, container, operatorURL string, actor integrationActor) string {
	t.Helper()
	script, err := os.ReadFile("../../scripts/tenant-broker-permissions.sh")
	if err != nil {
		t.Fatal(err)
	}
	user, password := "worker-"+string(actor.scope.TenantID), rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	brokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "add_user", user, password)
	brokerCommand(t, ctx, script, "exec", "--interactive", container, "sh", "-s", "--", "/", user, string(actor.scope.TenantID))
	workerURL, err := url.Parse(operatorURL)
	if err != nil {
		t.Fatal("invalid broker test URL")
	}
	workerURL.User = url.UserPassword(user, password)
	return workerURL.String()
}

func brokerCommand(t *testing.T, ctx context.Context, input []byte, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(ctx, "docker", arguments...)
	command.Stdin = bytes.NewReader(input)
	output, err := command.Output()
	if err != nil {
		t.Fatalf("disposable RabbitMQ docker %s failed: %v", arguments[0], err)
	}
	return strings.TrimSpace(string(output))
}
