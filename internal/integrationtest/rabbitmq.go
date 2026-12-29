//go:build integration

package integrationtest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/platform/rabbitmq"
	"github.com/vsinghania/el-capitan/internal/workerwire"
)

func AwaitConsumers(t *testing.T, ctx context.Context, operatorURL, queueName string, count int) {
	t.Helper()
	Await(t, ctx, "consumer on "+queueName, func() bool {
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
		return err == nil && queue.Consumers == count
	})
}

func ReplayDelivery(t *testing.T, ctx context.Context, brokerURL string, notification workerwire.Notification) {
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

func RemoveQueues(t *testing.T, brokerURL, tenantID string, versionIDs ...string) {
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

func StartBroker(t *testing.T) (string, string) {
	t.Helper()
	return startBroker(t)
}

// ManagedBroker is a disposable RabbitMQ with its Management API enabled.
type ManagedBroker struct {
	Container   string
	OperatorURL string
	// ManagementURL carries a management user that is not the publisher.
	ManagementURL string
}

func StartManagedBroker(t *testing.T) ManagedBroker {
	t.Helper()
	container, operatorURL := startBroker(t, "15672")
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	password := rand.Text()
	BrokerCommand(t, ctx, nil, "exec", container, "rabbitmq-plugins", "enable", "rabbitmq_management")
	BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "add_user", "provisioner", password)
	BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "set_user_tags", "provisioner", "administrator")
	management := url.URL{
		Scheme: "http", User: url.UserPassword("provisioner", password),
		Host: BrokerCommand(t, ctx, nil, "port", container, "15672/tcp"),
	}
	return ManagedBroker{Container: container, OperatorURL: operatorURL, ManagementURL: management.String()}
}

func startBroker(t *testing.T, extraPorts ...string) (string, string) {
	t.Helper()
	password := rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	arguments := []string{"run", "--detach", "--publish", "127.0.0.1::5672"}
	for _, port := range extraPorts {
		arguments = append(arguments, "--publish", "127.0.0.1::"+port)
	}
	arguments = append(arguments, "--env", "RABBITMQ_DEFAULT_USER=workflow", "--env", "RABBITMQ_DEFAULT_PASS="+password,
		"public.ecr.aws/docker/library/rabbitmq:4.4.1")
	container := BrokerCommand(t, ctx, nil, arguments...)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		BrokerCommand(t, ctx, nil, "rm", "-f", "-v", container)
	})
	address := BrokerCommand(t, ctx, nil, "port", container, "5672/tcp")
	operatorURL := (&url.URL{Scheme: "amqp", Host: address, User: url.UserPassword("workflow", password), Path: "/"}).String()
	Await(t, ctx, "disposable RabbitMQ", func() bool {
		connection, err := rabbitmq.Open(ctx, operatorURL)
		if err != nil {
			return false
		}
		connection.Close()
		return true
	})
	return container, operatorURL
}

func BrokerCommand(t *testing.T, ctx context.Context, input []byte, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(ctx, "docker", arguments...)
	command.Stdin = bytes.NewReader(input)
	output, err := command.Output()
	if err != nil {
		t.Fatalf("disposable RabbitMQ docker %s failed: %v", arguments[0], err)
	}
	return strings.TrimSpace(string(output))
}
