//go:build integration

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/config"
	dispatchPublisherFactory "github.com/vsinghania/el-capitan/internal/dispatch/factory"
	"github.com/vsinghania/el-capitan/internal/execution"
	executionServiceFactory "github.com/vsinghania/el-capitan/internal/execution/factory"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/rabbitmq"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

type lifecycleHTTPFixture struct {
	ctx       context.Context
	database  *postgres.Database
	brokerURL string
	endpoint  string
	taskName  string
	queue     string
	actor     integrationActor
	stop      func()
}

func newLifecycleHTTPFixture(t *testing.T, options execution.LifecycleOptions, definition integrationContract, publisherBrokerURL string) lifecycleHTTPFixture {
	t.Helper()
	database, _ := postgrestest.New(t, true)
	actor := newIntegrationActor(t, database, "lifecycle")
	return startLifecycleHTTPFixture(t, database, actor, options, definition, publisherBrokerURL)
}

func startLifecycleHTTPFixture(t *testing.T, database *postgres.Database, actor integrationActor, options execution.LifecycleOptions, definition integrationContract, publisherBrokerURL string) lifecycleHTTPFixture {
	t.Helper()
	brokerURL := os.Getenv("TEST_BROKER_URL")
	if brokerURL == "" {
		t.Fatal("TEST_BROKER_URL is required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	t.Cleanup(cancel)
	limits := taskpolicy.DefaultPolicyLimits()
	version := registerIntegrationDefinition(t, testDefinitionService(t, database), actor.scope, definition)
	tenantID := string(actor.scope.TenantID)
	t.Cleanup(func() { removeOwnedQueues(t, brokerURL, tenantID, version.ID) })
	publisher, err := dispatchPublisherFactory.NewRabbitMQPublisher(database, publisherBrokerURL)
	if err != nil {
		t.Fatal(err)
	}
	metrics := telemetry.New()
	metrics.ObservePublisherReadiness(publisher.Ready)
	lifecycleService, err := executionServiceFactory.NewPostgresLifecycleService(database, options, metrics)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := buildHandler(database, serverOptions{
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
		Runtime:                  config.Server{RequestTimeout: 2 * time.Second, Lifecycle: options},
		PolicyLimits:             limits,
	}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	var background sync.WaitGroup
	background.Go(func() { publisher.Run(ctx) })
	background.Go(func() { lifecycleService.RunRecovery(ctx) })
	background.Go(func() { lifecycleService.RunRetryActivation(ctx) })
	background.Go(func() { lifecycleService.RunDispatchReconciliation(ctx) })
	background.Go(func() { lifecycleService.RunSuspensionExpiry(ctx) })
	stop := sync.OnceFunc(func() {
		cancel()
		background.Wait()
		server.Close()
	})
	t.Cleanup(stop)
	awaitWorkerCondition(t, ctx, "publisher readiness", publisher.Ready)
	return lifecycleHTTPFixture{
		ctx: ctx, database: database, brokerURL: brokerURL, endpoint: server.URL, taskName: definition.Name, stop: stop,
		actor: actor, queue: workerwire.ReadyQueue(tenantID, version.ID),
	}
}

func (fixture lifecycleHTTPFixture) openBrokerChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	connection, err := rabbitmq.Open(fixture.ctx, fixture.brokerURL)
	if err != nil {
		t.Fatal("open test AMQP connection")
	}
	t.Cleanup(connection.Close)
	channel, err := rabbitmq.OpenChannel(fixture.ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	return channel
}

func (fixture lifecycleHTTPFixture) awaitQueue(t *testing.T, channel *amqp.Channel, match func(amqp.Queue) bool) {
	t.Helper()
	awaitWorkerCondition(t, fixture.ctx, "first confirmed dispatch", func() bool {
		var sent bool
		err := fixture.database.ORM().Raw("SELECT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NOT NULL)").Scan(&sent).Error
		if err != nil {
			t.Fatal(err)
		}
		return sent
	})
	awaitWorkerCondition(t, fixture.ctx, "broker queue state", func() bool {
		queue, err := channel.QueueInspect(fixture.queue)
		if err != nil {
			t.Fatal(err)
		}
		return match(queue)
	})
}

func (fixture lifecycleHTTPFixture) awaitTaskStatus(t *testing.T, taskID, status string) integrationTask {
	t.Helper()
	var snapshot integrationTask
	awaitWorkerCondition(t, fixture.ctx, "task "+status, func() bool {
		workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodGet, "/v1/tasks/"+taskID, nil, http.StatusOK, &snapshot)
		return snapshot.Status == status
	})
	return snapshot
}

func (fixture lifecycleHTTPFixture) readHistory(t *testing.T, taskID string) []integrationAttempt {
	t.Helper()
	var history integrationHistory
	workerHTTP(t, fixture.ctx, fixture.endpoint, fixture.actor.key, http.MethodGet, "/v1/tasks/"+taskID+"/attempts", nil, http.StatusOK, &history)
	return history.Items
}

func startLifecycleWorker(t *testing.T, fixture lifecycleHTTPFixture, brokerURL, workerID string, drain time.Duration, handler workflow.Handler) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	return integrationtest.StartWorker(t, fixture.ctx, workflow.WorkerOptions{
		ServiceURL: fixture.endpoint, APIKey: fixture.actor.key, BrokerURL: brokerURL, WorkerID: workerID, ShutdownDrain: drain,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{{Name: fixture.taskName, Version: 1}: {Handler: handler}},
	})
}
