//go:build integration && reliability

package integration

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestAdmissionRecoversWhenPostgresCommitReplyIsLost(t *testing.T) {
	binary := buildReliabilityEngine(t)
	for _, kind := range []string{"standalone", "workflow"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
			databaseURL, err := url.Parse(fixture.options.URL)
			if err != nil {
				t.Fatal("invalid test database URL")
			}
			query := databaseURL.Query()
			query.Set("sslmode", "disable")
			databaseURL.RawQuery = query.Encode()
			commit := &lostPostgresCommit{lost: make(chan struct{})}
			proxy := integrationtest.NewTCPPartitionWithForwarder(t, databaseURL.String(), "5432", commit.forward)
			engine := startReliabilityEngine(t, ctx, binary, proxy.URL, fixture.brokerURL)
			// Observe the engine's first HTTP response before the test explicitly
			// reconciles the retained commit. Public retry recovery is tested separately.
			client, err := workflow.NewClient(workflow.ClientOptions{
				Endpoint: engine.endpoint, APIKey: fixture.actor.Key,
				Retry: &workflow.RetryOptions{MaxRetries: 0},
			})
			if err != nil {
				t.Fatal(err)
			}
			ref := workflow.DefinitionReference{Name: fixture.taskName, Version: 1}
			const key = "admission-with-uncertain-commit"

			submit := func() (string, bool, error) {
				if kind == "standalone" {
					task, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
						IdempotencyKey: key, Input: json.RawMessage("{}"), Definition: ref,
					})
					return task.ID, created, err
				}
				run, created, err := client.SubmitWorkflow(ctx, workflow.SubmitWorkflowRequest{
					IdempotencyKey: key, Input: json.RawMessage("{}"),
					InlineDefinition: &workflow.InlineWorkflowDefinition{
						Nodes:  []workflow.WorkflowNode{integrationtest.WorkflowNode("root", ref, "{}"), integrationtest.WorkflowNode("dependent", ref, "{}", "root")},
						Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"dependent","pointer":""}}`),
					},
				})
				return run.ID, created, err
			}

			commit.armed.Store(true)
			_, created, err := submit()
			var apiError *workflow.APIError
			var failure *workflow.RequestError
			if created || !errors.As(err, &apiError) || apiError.StatusCode < http.StatusInternalServerError ||
				!errors.As(err, &failure) || !failure.OutcomeUnknown || failure.Attempts != 1 {
				t.Fatalf("engine reported a definitive outcome after losing COMMIT reply: created=%t, %v", created, err)
			}
			select {
			case <-commit.lost:
			default:
				t.Fatal("test did not drop the server's COMMIT acknowledgement")
			}

			var retainedID string
			sql := "SELECT id FROM tasks WHERE submission_key = ?"
			if kind == "workflow" {
				sql = "SELECT id FROM workflow_runs WHERE submission_key = ?"
			}
			if err := fixture.database.ORM().WithContext(ctx).Raw(sql, key).Row().Scan(&retainedID); err != nil {
				t.Fatal(err)
			}
			var initialDispatches int
			err = fixture.database.ORM().WithContext(ctx).Raw("SELECT count(*) FROM outbox").Row().Scan(&initialDispatches)
			if err != nil || initialDispatches != 1 {
				t.Fatalf("lost COMMIT reply left %d root dispatches: %v", initialDispatches, err)
			}
			replayed, created, err := submit()
			if err != nil || created || replayed != retainedID {
				t.Fatalf("matching request did not reconcile uncertain COMMIT: id=%q created=%t, %v", replayed, created, err)
			}
			fixture.startWorker(t, ctx, engine.endpoint, "commit-recovery-worker",
				func(context.Context, workflow.Task) (workflow.HandlerResult, error) { return compositeResult(6), nil })
			if kind == "standalone" {
				task := awaitReliabilityTask(t, ctx, client, replayed, workflow.TaskStatusSucceeded)
				if task.AttemptCount != 1 {
					t.Fatalf("standalone replay started %d attempts", task.AttemptCount)
				}
			} else {
				awaitReliabilityRun(t, ctx, client, replayed, workflow.WorkflowRunSucceeded, `{"sum":6}`)
			}
			integrationtest.AssertDatabaseInvariants(t, fixture.database)
		})
	}
}

func TestPublisherRecoversLostRabbitMQConfirmation(t *testing.T) {
	engineBinary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	brokerURL := os.Getenv("TEST_BROKER_URL")
	endpoint, err := url.Parse(brokerURL)
	if err != nil || endpoint.Scheme != "amqp" {
		t.Fatal("the confirmation proxy requires a disposable plaintext RabbitMQ endpoint")
	}
	confirm := &lostBrokerConfirmation{lost: make(chan struct{})}
	broker := integrationtest.NewTCPPartitionWithForwarder(t, brokerURL, "5672", confirm.forward)
	fixture := newReliabilityFixture(t, brokerURL)
	engine := startReliabilityEngine(t, ctx, engineBinary, fixture.options.URL, broker.URL)
	node := fixture.submit(t, ctx, engine.endpoint)

	select {
	case <-confirm.lost:
	case <-ctx.Done():
		t.Fatal("did not intercept RabbitMQ's publication acknowledgement")
	}
	connection, err := rabbitmq.Open(ctx, brokerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	channel, err := rabbitmq.OpenChannel(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	queueName := workerwire.ReadyQueue(string(fixture.actor.Scope.TenantID), fixture.versionID)
	awaitReliabilityQueueDepth(t, ctx, channel, queueName, 1)

	// Let the original reservation expire using PostgreSQL time. The
	// publisher must recover through its normal scan and publish loop.
	var pending bool
	var reservedUntil time.Time
	err = fixture.database.ORM().WithContext(ctx).Raw(`
		SELECT reservation_id IS NOT NULL AND published_at IS NULL AND last_confirmed_at IS NULL, reserved_until
		FROM outbox WHERE task_id = ?
	`, node.TaskID).Row().Scan(&pending, &reservedUntil)
	if err != nil || !pending {
		t.Fatalf("lost confirmation changed publication state: pending=%t, %v", pending, err)
	}
	awaitReliabilityQueueDepth(t, ctx, channel, queueName, 2)
	integrationtest.Await(t, ctx, "outbox marks the retried publish after reservation expiry", func() bool {
		var publishedOnRetry bool
		err := fixture.database.ORM().WithContext(ctx).Raw(`
			SELECT COALESCE(published_at IS NOT NULL AND last_confirmed_at >= ?, false)
			FROM outbox WHERE task_id = ?
		`, reservedUntil, node.TaskID).Row().Scan(&publishedOnRetry)
		if err != nil {
			t.Fatal(err)
		}
		return publishedOnRetry
	})
	execute := func(context.Context, workflow.Task) (workflow.HandlerResult, error) { return compositeResult(6), nil }
	fixture.startWorker(t, ctx, engine.endpoint, "confirm-one", execute)
	fixture.startWorker(t, ctx, engine.endpoint, "confirm-two", execute)
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	finished := awaitReliabilityTask(t, ctx, client, node.TaskID, workflow.TaskStatusSucceeded)
	awaitReliabilityRun(t, ctx, client, finished.WorkflowRunID, workflow.WorkflowRunSucceeded, `{"sum":6}`)
	awaitReliabilityQueueDepth(t, ctx, channel, queueName, 0)
	if finished.AttemptCount != 1 || finished.FailureCount != 0 {
		t.Fatalf("publication replay changed logical execution: %+v", finished)
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

type lostPostgresCommit struct {
	armed atomic.Bool
	lost  chan struct{}
}

// The engine sees a broken database connection during COMMIT. The test sees
// PostgreSQL's definitive CommandComplete and can independently inspect
// retained state through its direct connection.
func (commit *lostPostgresCommit) forward(dst io.Writer, src io.Reader) {
	frontend := pgproto3.NewFrontend(src, dst)
	for {
		message, err := frontend.Receive()
		if err != nil {
			return
		}
		if completed, ok := message.(*pgproto3.CommandComplete); ok && string(completed.CommandTag) == "COMMIT" &&
			commit.armed.CompareAndSwap(true, false) {
			close(commit.lost)
			return
		}
		wire, err := message.Encode(nil)
		if err != nil {
			return
		}
		if _, err := dst.Write(wire); err != nil {
			return
		}
	}
}

type lostBrokerConfirmation struct {
	dropped atomic.Bool
	lost    chan struct{}
}

// The proxy handles only the plaintext server side of the disposable broker
// connection. Return without forwarding the first basic.ack method frame so
// the publisher disconnects after RabbitMQ actually routes the notification.
func (confirmation *lostBrokerConfirmation) forward(dst io.Writer, src io.Reader) {
	const methodFrame, basicClass, basicAck = 1, 60, 80
	var header [7]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[3:])
		if length > 1<<20 {
			return
		}
		frame := make([]byte, len(header)+int(length)+1)
		copy(frame, header[:])
		if _, err := io.ReadFull(src, frame[len(header):]); err != nil {
			return
		}
		payload := frame[len(header):]
		if header[0] == methodFrame && length >= 4 &&
			binary.BigEndian.Uint16(payload) == basicClass && binary.BigEndian.Uint16(payload[2:]) == basicAck &&
			confirmation.dropped.CompareAndSwap(false, true) {
			close(confirmation.lost)
			return
		}
		if _, err := dst.Write(frame); err != nil {
			return
		}
	}
}

func awaitReliabilityQueueDepth(t *testing.T, ctx context.Context, channel *amqp.Channel, name string, size int) {
	t.Helper()
	integrationtest.Await(t, ctx, "broker queue depth following publication", func() bool {
		queue, err := channel.QueueInspect(name)
		if err != nil {
			t.Fatal(err)
		}
		return queue.Messages == size
	})
}
