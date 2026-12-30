package elcapitan

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

func TestWorkerSettlesClaimedDeliveryAfterItsLifecycle(t *testing.T) {
	suspension := Suspension{Checkpoint: json.RawMessage("null"), Request: json.RawMessage("null")}
	for _, test := range []struct {
		name          string
		handler       handlerFunc
		ackError      error
		outcomeStatus int
		wantPath      string
		wantErrorCode string
		wantElapsed   time.Duration
	}{
		{name: "success", handler: handlerReturning(Success(json.RawMessage("true")), nil), wantPath: protocol.CompletePath},
		{
			name:     "acknowledgement failure",
			handler:  handlerReturning(Success(json.RawMessage("true")), nil),
			ackError: errors.New("broker connection lost"),
			wantPath: protocol.CompletePath,
		},
		{
			name:          "retryable failure",
			handler:       handlerReturning(HandlerResult{}, errors.New("transient")),
			wantPath:      protocol.CompletePath,
			wantErrorCode: protocol.RetryableFailure,
		},
		{
			name:          "permanent failure",
			handler:       handlerReturning(HandlerResult{}, Permanent(errors.New("invalid"))),
			wantPath:      protocol.CompletePath,
			wantErrorCode: protocol.PermanentFailure,
		},
		{name: "suspension", handler: handlerReturning(Suspend(suspension), nil), wantPath: protocol.SuspendPath},
		{
			name:          "ambiguous completion",
			handler:       handlerReturning(Success(json.RawMessage("true")), nil),
			outcomeStatus: http.StatusServiceUnavailable,
			wantPath:      protocol.CompletePath,
			wantElapsed:   completionWindow,
		},
		{
			name: "lease expiry with an uncooperative handler",
			handler: func(ctx context.Context, _ Task) (HandlerResult, error) {
				<-ctx.Done()
				time.Sleep(time.Minute)
				return Success(json.RawMessage("true")), nil
			},
			wantElapsed: time.Minute,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				broker := &workerAcknowledgementProbe{ackError: test.ackError}
				worker := newDeliveryTestWorker(t, func(ctx context.Context, task Task) (HandlerResult, error) {
					if broker.acknowledged {
						t.Error("notification was acknowledged before the handler ran")
					}
					return test.handler(ctx, task)
				})
				var outcomePath string
				var outcome protocol.Completion
				worker.apiClient.httpClient.Transport = workerTestTransport(func(request *http.Request) (*http.Response, error) {
					defer request.Body.Close()
					if broker.acknowledged {
						t.Errorf("notification was acknowledged before %s", request.URL.Path)
					}
					switch request.URL.Path {
					case protocol.ClaimPath:
						return definitionTestResponse(http.StatusOK, deliveryTestAssignment), nil
					case protocol.HeartbeatPath:
						return &http.Response{StatusCode: http.StatusConflict, Body: http.NoBody}, nil
					}
					outcomePath = request.URL.Path
					if err := json.NewDecoder(request.Body).Decode(&outcome); err != nil {
						t.Error(err)
					}
					if test.outcomeStatus != 0 {
						return &http.Response{StatusCode: test.outcomeStatus, Body: http.NoBody}, nil
					}
					if outcomePath == protocol.SuspendPath {
						return definitionTestResponse(http.StatusOK, `{"suspension_id":"suspension"}`), nil
					}
					return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
				})

				worker.handleDelivery(t.Context(), t.Context(), newTestDelivery(broker, endedBrokerSession()))
				if !broker.acknowledged || broker.rejected || broker.returned {
					t.Fatalf("claimed notification was not acknowledged once: %+v", broker)
				}
				if outcomePath != test.wantPath || outcome.ErrorCode != test.wantErrorCode {
					t.Fatalf("reported %s %q, want %s %q", outcomePath, outcome.ErrorCode, test.wantPath, test.wantErrorCode)
				}
				if elapsed := time.Since(started); elapsed < test.wantElapsed || elapsed > test.wantElapsed+3*time.Second {
					t.Fatalf("slot was released after %s, want about %s", elapsed, test.wantElapsed)
				}
			})
		})
	}
}

func TestWorkerAcknowledgesObsoleteDispatchWithoutExecution(t *testing.T) {
	worker := newDeliveryTestWorker(t, func(context.Context, Task) (HandlerResult, error) {
		t.Error("obsolete dispatch reached the handler")
		return HandlerResult{}, nil
	})
	worker.apiClient.httpClient.Transport = workerTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
	})
	broker := &workerAcknowledgementProbe{}
	worker.handleDelivery(t.Context(), t.Context(), newTestDelivery(broker, endedBrokerSession()))
	if !broker.acknowledged || broker.rejected || broker.returned {
		t.Fatalf("obsolete notification was not acknowledged: %+v", broker)
	}
}

func TestWorkerReturnsUnclaimedDeliveryAfterConsumersStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		worker := newDeliveryTestWorker(t, handlerReturning(HandlerResult{}, nil))
		worker.apiClient.httpClient.Transport = workerTestTransport(func(*http.Request) (*http.Response, error) {
			t.Error("worker claimed after intake stopped")
			return nil, errors.New("unexpected claim")
		})
		intakeCtx, stopIntake := context.WithCancel(t.Context())
		stopIntake()
		broker := &workerAcknowledgementProbe{}
		session := &brokerSession{intakeEnded: make(chan struct{})}
		go worker.processDelivery(intakeCtx, t.Context(), newTestDelivery(broker, session))
		synctest.Wait()
		if broker.returned {
			t.Fatal("notification was returned while this worker could receive it again")
		}
		close(session.intakeEnded)
		synctest.Wait()
		if !broker.returned || broker.acknowledged || broker.rejected {
			t.Fatalf("unclaimed notification was not returned: %+v", broker)
		}
	})
}

const deliveryTestAssignment = `{
	"task_id":"task","attempt_id":"attempt","definition_version_id":"version","input":null,
	"fencing_token":2,"max_attempts":2,"lease_remaining_ms":1000,
	"deadline_remaining_ms":3000,"heartbeat_interval_ms":100,
	"lease_expires_at":"2026-12-13T00:00:01Z","deadline_at":"2026-12-13T00:00:03Z"
}`

func newDeliveryTestWorker(t *testing.T, run handlerFunc) *Worker {
	t.Helper()
	worker, err := NewWorker(WorkerOptions{
		ServiceURL: "http://127.0.0.1",
		APIKey:     "test-key",
		BrokerURL:  "amqp://127.0.0.1",
		WorkerID:   "worker",
		Handlers:   []TaskHandler{newTestHandler(DefinitionReference{Scope: TenantScope, Name: "test", Version: 1}, run)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func newTestDelivery(acknowledger amqp.Acknowledger, session *brokerSession) workerDelivery {
	return workerDelivery{
		tenantID: "tenant",
		subscription: protocol.Subscription{
			Definition:          protocol.DefinitionReference{Scope: "tenant", Name: "test", Version: 1},
			DefinitionVersionID: "version",
			Queue:               "ready",
		},
		session: session,
		brokerDelivery: amqp.Delivery{
			Acknowledger: acknowledger,
			ContentType:  "application/json",
			MessageId:    "dispatch",
			RoutingKey:   "ready",
			Body:         []byte(`{"version":1,"tenant_id":"tenant","dispatch_id":"dispatch","task_id":"task","definition_version_id":"version"}`),
		},
	}
}

func endedBrokerSession() *brokerSession {
	session := &brokerSession{intakeEnded: make(chan struct{})}
	close(session.intakeEnded)
	return session
}

type handlerFunc func(context.Context, Task) (HandlerResult, error)

type testHandler struct {
	metadata HandlerMetadata
	run      handlerFunc
}

func (handler testHandler) Metadata() HandlerMetadata {
	return handler.metadata
}

func (handler testHandler) Execute(ctx context.Context, task Task) (HandlerResult, error) {
	return handler.run(ctx, task)
}

func newTestHandler(reference DefinitionReference, run handlerFunc) TaskHandler {
	return testHandler{metadata: HandlerMetadata{Definition: reference}, run: run}
}

func newTestRegistry(t *testing.T, reference DefinitionReference, run handlerFunc) handlerRegistry {
	t.Helper()
	registry, err := newHandlerRegistry([]TaskHandler{newTestHandler(reference, run)})
	if err != nil {
		t.Fatal(err)
	}
	return registry
}

func handlerReturning(result HandlerResult, err error) handlerFunc {
	return func(context.Context, Task) (HandlerResult, error) {
		return result, err
	}
}
