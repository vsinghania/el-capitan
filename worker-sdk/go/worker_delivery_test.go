package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

func TestWorkerCompletesDurableClaimAfterAcknowledgementFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reference := DefinitionReference{Scope: TenantScope, Name: "test", Version: 1}
		broker := &workerAcknowledgementProbe{ackError: errors.New("broker connection lost")}
		worker, err := NewWorker(WorkerOptions{
			ServiceURL: "http://127.0.0.1",
			APIKey:     "test-key",
			BrokerURL:  "amqp://127.0.0.1",
			WorkerID:   "worker",
			Handlers: map[DefinitionReference]HandlerRegistration{
				reference: {Handler: func(_ context.Context, task Task) (HandlerResult, error) {
					if !broker.acknowledged || task.AttemptID != "attempt" || task.FencingToken != 2 {
						t.Errorf("handler ran without the claimed attempt or ACK: %+v", task)
					}
					return Success(json.RawMessage("true")), nil
				}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		var completed bool
		worker.apiClient.httpClient.Transport = workerTestTransport(func(request *http.Request) (*http.Response, error) {
			defer request.Body.Close()
			switch request.URL.Path {
			case protocol.ClaimPath:
				if broker.acknowledged {
					t.Error("notification was acknowledged before the durable claim")
				}
				return definitionTestResponse(http.StatusOK, `{
					"task_id":"task","attempt_id":"attempt","definition_version_id":"version","input":null,
					"fencing_token":2,"max_attempts":2,"lease_remaining_ms":1000,
					"deadline_remaining_ms":3000,"heartbeat_interval_ms":100,
					"lease_expires_at":"2026-12-13T00:00:01Z","deadline_at":"2026-12-13T00:00:03Z"
				}`), nil
			case protocol.CompletePath:
				var outcome protocol.Completion
				err := json.NewDecoder(request.Body).Decode(&outcome)
				if err != nil || outcome.TaskID != "task" || outcome.AttemptID != "attempt" ||
					outcome.FencingToken != 2 || string(outcome.Result) != "true" || outcome.ErrorCode != "" {
					t.Errorf("unexpected completion %+v, %v", outcome, err)
				}
				completed = true
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			default:
				t.Errorf("unexpected worker HTTP path %s", request.URL.Path)
				return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody}, nil
			}
		})
		worker.handleDelivery(t.Context(), t.Context(), workerDelivery{
			tenantID: "tenant",
			subscription: protocol.Subscription{
				Definition:          protocol.DefinitionReference{Scope: "tenant", Name: "test", Version: 1},
				DefinitionVersionID: "version",
				Queue:               "ready",
			},
			session: &workerSubscriptions{},
			brokerDelivery: amqp.Delivery{
				Acknowledger: broker,
				ContentType:  "application/json",
				MessageId:    "dispatch",
				RoutingKey:   "ready",
				Body:         []byte(`{"version":1,"tenant_id":"tenant","dispatch_id":"dispatch","task_id":"task","definition_version_id":"version"}`),
			},
		})
		if !broker.acknowledged || broker.rejected || !completed {
			t.Fatalf("failed ACK disrupted the committed assignment: broker=%+v, completed=%t", broker, completed)
		}
	})
}
