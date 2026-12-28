package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

func TestWorkerRunReturnsCredentialSafeAuthenticationError(t *testing.T) {
	const credential = "test-credential"
	body := &unreadableWorkerAuthResponse{}
	var requests int
	worker := &Worker{
		options: WorkerOptions{WorkerID: "worker"},
		apiClient: workerAPIClient{engineHTTP: engineHTTP{
			baseURL: "http://worker.test", apiKey: credential,
			httpClient: &http.Client{Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
				requests++
				if request.URL.Path != protocol.RegisterPath || request.Header.Get("Authorization") != "Bearer "+credential {
					t.Error("expected authenticated worker registration")
				}
				return &http.Response{StatusCode: http.StatusUnauthorized, Body: body}, nil
			})},
		}},
	}
	err := worker.Run(t.Context())
	if !errors.Is(err, ErrWorkerAuthentication) || strings.Contains(err.Error(), credential) {
		t.Fatal("expected a credential-safe worker authentication error")
	}
	if requests != 1 || body.read || !body.closed {
		t.Fatalf("401 response should end registration at the headers: requests=%d, read=%t, closed=%t", requests, body.read, body.closed)
	}
}

type unreadableWorkerAuthResponse struct {
	read   bool
	closed bool
}

func (body *unreadableWorkerAuthResponse) Read([]byte) (int, error) {
	body.read = true
	return 0, errors.New("response body was interrupted")
}

func (body *unreadableWorkerAuthResponse) Close() error {
	body.closed = true
	return nil
}

func TestWorkerDistinguishesRejectedCredentialsFromDeliveryFailures(t *testing.T) {
	for _, test := range []struct {
		name          string
		status        int
		malformed     bool
		wantAuthError bool
		wantReject    bool
		wantRequeue   bool
		wantReturn    bool
	}{
		{name: "unauthorized", status: http.StatusUnauthorized, wantAuthError: true, wantReturn: true},
		{name: "malformed notification", malformed: true, wantReject: true},
		{name: "invalid claim", status: http.StatusBadRequest, wantReject: true},
		{name: "transient outage", status: http.StatusServiceUnavailable, wantReject: true, wantRequeue: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				worker := &Worker{
					options: WorkerOptions{WorkerID: "worker"},
					apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
						Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
							if test.malformed || request.URL.Path != protocol.ClaimPath {
								t.Error("unexpected worker API request")
							}
							return &http.Response{StatusCode: test.status, Body: http.NoBody}, nil
						}),
					}}},
				}
				acknowledger := &workerAcknowledgementProbe{}
				delivery := workerDelivery{
					tenantID: "tenant", subscription: protocol.Subscription{DefinitionVersionID: "version", Queue: "tenant-ready"},
					session: endedBrokerSession(),
					brokerDelivery: amqp.Delivery{
						Acknowledger: acknowledger, ContentType: "application/json", MessageId: "dispatch", RoutingKey: "tenant-ready",
						Body: []byte(`{"version":1,"tenant_id":"tenant","dispatch_id":"dispatch","task_id":"task","definition_version_id":"version"}`),
					},
				}
				if test.malformed {
					delivery.brokerDelivery.Body = []byte("{}")
				}
				authRejected := false
				worker.apiClient.onAuthenticationRejected = func() { authRejected = true }
				worker.handleDelivery(t.Context(), t.Context(), delivery)
				if authRejected != test.wantAuthError || acknowledger.acknowledged || acknowledger.rejected != test.wantReject ||
					acknowledger.requeued != test.wantRequeue || acknowledger.returned != test.wantReturn {
					t.Fatalf("wrong delivery disposition: authentication rejection=%t, broker=%+v", authRejected, acknowledger)
				}
			})
		})
	}
}

type workerAcknowledgementProbe struct {
	ackError     error
	acknowledged bool
	rejected     bool
	requeued     bool
	returned     bool
}

func (probe *workerAcknowledgementProbe) Ack(uint64, bool) error {
	probe.acknowledged = true
	return probe.ackError
}

func (probe *workerAcknowledgementProbe) Nack(_ uint64, multiple bool, requeue bool) error {
	probe.returned = requeue && !multiple
	return nil
}

func (probe *workerAcknowledgementProbe) Reject(_ uint64, requeue bool) error {
	probe.rejected = true
	probe.requeued = requeue
	return nil
}

func TestWorkerStopsOnAuthenticationRejectionDuringExecution(t *testing.T) {
	for _, operation := range []struct {
		name string
		path string
	}{
		{"heartbeat", protocol.HeartbeatPath},
		{"completion", protocol.CompletePath},
		{"checkpoint", protocol.CheckpointPath},
		{"suspension", protocol.SuspendPath},
	} {
		t.Run(operation.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				started := time.Now()
				reference := DefinitionReference{Scope: TenantScope, Name: "test", Version: 1}
				handlerCancelled := make(chan struct{})
				releaseHandler := make(chan struct{})
				defer close(releaseHandler)
				var requests int
				var stopped bool
				worker := &Worker{
					options: WorkerOptions{WorkerID: "worker", Handlers: map[DefinitionReference]HandlerRegistration{
						reference: {Handler: func(ctx context.Context, task Task) (HandlerResult, error) {
							if operation.path == protocol.HeartbeatPath {
								<-ctx.Done()
								close(handlerCancelled)
								// Simulate an application handler which ignores cancellation.
								<-releaseHandler
							}
							if operation.path == protocol.CheckpointPath {
								return HandlerResult{}, task.Checkpoint(ctx, CheckpointRequest{State: json.RawMessage("null")})
							}
							if operation.path == protocol.SuspendPath {
								return Suspend(Suspension{Checkpoint: json.RawMessage("null"), Request: json.RawMessage("null")}), nil
							}
							return Success(json.RawMessage(`{"sum":6}`)), nil
						}},
					}},
					apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
						Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
							requests++
							if request.URL.Path != operation.path {
								t.Errorf("unexpected worker API path %s", request.URL.Path)
							}
							return &http.Response{StatusCode: http.StatusUnauthorized, Body: http.NoBody}, nil
						}),
					}}},
				}
				worker.apiClient.onAuthenticationRejected = func() {
					stopped = true
					cancel()
				}
				worker.executeAssignment(ctx, claimedAssignment{
					definition:        reference,
					window:            ownershipWindow{leaseUntil: started.Add(time.Second), deadline: started.Add(3 * time.Second)},
					heartbeatInterval: 100 * time.Millisecond,
				})
				if !stopped || requests != 1 || time.Since(started) >= time.Second {
					t.Fatalf("401 did not stop the worker promptly: stopped=%t requests=%d elapsed=%s", stopped, requests, time.Since(started))
				}
				if operation.path == protocol.HeartbeatPath {
					<-handlerCancelled
				}
			})
		})
	}
}
