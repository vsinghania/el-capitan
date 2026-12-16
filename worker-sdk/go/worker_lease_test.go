package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

func TestOwnershipWindowIgnoresWallClockAndDiscountsResponseDelay(t *testing.T) {
	sentAt := time.Now()
	serverClock := sentAt.Add(24 * time.Hour)
	timing := protocol.LeaseTiming{
		LeaseExpiresAt: serverClock.Add(time.Second), DeadlineAt: serverClock.Add(5 * time.Second),
		LeaseRemainingMS: 1000, DeadlineRemainingMS: 5000,
	}
	window, err := localOwnershipWindow(timing, sentAt)
	if err != nil {
		t.Fatal(err)
	}
	receivedAt := sentAt.Add(1200 * time.Millisecond)
	if !receivedAt.After(window.leaseUntil) || window.deadline.Sub(sentAt) != 5*time.Second {
		t.Fatalf("authority window did not account for request start: %+v", window)
	}
}

func TestHeartbeatDelayUsesCadenceAndRemainingLease(t *testing.T) {
	for _, test := range []struct {
		name      string
		remaining time.Duration
		want      time.Duration
	}{
		{name: "normal cadence", remaining: 9 * time.Second, want: time.Second},
		{name: "short lease", remaining: 6 * time.Millisecond, want: 2 * time.Millisecond},
		{name: "minimum delay", remaining: time.Millisecond, want: time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := heartbeatDelay(time.Second, test.remaining); got != test.want {
				t.Fatalf("heartbeat delay = %s, want %s", got, test.want)
			}
		})
	}
}

func TestOwnershipWindowCanAcceptRenewal(t *testing.T) {
	receivedAt := time.Now()
	for _, test := range []struct {
		name          string
		previousLease time.Duration
		renewedLease  time.Duration
		want          bool
	}{
		{
			name:          "both leases valid",
			previousLease: time.Second,
			renewedLease:  2 * time.Second,
			want:          true,
		},
		{
			name:          "previous lease expired",
			previousLease: -time.Nanosecond,
			renewedLease:  time.Second,
		},
		{
			name:          "renewed lease expired",
			previousLease: time.Second,
			renewedLease:  -time.Nanosecond,
		},
		{
			name:         "previous lease expires at receipt",
			renewedLease: time.Second,
		},
		{
			name:          "renewed lease expires at receipt",
			previousLease: time.Second,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			window := ownershipWindow{leaseUntil: receivedAt.Add(test.previousLease)}
			renewed := ownershipWindow{leaseUntil: receivedAt.Add(test.renewedLease)}
			if got := window.canAcceptRenewal(renewed, receivedAt); got != test.want {
				t.Fatalf("can accept renewal = %t, want %t", got, test.want)
			}
		})
	}
}

type workerTestTransport func(*http.Request) (*http.Response, error)

func (transport workerTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestWorkerCancelsAtLeaseWhenRenewalDelayedOrUnavailable(t *testing.T) {
	for _, test := range []struct {
		name      string
		heartbeat workerTestTransport
	}{
		{"transient", func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(""))}, nil
		}},
		{"delayed", func(request *http.Request) (*http.Response, error) {
			<-request.Context().Done()
			return nil, request.Context().Err()
		}},
		{"stale", func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(""))}, nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var heartbeatCount atomic.Int32
				var completions atomic.Int32
				start := time.Now()
				worker := &Worker{
					options: WorkerOptions{WorkerID: "worker", Handlers: map[DefinitionReference]HandlerRegistration{
						{Scope: TenantScope, Name: "test", Version: 1}: {Handler: func(ctx context.Context, _ Task) (HandlerResult, error) {
							<-ctx.Done()
							expected := start.Add(600 * time.Millisecond)
							if test.name == "stale" {
								expected = start.Add(100 * time.Millisecond)
							}
							if !time.Now().Equal(expected) {
								t.Errorf("handler cancelled at %v, want %v", time.Since(start), expected.Sub(start))
							}
							return Success(json.RawMessage(`{"late":true}`)), nil
						}},
					}},
					apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
						Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
							if request.URL.Path == protocol.HeartbeatPath {
								heartbeatCount.Add(1)
								return test.heartbeat(request)
							}
							completions.Add(1)
							return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
						}),
					}}},
				}
				worker.apiClient.onAuthenticationRejected = func() { t.Error("unexpected authentication rejection") }
				worker.executeAssignment(t.Context(), claimedAssignment{
					definition:        DefinitionReference{Scope: TenantScope, Name: "test", Version: 1},
					window:            ownershipWindow{leaseUntil: start.Add(600 * time.Millisecond), deadline: start.Add(5 * time.Second)},
					heartbeatInterval: 100 * time.Millisecond,
				})
				if heartbeatCount.Load() == 0 || completions.Load() != 0 {
					t.Fatalf("heartbeats = %d, completions = %d", heartbeatCount.Load(), completions.Load())
				}
			})
		})
	}
}

func TestWorkerFailureClassification(t *testing.T) {
	cause := errors.New("private error detail")
	if Permanent(nil) != nil || !errors.Is(Permanent(cause), cause) {
		t.Fatal("permanent errors must preserve the original error")
	}
	errorCodes := []struct {
		err  error
		code string
	}{
		{cause, protocol.RetryableFailure},
		{fmt.Errorf("wrapped: %w", Permanent(cause)), protocol.PermanentFailure},
		{handlerPanic{}, protocol.HandlerPanicked},
	}
	for _, test := range errorCodes {
		if code := handlerFailureCode(test.err); code != test.code {
			t.Errorf("classification %s, want %s", code, test.code)
		}
	}
	if validHandlerResult(json.RawMessage(`{"duplicate":1,"duplicate":2}`)) ||
		validHandlerResult(json.RawMessage(strings.Repeat(" ", protocol.MaxResultBytes+1))) {
		t.Fatal("SDK accepted invalid handler JSON")
	}
}

func TestWorkerKeepsSlotAfterOwnershipLossUntilHandlerReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		wasCancelled := make(chan struct{})
		release := make(chan struct{})
		worker := &Worker{
			options: WorkerOptions{WorkerID: "worker", Handlers: map[DefinitionReference]HandlerRegistration{
				{Scope: TenantScope, Name: "test", Version: 1}: {Handler: func(ctx context.Context, _ Task) (HandlerResult, error) {
					<-ctx.Done()
					close(wasCancelled)
					<-release
					return Success(json.RawMessage(`{"late":true}`)), nil
				}},
			}},
			apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
				Transport: workerTestTransport(func(_ *http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusConflict, Body: http.NoBody}, nil
				}),
			}}},
		}
		slotFreed := make(chan struct{})
		go func() {
			defer close(slotFreed)
			worker.apiClient.onAuthenticationRejected = func() { t.Error("unexpected authentication rejection") }
			worker.executeAssignment(t.Context(), claimedAssignment{
				definition:        DefinitionReference{Scope: TenantScope, Name: "test", Version: 1},
				window:            ownershipWindow{leaseUntil: start.Add(time.Second), deadline: start.Add(time.Second)},
				heartbeatInterval: 100 * time.Millisecond,
			})
		}()
		<-wasCancelled
		synctest.Wait()
		select {
		case <-slotFreed:
			t.Error("worker released a slot while a cancelled handler was still running")
		default:
		}
		close(release)
		<-slotFreed
	})
}

func TestWorkerRenewsWhileRetryingAnUncertainCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var heartbeats atomic.Int32
		var completions []string
		start := time.Now()
		worker := &Worker{
			options: WorkerOptions{WorkerID: "worker", Handlers: map[DefinitionReference]HandlerRegistration{
				{Scope: TenantScope, Name: "test", Version: 1}: {Handler: func(context.Context, Task) (HandlerResult, error) {
					return Success(json.RawMessage(`{"sum":6}`)), nil
				}},
			}},
			apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
				Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
					if request.URL.Path == protocol.HeartbeatPath {
						heartbeats.Add(1)
						timing, err := json.Marshal(protocol.LeaseTiming{
							LeaseExpiresAt: time.Now().Add(500 * time.Millisecond), DeadlineAt: start.Add(5 * time.Second),
							LeaseRemainingMS: 500, DeadlineRemainingMS: time.Until(start.Add(5 * time.Second)).Milliseconds(),
						})
						if err != nil {
							return nil, err
						}
						return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(timing)))}, nil
					}
					body, err := io.ReadAll(request.Body)
					if err != nil {
						return nil, err
					}
					completions = append(completions, string(body))
					if len(completions) == 1 {
						return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
				}),
			}}},
		}
		worker.apiClient.onAuthenticationRejected = func() { t.Error("unexpected authentication rejection") }
		worker.executeAssignment(t.Context(), claimedAssignment{
			definition:        DefinitionReference{Scope: TenantScope, Name: "test", Version: 1},
			window:            ownershipWindow{leaseUntil: start.Add(500 * time.Millisecond), deadline: start.Add(5 * time.Second)},
			heartbeatInterval: 50 * time.Millisecond,
		})
		if heartbeats.Load() == 0 || len(completions) != 2 || completions[0] != completions[1] {
			t.Fatalf("completion retries did not keep the same outcome under renewal: renewals=%d, attempts=%d", heartbeats.Load(), len(completions))
		}
	})
}

func TestWorkerReplaysCommittedCompletionAfterHeartbeatRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		committed := make(chan struct{})
		heartbeatRejected := make(chan struct{})
		reference := DefinitionReference{Scope: TenantScope, Name: "test", Version: 1}
		var deliveries []string
		worker := &Worker{
			options: WorkerOptions{WorkerID: "worker", Handlers: map[DefinitionReference]HandlerRegistration{
				reference: {Handler: func(context.Context, Task) (HandlerResult, error) {
					return Success(json.RawMessage(`{"sum":6}`)), nil
				}},
			}},
			apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
				Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
					if request.URL.Path == protocol.HeartbeatPath {
						<-committed
						close(heartbeatRejected)
						return &http.Response{StatusCode: http.StatusConflict, Body: http.NoBody}, nil
					}
					body, err := io.ReadAll(request.Body)
					if err != nil {
						return nil, err
					}
					deliveries = append(deliveries, string(body))
					if len(deliveries) == 1 {
						close(committed)
						<-heartbeatRejected
						return nil, io.ErrUnexpectedEOF
					}
					return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
				}),
			}}},
		}
		worker.apiClient.onAuthenticationRejected = func() { t.Error("unexpected authentication rejection") }
		worker.executeAssignment(t.Context(), claimedAssignment{
			definition:        reference,
			window:            ownershipWindow{leaseUntil: start.Add(time.Second), deadline: start.Add(2 * time.Second)},
			heartbeatInterval: 20 * time.Millisecond,
		})
		if len(deliveries) != 2 || deliveries[0] != deliveries[1] {
			t.Fatalf("expected replay of one identical committed outcome, got %d deliveries", len(deliveries))
		}
	})
}
