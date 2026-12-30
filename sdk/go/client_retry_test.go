package elcapitan

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"syscall"
	"testing"
	"time"
)

func TestPublicRetryPolicyContract(t *testing.T) {
	raw, err := os.ReadFile("../../api/fixtures/http-retry-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		RetryableStatus []int   `json:"retryable_statuses"`
		TerminalStatus  []int   `json:"terminal_statuses"`
		Ceilings        []int64 `json:"delay_ceiling_ms"`
		RetryAfter      []struct {
			Header string `json:"header"`
			Delay  int64  `json:"delay_ms"`
		} `json:"retry_after"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, status := range fixture.RetryableStatus {
		if !retryableClientStatus(status) {
			t.Errorf("expected HTTP %d to be retryable", status)
		}
	}
	for _, status := range fixture.TerminalStatus {
		if retryableClientStatus(status) {
			t.Errorf("unexpected retryable HTTP %d", status)
		}
	}
	policy, err := newClientRetryPolicy(ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for index, ceiling := range fixture.Ceilings {
		low := policy.delay(index, func(int64) int64 { return 0 })
		high := policy.delay(index, func(max int64) int64 { return max - 1 })
		if low != 0 || high.Milliseconds() != ceiling {
			t.Errorf("retry %d: got jitter bounds %s to %s", index, low, high)
		}
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, example := range fixture.RetryAfter {
		if delay := retryAfterDelay(example.Header, now); delay.Milliseconds() != example.Delay {
			t.Errorf("%q: %v, want %dms", example.Header, delay, example.Delay)
		}
	}
}

func TestPublicClientRetriesInterruptedResponsesWithExactSnapshot(t *testing.T) {
	client := retryTestClient(t, RetryOptions{MaxRetries: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond})
	payload := json.RawMessage(`{"original":9223372036854775807}`)
	attempts := 0
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		attempts++
		raw, err := io.ReadAll(request.Body)
		request.Body.Close()
		if err != nil || string(raw) != `{"definition":{"name":"sum","version":1},"input":{"original":9223372036854775807}}` ||
			request.Header.Get("Idempotency-Key") != "one-operation" || request.Header.Get("X-Correlation-ID") != "trace" ||
			request.URL.Path != "/v1/tasks" {
			t.Fatalf("unexpected captured request %s: %s, %v", request.URL, raw, err)
		}
		switch attempts {
		case 1:
			payload[2] = 'X'
			response := definitionTestResponse(http.StatusAccepted, "")
			response.Body = io.NopCloser(interruptedBody{})
			return response, nil
		case 2:
			return definitionTestResponse(http.StatusServiceUnavailable, `{"error":{"code":"unavailable","message":"temporary"}}`), nil
		default:
			return definitionTestResponse(http.StatusOK, submittedTaskReply("retained-id")), nil
		}
	})
	task, created, err := client.SubmitTask(t.Context(), SubmitTaskRequest{
		IdempotencyKey: "one-operation", CorrelationID: "trace",
		Definition: DefinitionReference{Name: "sum", Version: 1}, Input: payload,
	})
	if err != nil || created || task.ID != "retained-id" || attempts != 3 {
		t.Fatalf("unexpected retry result: %+v, %t, attempts=%d: %v", task, created, attempts, err)
	}
}

type interruptedBody struct{}

func (interruptedBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestPublicClientRetryDiagnosticsAndExclusions(t *testing.T) {
	for _, example := range []struct {
		name, response                string
		status, retries, wantAttempts int
		retryAfter                    string
		failure                       error
		replay                        replayClass
		unknown                       bool
	}{
		{name: "exhausted", status: 503, retries: 2, wantAttempts: 3, replay: replayMutation, unknown: true},
		{name: "disabled", failure: syscall.ECONNRESET, wantAttempts: 1, replay: replayMutation, unknown: true},
		{name: "network exhausted", failure: io.ErrUnexpectedEOF, retries: 2, wantAttempts: 3, replay: replayMutation, unknown: true},
		{name: "non replayable", status: 503, retries: 2, wantAttempts: 1, replay: replayNever, unknown: true},
		{name: "retry after outside budget", status: 429, retryAfter: "300", retries: 2, wantAttempts: 1, replay: replayMutation},
		{name: "invalid complete success", status: 200, response: "{", retries: 2, wantAttempts: 1, replay: replayMutation, unknown: true},
		{name: "authentication", status: 401, retries: 2, wantAttempts: 1, replay: replayMutation},
		{name: "redirect", status: 307, retries: 2, wantAttempts: 1, replay: replayMutation},
		{name: "certificate", failure: &tls.CertificateVerificationError{Err: errors.New("bad certificate")}, retries: 2, wantAttempts: 1, replay: replayMutation},
	} {
		t.Run(example.name, func(t *testing.T) {
			client := retryTestClient(t, RetryOptions{MaxRetries: example.retries, InitialBackoff: time.Millisecond})
			attempts := 0
			client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
				attempts++
				request.Body.Close()
				if example.failure != nil {
					return nil, example.failure
				}
				response := definitionTestResponse(example.status, example.response)
				if example.retryAfter != "" {
					response.Header = http.Header{"Retry-After": []string{example.retryAfter}}
				}
				return response, nil
			})
			ctx, cancel := context.WithTimeout(t.Context(), client.retry.operationTimeout)
			defer cancel()
			request, err := client.newMutationRequest(ctx, tasksPath, []byte("{}"), "operation-key")
			if err != nil {
				t.Fatal(err)
			}
			var target TaskExecution
			_, err = client.send(request, example.replay, func(body []byte) error {
				return decodePublicResponse(body, &target)
			}, defaultResponseLimit, http.StatusOK)
			var diagnostic *RequestError
			if !errors.As(err, &diagnostic) || diagnostic.Attempts != example.wantAttempts ||
				attempts != example.wantAttempts || diagnostic.OutcomeUnknown != example.unknown {
				t.Fatalf("attempts=%d, diagnostic=%+v, error=%v", attempts, diagnostic, err)
			}
			if example.failure != nil && !errors.Is(err, example.failure) {
				t.Fatalf("error lost its identity: %v", err)
			}
			if example.status >= 300 {
				var api *APIError
				if !errors.As(err, &api) || api.StatusCode != example.status {
					t.Fatalf("API error changed: %v", err)
				}
			}
		})
	}
}

func TestPublicClientCancellationAndAttemptDeadline(t *testing.T) {
	t.Run("caller deadline interrupts request", func(t *testing.T) {
		client := retryTestClient(t, RetryOptions{MaxRetries: 2})
		attempts := 0
		client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
			attempts++
			<-request.Context().Done()
			return nil, request.Context().Err()
		})
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if _, err := client.GetTask(ctx, "task"); !errors.Is(err, context.DeadlineExceeded) || attempts != 1 {
			t.Fatalf("caller deadline lost: attempts=%d err=%v", attempts, err)
		}
	})
	t.Run("attempt timeout retries", func(t *testing.T) {
		client := retryTestClient(t, RetryOptions{MaxRetries: 2, InitialBackoff: time.Millisecond})
		client.httpClient.Timeout = 20 * time.Millisecond
		attempts := 0
		client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				<-request.Context().Done()
				return nil, request.Context().Err()
			}
			return definitionTestResponse(http.StatusOK, submittedTaskReply("recovered")), nil
		})
		if task, err := client.GetTask(t.Context(), "task"); err != nil || attempts != 2 || task.ID != "recovered" {
			t.Fatalf("attempt timeout did not recover: task=%v attempts=%d err=%v", task.ID, attempts, err)
		}
	})
	t.Run("cancellation interrupts Retry-After", func(t *testing.T) {
		client := retryTestClient(t, RetryOptions{MaxRetries: 2})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan struct{})
		attempts := 0
		client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
			attempts++
			close(started)
			response := definitionTestResponse(http.StatusServiceUnavailable, "")
			response.Header = http.Header{"Retry-After": []string{"10"}}
			return response, nil
		})
		finished := make(chan error, 1)
		go func() { _, err := client.GetTask(ctx, "task"); finished <- err }()
		<-started
		cancel()
		select {
		case err := <-finished:
			if !errors.Is(err, context.Canceled) || attempts != 1 {
				t.Fatalf("cancellation lost: attempts=%d err=%v", attempts, err)
			}
		case <-time.After(time.Second):
			t.Fatal("client did not stop when cancelled")
		}
	})
}

func retryTestClient(t *testing.T, retry RetryOptions) *Client {
	t.Helper()
	client, err := NewClient(ClientOptions{Endpoint: "http://localhost", APIKey: "tenant-key", Retry: &retry})
	if err != nil {
		t.Fatal(err)
	}
	return client
}
