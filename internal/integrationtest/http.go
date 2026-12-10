//go:build integration

package integrationtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func Request(t *testing.T, ctx context.Context, endpoint, apiKey, method, path string, requestPayload any, expectedStatus int, responseTarget any) {
	t.Helper()
	var requestBody io.Reader
	if requestPayload != nil {
		requestJSON, err := json.Marshal(requestPayload)
		if err != nil {
			t.Fatal(err)
		}
		requestBody = bytes.NewReader(requestJSON)
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint+path, requestBody)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+apiKey)
	}
	ExpectResponse(t, request, expectedStatus, responseTarget)
}

func ExpectResponse(t *testing.T, request *http.Request, expectedStatus int, responseTarget any) {
	t.Helper()
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != expectedStatus {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		t.Fatalf("%s %s returned %d, want %d (%s)", request.Method, request.URL.Path, response.StatusCode, expectedStatus, body)
	}
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	VerifyProtocolResponse(t, request, response.StatusCode, raw)
	if responseTarget != nil {
		if err := json.Unmarshal(raw, responseTarget); err != nil {
			t.Fatal(err)
		}
	}
}

func Await(t *testing.T, ctx context.Context, reason string, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", reason)
		}
	}
}

func CheckAPIError(t *testing.T, err error, status int, code string) {
	t.Helper()
	var apiError *workflow.APIError
	if !errors.As(err, &apiError) || apiError.StatusCode != status || apiError.Code != code {
		t.Fatalf("wanted HTTP %d (%s), got %v", status, code, err)
	}
}

func Client(t *testing.T, endpoint string, apiKey string) *workflow.Client {
	t.Helper()
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: apiKey})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func AwaitCleanup(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	awaitSignal(t, ctx, signal)
}

func awaitSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal("HTTP lifecycle synchronization exceeded its deadline")
	}
}
