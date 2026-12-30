package elcapitan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestDefinitionClientRegistrationPreservesKeyAndRequest(t *testing.T) {
	client := newDefinitionTestClient(t)
	var attempts int
	var sent string
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		attempts++
		if request.Method != http.MethodPost || request.URL.Path != "/api/v1/task-definitions" ||
			request.Header.Get("Content-Type") != "application/json" || request.Header.Get("Idempotency-Key") != "original-key" {
			t.Fatalf("unexpected registration request: %v", request)
		}
		raw, err := io.ReadAll(request.Body)
		request.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if attempts == 1 {
			sent = string(raw)
			return nil, io.ErrUnexpectedEOF
		}
		if string(raw) != sent {
			t.Fatalf("retry body changed: %s", raw)
		}
		const encoded = `{"name":"repo.parse","input_schema":{"const":9223372036854775807},"output_schema":true,"default_execution_policy":{"max_attempts":2}}`
		if string(raw) != encoded {
			t.Fatalf("registration body does not match the API contract: %s", raw)
		}
		return definitionTestResponse(http.StatusOK, taskDefinitionVersionReply("definition-version-id", 1, "")), nil
	})
	request := RegisterTaskDefinitionRequest{
		IdempotencyKey: "original-key", Name: "repo.parse",
		InputSchema: json.RawMessage(`{"const":9223372036854775807}`), OutputSchema: json.RawMessage("true"),
		DefaultExecutionPolicy: &TaskDefinitionPolicyOverrides{MaxAttempts: new(2)},
	}
	version, created, err := client.RegisterTaskDefinition(t.Context(), request)
	if err != nil || created || version.ID != "definition-version-id" || version.Version != 1 || attempts != 2 {
		t.Fatalf("unexpected replay result: %+v %t %v", version, created, err)
	}
}

func TestDefinitionClientPathsQueriesAndErrors(t *testing.T) {
	client := newDefinitionTestClient(t)
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.Header.Get("Accept") != "application/json" {
			t.Fatalf("unexpected retrieval request: %v", request)
		}
		switch request.URL.EscapedPath() {
		case "/api/v1/task-definitions":
			if request.URL.RawQuery != "after_name=repo.clone&limit=2" {
				t.Fatalf("unexpected definition cursor: %s", request.URL.RawQuery)
			}
			return definitionTestResponse(http.StatusOK, `{"items":[{"id":"logical","name":"repo.parse","scope":"tenant","latest_version":4}]}`), nil
		case "/api/v1/task-definitions/repo.parse/versions":
			if request.URL.RawQuery != "after_version=3&limit=2" {
				t.Fatalf("unexpected version cursor: %s", request.URL.RawQuery)
			}
			return definitionTestResponse(http.StatusOK, `{"items":[`+taskDefinitionVersionReply("version-4", 4, "")+`],"next_after_version":4}`), nil
		case "/api/v1/task-definitions/repo.parse/versions/4":
			return definitionTestResponse(http.StatusOK, taskDefinitionVersionReply("version-4", 4,
				`,"input_schema":{"const":9223372036854775807},"output_schema":false`)), nil
		case "/api/v1/task-definitions/repo.parse/versions/5":
			return definitionTestResponse(http.StatusOK, `{`), nil
		case "/api/v1/task-definitions/not%2Fa%20name/versions/4":
			return definitionTestResponse(http.StatusBadRequest, `{"error":{"code":"invalid_input","message":"invalid name"}}`), nil
		default:
			t.Fatalf("unexpected path: %s", request.URL.EscapedPath())
			return nil, nil
		}
	})

	page, err := client.ListTaskDefinitions(t.Context(), ListTaskDefinitionsOptions{Limit: 2, AfterName: "repo.clone"})
	if err != nil || len(page.Items) != 1 || page.Items[0].LatestVersion != 4 {
		t.Fatalf("unexpected definition response: %+v, %v", page, err)
	}
	versions, err := client.ListTaskDefinitionVersions(t.Context(), "repo.parse", ListTaskDefinitionVersionsOptions{Limit: 2, AfterVersion: 3})
	if err != nil || len(versions.Items) != 1 || versions.Items[0].Version != 4 || versions.NextAfterVersion != 4 {
		t.Fatalf("unexpected versions response: %+v, %v", versions, err)
	}
	version, err := client.GetTaskDefinitionVersion(t.Context(), "repo.parse", 4, GetTaskDefinitionVersionOptions{})
	if err != nil || version.ID != "version-4" || string(version.InputSchema) != `{"const":9223372036854775807}` || string(version.OutputSchema) != "false" {
		t.Fatalf("unexpected contract response: %+v, %v", version, err)
	}
	_, err = client.GetTaskDefinitionVersion(t.Context(), "not/a name", 4, GetTaskDefinitionVersionOptions{})
	var apiError *APIError
	if !errors.As(err, &apiError) || apiError.StatusCode != 400 || apiError.Code != "invalid_input" || apiError.Message != "invalid name" {
		t.Fatalf("API error details were lost: %v", err)
	}
	if _, err := client.GetTaskDefinitionVersion(t.Context(), "repo.parse", 5, GetTaskDefinitionVersionOptions{}); err == nil {
		t.Fatal("malformed JSON response was accepted")
	}
}

func TestDefinitionClientPropagatesCancellation(t *testing.T) {
	client := newDefinitionTestClient(t)
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		return nil, request.Context().Err()
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := client.ListTaskDefinitions(ctx, ListTaskDefinitionsOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("request cancellation was lost: %v", err)
	}
}

type definitionRoundTripper func(*http.Request) (*http.Response, error)

func (transport definitionRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func newDefinitionTestClient(t *testing.T) *Client {
	t.Helper()
	client, err := NewClient(ClientOptions{Endpoint: "https://localhost/api/", APIKey: "tenant-test-key"})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func definitionTestResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func taskDefinitionVersionReply(id string, version int, extraFields string) string {
	return fmt.Sprintf(`{"id":%q,"name":"repo.parse","scope":"tenant","version":%d,"task_definition_id":"logical",`+
		`"content_hash":%q,"default_execution_policy":%s,"created_at":%q%s}`,
		id, version, strings.Repeat("a", 64), responseTestPolicy, responseTestTimestamp, extraFields)
}

func TestDefinitionClientAuthenticatesAndDoesNotForwardRedirects(t *testing.T) {
	client := newDefinitionTestClient(t)
	const secret = "tenant-test-key"
	var attempts int
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		attempts++
		if request.Header.Get("Authorization") != "Bearer "+secret || request.URL.Query().Get("scope") != "global" {
			t.Fatal("authenticated scoped request was not constructed correctly")
		}
		if attempts == 1 {
			response := definitionTestResponse(http.StatusFound, `{}`)
			response.Header = http.Header{"Location": []string{"https://different.invalid/"}}
			return response, nil
		}
		return definitionTestResponse(http.StatusUnauthorized, `{"error":{"code":"unauthorized","message":"rejected tenant-test-key"}}`), nil
	})
	_, err := client.ListTaskDefinitions(t.Context(), ListTaskDefinitionsOptions{Scope: GlobalScope})
	var apiError *APIError
	if !errors.As(err, &apiError) || apiError.StatusCode != 302 || attempts != 1 {
		t.Fatalf("unexpected redirect outcome: %v", err)
	}
	_, err = client.ListTaskDefinitions(t.Context(), ListTaskDefinitionsOptions{Scope: GlobalScope})
	if !errors.As(err, &apiError) || apiError.Code != "unauthorized" || strings.Contains(err.Error(), secret) {
		t.Fatal("authentication error leaked a credential or lost its API code")
	}
	if _, err := NewClient(ClientOptions{Endpoint: "http://example.invalid", APIKey: secret}); err == nil {
		t.Fatal("client allowed a non-loopback plaintext endpoint")
	}
}
