package elcapitan

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"
)

// definitionReply builds a logical definition. Members carries optional fields,
// each followed by a comma.
func definitionReply(name, members string) string {
	return fmt.Sprintf(`{"id":"definition-1",%s"name":%q,"latest_version":3}`, members, name)
}

func TestDefinitionUpdatesSendDocumentedRequestsOnce(t *testing.T) {
	updateTask := func(change DisplayNameChange) func(*Client) (string, error) {
		return func(client *Client) (string, error) {
			definition, err := client.UpdateTaskDefinition(t.Context(), "sum", UpdateTaskDefinitionRequest{DisplayName: change})
			return definition.DisplayName, err
		}
	}
	updateWorkflow := func(change DisplayNameChange) func(*Client) (string, error) {
		return func(client *Client) (string, error) {
			definition, err := client.UpdateWorkflowDefinition(t.Context(), "sum", UpdateWorkflowDefinitionRequest{DisplayName: change})
			return definition.DisplayName, err
		}
	}
	for _, test := range []struct {
		name, path, body, reply, want string
		send                          func(*Client) (string, error)
	}{
		{"set task", "/v1/task-definitions/sum", `{"display_name":"Süm 🚀"}`,
			definitionReply("sum", `"scope":"tenant","display_name":"Süm 🚀",`), "Süm 🚀", updateTask(SetDisplayName("Süm 🚀"))},
		{"clear task", "/v1/task-definitions/sum", `{"display_name":null}`,
			definitionReply("sum", `"scope":"tenant",`), "", updateTask(ClearDisplayName())},
		{"set workflow", "/v1/workflow-definitions/sum", `{"display_name":"Sum"}`,
			definitionReply("sum", `"display_name":"Sum",`), "Sum", updateWorkflow(SetDisplayName("Sum"))},
		{"clear workflow", "/v1/workflow-definitions/sum", `{"display_name":null}`,
			definitionReply("sum", ""), "", updateWorkflow(ClearDisplayName())},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := retryTestClient(t, RetryOptions{MaxRetries: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond})
			client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(request.Body)
				if err != nil || request.Method != http.MethodPatch || request.URL.Path != test.path ||
					request.Header.Get("Idempotency-Key") != "" || string(body) != test.body {
					t.Errorf("unexpected request %s %s: %s, %v", request.Method, request.URL.Path, body, err)
				}
				return definitionTestResponse(http.StatusOK, test.reply), nil
			})
			if name, err := test.send(client); err != nil || name != test.want {
				t.Fatalf("got display name %q, %v", name, err)
			}

			attempts := 0
			client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
				attempts++
				return nil, syscall.ECONNRESET
			})
			var failure *RequestError
			if _, err := test.send(client); !errors.As(err, &failure) || !failure.OutcomeUnknown || attempts != 1 {
				t.Fatalf("lost response made %d attempts: %v", attempts, err)
			}
		})
	}
}

func TestRegistrationsSendOnlySuppliedDisplayNames(t *testing.T) {
	for _, test := range []struct {
		change DisplayNameChange
		want   string
	}{
		{DisplayNameChange{}, ""},
		{SetDisplayName("Sum"), `"Sum"`},
		{ClearDisplayName(), "null"},
	} {
		var bodies []map[string]json.RawMessage
		client := newDefinitionTestClient(t)
		client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
			var body map[string]json.RawMessage
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			bodies = append(bodies, body)
			return definitionTestResponse(http.StatusBadRequest, `{"error":{"code":"invalid_request","message":"rejected"}}`), nil
		})
		null := json.RawMessage("null")
		_, _, taskErr := client.RegisterTaskDefinition(t.Context(), RegisterTaskDefinitionRequest{
			IdempotencyKey: "key", Name: "sum", DisplayName: test.change, InputSchema: null, OutputSchema: null,
		})
		_, _, workflowErr := client.RegisterWorkflowDefinition(t.Context(), RegisterWorkflowDefinitionRequest{
			IdempotencyKey: "key", Name: "sum", DisplayName: test.change, Output: null,
		})
		if taskErr == nil || workflowErr == nil || len(bodies) != 2 {
			t.Fatalf("expected two rejected registrations, got %d: %v, %v", len(bodies), taskErr, workflowErr)
		}
		for _, body := range bodies {
			value, supplied := body["display_name"]
			if supplied != (test.want != "") || string(value) != test.want {
				t.Fatalf("sent display name %s, want %q", value, test.want)
			}
		}
	}
}
