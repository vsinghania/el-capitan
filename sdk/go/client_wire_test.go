package elcapitan

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/sdk/go/internal/jsondocument"
)

func TestPublicMutationsPreserveWireRequests(t *testing.T) {
	const version = 9007199254740993
	const key = "operation-key"
	definition := DefinitionReference{Scope: GlobalScope, Name: "data.sha256", Version: version}
	policy := &TaskDefinitionPolicyOverrides{MaxSuspensions: new(0), RetryBaseMS: new(int64(0))}
	null := json.RawMessage("null")
	for _, test := range []struct {
		name   string
		path   string
		body   string
		mutate func(*Client) error
	}{
		{
			name: "task submission", path: "/v1/tasks",
			body: `{"definition":{"scope":"global","name":"data.sha256","version":9007199254740993},"input":null,"execution_policy":{"max_suspensions":0,"retry_base_ms":0}}`,
			mutate: func(client *Client) error {
				_, _, err := client.SubmitTask(t.Context(), SubmitTaskRequest{
					IdempotencyKey: key, Definition: definition, Input: null, ExecutionPolicy: policy,
				})
				return err
			},
		},
		{
			name: "task definition", path: "/v1/task-definitions",
			body: `{"name":"define-task","input_schema":true,"output_schema":false,"suspension":{},"default_execution_policy":{"max_suspensions":0,"retry_base_ms":0}}`,
			mutate: func(client *Client) error {
				_, _, err := client.RegisterTaskDefinition(t.Context(), RegisterTaskDefinitionRequest{
					IdempotencyKey: key, Name: "define-task", InputSchema: json.RawMessage("true"),
					OutputSchema: json.RawMessage("false"), Suspension: &SuspensionSchemas{}, DefaultExecutionPolicy: policy,
				})
				return err
			},
		},
		{
			name: "workflow definition", path: "/v1/workflow-definitions",
			body: `{"name":"define-workflow","nodes":[{"key":"hash","kind":"task","definition":{"scope":"global","name":"data.sha256","version":9007199254740993},"input":null}],"output":null}`,
			mutate: func(client *Client) error {
				_, _, err := client.RegisterWorkflowDefinition(t.Context(), RegisterWorkflowDefinitionRequest{
					IdempotencyKey: key, Name: "define-workflow", Output: null,
					Nodes: []WorkflowNode{{Key: "hash", Kind: WorkflowTaskNode, Definition: definition, Input: null}},
				})
				return err
			},
		},
		{
			name: "registered workflow", path: "/v1/workflow-runs",
			body: `{"definition":{"name":"workflow","version":9007199254740993},"input":null}`,
			mutate: func(client *Client) error {
				_, _, err := client.SubmitWorkflow(t.Context(), SubmitWorkflowRequest{
					IdempotencyKey: key, Input: null,
					Definition: &WorkflowDefinitionReference{Name: "workflow", Version: version},
				})
				return err
			},
		},
		{
			name: "inline workflow", path: "/v1/workflow-runs",
			body: `{"inline_definition":{"nodes":[],"output":null},"input":null}`,
			mutate: func(client *Client) error {
				_, _, err := client.SubmitWorkflow(t.Context(), SubmitWorkflowRequest{
					IdempotencyKey: key, Input: null,
					InlineDefinition: &InlineWorkflowDefinition{Nodes: []WorkflowNode{}, Output: null},
				})
				return err
			},
		},
		{
			name: "resume", path: "/v1/tasks/task/suspensions/suspension/resume",
			body: `{"input":null}`,
			mutate: func(client *Client) error {
				_, err := client.ResumeTask(t.Context(), "task", "suspension", ResumeTaskRequest{IdempotencyKey: key, Input: null})
				return err
			},
		},
		{
			name: "terminate", path: "/v1/tasks/task/suspensions/suspension/terminate",
			body: `{"reason":"complete"}`,
			mutate: func(client *Client) error {
				_, err := client.TerminateTaskSuspension(t.Context(), "task", "suspension", TerminateTaskSuspensionRequest{IdempotencyKey: key, Reason: "complete"})
				return err
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := newDefinitionTestClient(t)
			want, err := jsondocument.Canonicalize([]byte(test.body))
			if err != nil {
				t.Fatal(err)
			}
			client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
				defer request.Body.Close()
				body, err := io.ReadAll(request.Body)
				if err != nil {
					t.Fatal(err)
				}
				got, err := jsondocument.Canonicalize(body)
				if err != nil || string(got) != string(want) {
					t.Errorf("unexpected wire document %s, want %s: %v", body, want, err)
				}
				if request.Method != http.MethodPost || request.URL.Path != "/api"+test.path || request.Header.Get("Idempotency-Key") != key {
					t.Errorf("unexpected request %s %s, key %q", request.Method, request.URL.Path, request.Header.Get("Idempotency-Key"))
				}
				return definitionTestResponse(http.StatusBadRequest, "{}"), nil
			})
			var rejection *APIError
			if err := test.mutate(client); !errors.As(err, &rejection) || rejection.StatusCode != http.StatusBadRequest {
				t.Fatalf("expected engine rejection, got %v", err)
			}
		})
	}
}

func TestWorkflowResponsesPreservePresenceAndExactValues(t *testing.T) {
	client := newDefinitionTestClient(t)
	body := `{"items":[]}`
	var query string
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		query = request.URL.RawQuery
		return definitionTestResponse(http.StatusOK, body), nil
	})
	empty, err := client.ListWorkflowRuns(t.Context(), ListWorkflowRunsOptions{})
	if err != nil || empty.Items == nil || len(empty.Items) != 0 {
		t.Fatalf("expected a non-nil empty page, got %+v, %v", empty, err)
	}

	base := fmt.Sprintf(`"id":"run","status":"succeeded","correlation_id":"trace","definition_content_hash":%q,"created_at":%q,"updated_at":%q`,
		strings.Repeat("a", 64), responseTestTimestamp, responseTestTimestamp)
	body = `{"items":[{` + base + `,"definition":{"name":"workflow","version":9007199254740993},"definition_version_id":"version"}],"next_after_id":"run"}`
	page, err := client.ListWorkflowRuns(t.Context(), ListWorkflowRunsOptions{})
	if err != nil || len(page.Items) != 1 || page.Items[0].Definition == nil ||
		page.Items[0].Definition.Version != 9007199254740993 || page.Items[0].FinishedAt != nil ||
		page.Items[0].Status != WorkflowRunSucceeded || page.NextAfterID != "run" {
		t.Fatalf("unexpected workflow page %+v, %v", page, err)
	}
	if page.Items[0].ScheduleID != "" || page.Items[0].ScheduledAt != nil {
		t.Fatalf("manual run carried schedule provenance: %+v", page.Items[0])
	}
	body = `{"items":[{` + base + `,"schedule_id":"daily","scheduled_at":"` + responseTestTimestamp + `"}]}`
	page, err = client.ListWorkflowRuns(t.Context(), ListWorkflowRunsOptions{ScheduleID: "daily"})
	if err != nil || query != "schedule_id=daily" || page.Items[0].ScheduleID != "daily" || page.Items[0].ScheduledAt == nil {
		t.Fatalf("unexpected scheduled runs for %q: %+v, %v", query, page, err)
	}

	body = `{` + base + `,"input":null,"input_schema":true,"output_schema":false,"output":false,"result":null}`
	run, err := client.GetWorkflowRun(t.Context(), "run")
	if err != nil || run.Definition != nil || string(run.Input) != "null" ||
		string(run.Output) != "false" || string(run.Result) != "null" {
		t.Fatalf("unexpected workflow run %+v, %v", run, err)
	}
}
