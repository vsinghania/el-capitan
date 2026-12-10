package workflow

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/jsondocument"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

func TestClientWireRequestsPreservePublicJSON(t *testing.T) {
	definition := DefinitionReference{Scope: GlobalScope, Name: "data.sha256", Version: 9007199254740993}
	policy := &TaskDefinitionPolicyOverrides{MaxSuspensions: new(0), RetryBaseMS: new(int64(0))}
	null := json.RawMessage("null")
	task := SubmitTaskRequest{
		IdempotencyKey: "task-key", CorrelationID: "task-correlation",
		Definition: definition, Input: null, ExecutionPolicy: policy,
	}
	taskDefinition := RegisterTaskDefinitionRequest{
		IdempotencyKey: "definition-key", Name: "define-task",
		InputSchema: json.RawMessage("true"), OutputSchema: json.RawMessage("false"),
		Suspension: &SuspensionSchemas{}, DefaultExecutionPolicy: policy,
	}
	workflowDefinition := RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "workflow-key", Name: "define-workflow", Output: null,
		Nodes: []WorkflowNode{{Key: "hash", Kind: WorkflowTaskNode, Definition: definition, Input: null}},
	}
	registered := SubmitWorkflowRequest{
		IdempotencyKey: "run-key", CorrelationID: "run-correlation", Input: null,
		Definition: &WorkflowDefinitionReference{Name: "workflow", Version: definition.Version},
	}
	inline := SubmitWorkflowRequest{
		Input: null, InlineDefinition: &InlineWorkflowDefinition{Nodes: []WorkflowNode{}, Output: null},
	}
	resume := ResumeTaskRequest{IdempotencyKey: "resume-key", Input: null}
	terminate := TerminateTaskSuspensionRequest{IdempotencyKey: "terminate-key", Reason: "complete"}
	for _, test := range []struct {
		name         string
		public, wire any
	}{
		{"task submission", task, taskSubmissionWire(task)},
		{"task definition", taskDefinition, taskDefinitionRegistrationWire(taskDefinition)},
		{"workflow definition", workflowDefinition, workflowDefinitionRegistrationWire(workflowDefinition)},
		{"registered workflow", registered, workflowSubmissionWire(registered)},
		{"inline workflow", inline, workflowSubmissionWire(inline)},
		{"resume", resume, protocol.ResumeSuspensionRequest{Input: resume.Input}},
		{"terminate", terminate, protocol.TerminateSuspensionRequest{Reason: terminate.Reason}},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := canonicalClientJSON(t, test.public)
			if got := canonicalClientJSON(t, test.wire); got != want {
				t.Fatalf("wire document changed: got %s, want %s", got, want)
			}
		})
	}
}

func TestClientWireResponsesPreservePublicValues(t *testing.T) {
	for _, raw := range []string{
		`{"items":[{"id":"run","status":"succeeded","definition":{"name":"workflow","version":9007199254740993},"finished_at":null}]}`,
		`{"items":[]}`,
		`{"items":null}`,
		`{}`,
	} {
		var wire protocol.WorkflowRunPage
		var want WorkflowRunPage
		for _, target := range []any{&wire, &want} {
			if err := json.Unmarshal([]byte(raw), target); err != nil {
				t.Fatal(err)
			}
		}
		got := WorkflowRunPage{Items: mapWireItems(wire.Items, workflowRunSummaryFromWire), NextAfterID: wire.NextAfterID}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("response %s changed: got %#v, want %#v", raw, got, want)
		}
	}

	raw := []byte(`{"input":null,"output":false,"result":null,"status":"succeeded"}`)
	var wire protocol.WorkflowRun
	var want WorkflowRun
	for _, target := range []any{&wire, &want} {
		if err := json.Unmarshal(raw, target); err != nil {
			t.Fatal(err)
		}
	}
	if got := workflowRunFromWire(wire); !reflect.DeepEqual(got, want) {
		t.Fatalf("workflow inspection changed: got %#v, want %#v", got, want)
	}
}

func canonicalClientJSON(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := jsondocument.Canonicalize(raw)
	if err != nil {
		t.Fatal(err)
	}
	return string(canonical)
}
