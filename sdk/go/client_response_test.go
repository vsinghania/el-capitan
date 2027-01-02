package elcapitan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
)

const (
	responseTestPolicy    = `{"max_attempts":1,"max_suspensions":0,"attempt_timeout_ms":1000,"retry_base_ms":1,"retry_cap_ms":1}`
	responseTestTimestamp = "2026-12-13T00:00:00.123456789Z"
)

func submittedTaskReply(id string) string {
	return fmt.Sprintf(`{"id":%q,"definition":{"scope":"tenant","name":"sum","version":1},`+
		`"definition_version_id":"version-1","correlation_id":"original-trace","status":"queued","attempt_count":0,`+
		`"execution_policy":%s,"created_at":%q,"updated_at":%q,"checkpoint_revision":0,`+
		`"failure_count":0,"suspension_count":0,"has_pending_resume":false,"input":null}`,
		id, responseTestPolicy, responseTestTimestamp, responseTestTimestamp)
}

func TestPublicClientRejectsSharedMalformedResponses(t *testing.T) {
	data, err := os.ReadFile("../../api/fixtures/public-http-responses-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures []struct {
		Name      string          `json:"name"`
		Operation string          `json:"operation"`
		Status    int             `json:"status"`
		Body      json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range fixtures {
		t.Run(fixture.Name, func(t *testing.T) {
			calls := 0
			client := newDefinitionTestClient(t)
			client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
				calls++
				return definitionTestResponse(fixture.Status, string(fixture.Body)), nil
			})
			err := publicResponseOperation(t, t.Context(), client, fixture.Operation)
			var failure *RequestError
			if !errors.As(err, &failure) || failure.Attempts != 1 ||
				failure.OutcomeUnknown != publicMutation(fixture.Operation) || calls != 1 {
				t.Fatalf("expected one malformed response failure; calls=%d, error=%v, diagnostic=%+v", calls, err, failure)
			}
		})
	}
}

func TestPublicClientRejectsMismatchedMutationResponses(t *testing.T) {
	run := fmt.Sprintf(`{"id":"run-1","definition":{"name":"sum","version":1},"definition_version_id":"version-1",`+
		`"status":"running","definition_content_hash":%q,"correlation_id":"trace","created_at":%q,"updated_at":%q}`,
		strings.Repeat("a", 64), responseTestTimestamp, responseTestTimestamp)
	for _, example := range []struct {
		name, operation, body string
	}{
		{"unrelated task definition", "submitTask", strings.Replace(submittedTaskReply("task-1"), `"version":1`, `"version":2`, 1)},
		{"missing submitted input", "submitTask", strings.Replace(submittedTaskReply("task-1"), `,"input":null`, "", 1)},
		{"task belongs to a workflow", "submitTask", strings.Replace(submittedTaskReply("task-1"), `"input":null`, `"workflow_run_id":"run-1","input":null`, 1)},
		{"duplicate identity", "submitTask", strings.Replace(submittedTaskReply("task-1"), `"input":null`, `"id":"task-2","input":null`, 1)},
		{"unrelated task registration", "registerTaskDefinition", taskDefinitionVersionReply("version-1", 1, "")},
		{"unrelated workflow registration", "registerWorkflowDefinition", fmt.Sprintf(`{"id":"version-1","workflow_definition_id":"definition-1","name":"other","version":1,"content_hash":%q,"created_at":%q}`, strings.Repeat("a", 64), responseTestTimestamp)},
		{"unrelated updated task definition", "updateTaskDefinition", definitionReply("other", `"scope":"tenant",`)},
		{"updated global task definition", "updateTaskDefinition", definitionReply("sum", `"scope":"global",`)},
		{"unrelated updated workflow definition", "updateWorkflowDefinition", definitionReply("other", "")},
		{"unrelated workflow definition", "submitWorkflow", strings.Replace(run, `"name":"sum"`, `"name":"other"`, 1)},
		{"missing registered version identity", "submitWorkflow", strings.Replace(run, `,"definition_version_id":"version-1"`, "", 1)},
		{"unrelated suspension", "resumeTaskSuspension", `{"suspension_id":"different","status":"resumed","dispatch_id":"dispatch-1"}`},
		{"resume without dispatch", "resumeTaskSuspension", `{"suspension_id":"suspension-1","status":"resumed"}`},
		{"schedule of another workflow", "createSchedule", scheduleReply("schedule-1", ScheduleActive, `"definition":{"name":"other"},"type":"cron"`)},
		{"schedule of another type", "createSchedule", scheduleReply("schedule-1", ScheduleActive, `"definition":{"name":"sum"},"type":"interval"`)},
		{"unrelated updated schedule", "updateSchedule", scheduleReply("different", ScheduleActive, cronReplyMembers)},
		{"unrelated paused schedule", "pauseSchedule", scheduleReply("different", SchedulePaused, cronReplyMembers)},
		{"unrelated resumed schedule", "resumeSchedule", scheduleReply("different", ScheduleActive, cronReplyMembers)},
		{"active schedule after pause", "pauseSchedule", scheduleReply("schedule-1", ScheduleActive, cronReplyMembers)},
		{"paused schedule after resume", "resumeSchedule", scheduleReply("schedule-1", SchedulePaused, cronReplyMembers)},
		{"expired schedule after resume", "resumeSchedule", scheduleReply("schedule-1", ScheduleExpired, cronReplyMembers)},
		{"completed schedule after resume", "resumeSchedule", scheduleReply("schedule-1", ScheduleCompleted, onceReplyMembers+`,"last_run_id":"run"`)},
		{"wrong suspension status", "terminateTaskSuspension", `{"suspension_id":"suspension-1","status":"resumed","dispatch_id":"dispatch-1"}`},
	} {
		t.Run(example.name, func(t *testing.T) {
			client := newDefinitionTestClient(t)
			client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
				return definitionTestResponse(http.StatusOK, example.body), nil
			})
			var failure *RequestError
			if err := publicResponseOperation(t, t.Context(), client, example.operation); !errors.As(err, &failure) || !failure.OutcomeUnknown || failure.Attempts != 1 {
				t.Fatalf("expected an uncertain mutation outcome, got %v", err)
			}
		})
	}
}

func TestPublicClientAcceptsAdditiveFieldsAndNullPayload(t *testing.T) {
	client := newDefinitionTestClient(t)
	client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
		body := strings.Replace(submittedTaskReply("task-1"), `"checkpoint_revision":0,`,
			`"ID":"unknown-field","new_field":{},"checkpoint_revision":9223372036854775807,`, 1)
		return definitionTestResponse(http.StatusOK, body), nil
	})
	task, created, err := client.SubmitTask(t.Context(), SubmitTaskRequest{
		IdempotencyKey: "operation-key", CorrelationID: "new-trace",
		Definition: DefinitionReference{Name: "sum", Version: 1}, Input: json.RawMessage("null"),
	})
	if err != nil || created || task.ID != "task-1" || task.CorrelationID != "original-trace" ||
		string(task.Input) != "null" || task.CheckpointRevision != 9223372036854775807 {
		t.Fatalf("expected original replay identity and exact values, got %+v, created=%t, err=%v", task, created, err)
	}
}

func publicMutation(operation string) bool {
	return !strings.HasPrefix(operation, "list") && !strings.HasPrefix(operation, "get")
}

func publicResponseOperation(t *testing.T, ctx context.Context, client *Client, operation string) error {
	t.Helper()
	null := json.RawMessage("null")
	const key = "operation-key"
	switch operation {
	case "submitTask":
		_, _, err := client.SubmitTask(ctx, SubmitTaskRequest{
			IdempotencyKey: key, Definition: DefinitionReference{Name: "sum", Version: 1}, Input: null,
		})
		return err
	case "registerTaskDefinition":
		_, _, err := client.RegisterTaskDefinition(ctx, RegisterTaskDefinitionRequest{
			IdempotencyKey: key, Name: "sum", InputSchema: json.RawMessage("true"), OutputSchema: json.RawMessage("true"),
		})
		return err
	case "registerWorkflowDefinition":
		_, _, err := client.RegisterWorkflowDefinition(ctx, RegisterWorkflowDefinitionRequest{
			IdempotencyKey: key, Name: "sum", Output: null,
		})
		return err
	case "updateTaskDefinition":
		_, err := client.UpdateTaskDefinition(ctx, "sum", UpdateTaskDefinitionRequest{DisplayName: SetDisplayName("Sum")})
		return err
	case "updateWorkflowDefinition":
		_, err := client.UpdateWorkflowDefinition(ctx, "sum", UpdateWorkflowDefinitionRequest{DisplayName: ClearDisplayName()})
		return err
	case "submitWorkflow":
		_, _, err := client.SubmitWorkflow(ctx, SubmitWorkflowRequest{
			IdempotencyKey: key, Definition: &WorkflowDefinitionReference{Name: "sum", Version: 1}, Input: null,
		})
		return err
	case "resumeTaskSuspension":
		_, err := client.ResumeTask(ctx, "task-1", "suspension-1", ResumeTaskRequest{IdempotencyKey: key, Input: null})
		return err
	case "terminateTaskSuspension":
		_, err := client.TerminateTaskSuspension(ctx, "task-1", "suspension-1", TerminateTaskSuspensionRequest{IdempotencyKey: key, Reason: "done"})
		return err
	case "listTasks":
		_, err := client.ListTasks(ctx, ListTasksOptions{})
		return err
	case "createSchedule":
		_, _, err := client.CreateSchedule(ctx, CreateScheduleRequest{
			IdempotencyKey: key, Name: "daily", Type: CronSchedule, CronExpression: "0 9 * * *",
			Definition: ScheduleDefinitionReference{Name: "sum"}, Input: null,
		})
		return err
	case "updateSchedule":
		_, err := client.UpdateSchedule(ctx, "schedule-1", UpdateScheduleRequest{Name: "daily"})
		return err
	case "pauseSchedule":
		_, err := client.PauseSchedule(ctx, "schedule-1")
		return err
	case "resumeSchedule":
		_, err := client.ResumeSchedule(ctx, "schedule-1")
		return err
	case "getSchedule":
		_, err := client.GetSchedule(ctx, "schedule-1")
		return err
	case "getCurrentTenant":
		_, err := client.GetCurrentTenant(ctx)
		return err
	case "getBrokerCredentials":
		_, err := client.GetBrokerCredentials(ctx)
		return err
	case "listSchedules":
		_, err := client.ListSchedules(ctx, ListSchedulesOptions{})
		return err
	default:
		t.Fatalf("unknown fixture operation %q", operation)
		return nil
	}
}
