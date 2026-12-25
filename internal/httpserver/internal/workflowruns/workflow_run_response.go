package workflowruns

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type runSummaryResponse struct {
	ID                    string               `json:"id"`
	Definition            *definitionReference `json:"definition,omitempty"`
	DefinitionVersionID   string               `json:"definition_version_id,omitempty"`
	DefinitionContentHash string               `json:"definition_content_hash"`
	Status                workflowrun.Status   `json:"status"`
	CorrelationID         string               `json:"correlation_id"`
	ErrorCode             string               `json:"error_code,omitempty"`
	CreatedAt             time.Time            `json:"created_at"`
	UpdatedAt             time.Time            `json:"updated_at"`
	FinishedAt            *time.Time           `json:"finished_at,omitempty"`
	ScheduleID            string               `json:"schedule_id,omitempty"`
	ScheduledAt           *time.Time           `json:"scheduled_at,omitempty"`
}

type runResponse struct {
	runSummaryResponse
	Input        json.RawMessage `json:"input"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	Output       json.RawMessage `json:"output"`
	Result       json.RawMessage `json:"result,omitempty"`
}

type runPageResponse struct {
	Items       []runSummaryResponse `json:"items"`
	NextAfterID string               `json:"next_after_id,omitempty"`
}

type nodeResponse struct {
	ID        string          `json:"id"`
	Key       string          `json:"key"`
	Kind      string          `json:"kind"`
	TaskID    string          `json:"task_id"`
	Status    task.Status     `json:"status"`
	DependsOn []string        `json:"depends_on"`
	Input     json.RawMessage `json:"input,omitempty"`
}

type nodePageResponse struct {
	Items        []nodeResponse `json:"items"`
	NextAfterKey string         `json:"next_after_key,omitempty"`
}

func summarize(run workflowrun.Summary) runSummaryResponse {
	response := runSummaryResponse{
		ID: run.ID, Definition: (*definitionReference)(run.Definition), DefinitionVersionID: run.DefinitionVersionID,
		DefinitionContentHash: run.DefinitionContentHash, Status: run.Status, CorrelationID: run.CorrelationID,
		ErrorCode: run.ErrorCode, CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, FinishedAt: run.FinishedAt,
	}
	if run.Schedule != nil {
		response.ScheduleID, response.ScheduledAt = run.Schedule.ScheduleID, &run.Schedule.ScheduledAt
	}
	return response
}

func describeNode(node workflowrun.Node) nodeResponse {
	return nodeResponse{
		ID: node.ID, Key: node.Key, Kind: node.Kind, TaskID: node.TaskID, Status: node.Status,
		DependsOn: node.DependsOn, Input: json.RawMessage(node.Input),
	}
}

func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}
