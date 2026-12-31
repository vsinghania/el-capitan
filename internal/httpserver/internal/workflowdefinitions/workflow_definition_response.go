package workflowdefinitions

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/vsinghania/el-capitan/internal/httpserver/internal/workflowspec"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

type definitionResponse struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	DisplayName   string `json:"display_name,omitempty"`
	LatestVersion int64  `json:"latest_version"`
}

type definitionPageResponse struct {
	Items         []definitionResponse `json:"items"`
	NextAfterName string               `json:"next_after_name,omitempty"`
}

type versionSummaryResponse struct {
	ID                   string    `json:"id"`
	WorkflowDefinitionID string    `json:"workflow_definition_id"`
	Name                 string    `json:"name"`
	DisplayName          string    `json:"display_name,omitempty"`
	Version              int64     `json:"version"`
	ContentHash          string    `json:"content_hash"`
	CreatedAt            time.Time `json:"created_at"`
}

type versionPageResponse struct {
	Items            []versionSummaryResponse `json:"items"`
	NextAfterVersion int64                    `json:"next_after_version,omitempty"`
}

type versionResponse struct {
	versionSummaryResponse
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	Nodes        []nodeResponse  `json:"nodes"`
	Output       json.RawMessage `json:"output"`
}

type nodeResponse struct {
	ID                    string                           `json:"id"`
	Key                   string                           `json:"key"`
	Kind                  string                           `json:"kind"`
	Definition            workflowspec.DefinitionReference `json:"definition"`
	DefinitionVersionID   string                           `json:"definition_version_id"`
	DefinitionContentHash string                           `json:"definition_content_hash"`
	DependsOn             []string                         `json:"depends_on"`
	Input                 json.RawMessage                  `json:"input"`
	Policy                workflowspec.PolicyFields        `json:"execution_policy,omitzero"`
}

func summarize(version workflowdefinition.VersionSummary) versionSummaryResponse {
	return versionSummaryResponse(version)
}

func toVersionResponse(version workflowdefinition.Version) versionResponse {
	nodes := make([]nodeResponse, 0, len(version.Nodes))
	for _, node := range version.Nodes {
		nodes = append(nodes, nodeResponse{
			ID: node.ID, Key: node.Key, Kind: node.Kind, Definition: workflowspec.DefinitionReference(node.Definition),
			DefinitionVersionID: node.DefinitionVersionID, DefinitionContentHash: node.DefinitionContentHash,
			DependsOn: node.DependsOn, Input: json.RawMessage(node.Input),
			Policy: workflowspec.PolicyFields{
				MaxAttempts: node.Policy.MaxAttempts, MaxSuspensions: node.Policy.MaxSuspensions, AttemptTimeoutMS: optionalMilliseconds(node.Policy.AttemptTimeout),
				TaskTimeoutMS: optionalMilliseconds(node.Policy.TaskTimeout),
				RetryBaseMS:   optionalMilliseconds(node.Policy.RetryBase), RetryCapMS: optionalMilliseconds(node.Policy.RetryCap),
			},
		})
	}
	return versionResponse{
		versionSummaryResponse: summarize(version.VersionSummary),
		InputSchema:            version.InputSchema, OutputSchema: version.OutputSchema, Output: json.RawMessage(version.Output), Nodes: nodes,
	}
}

func optionalMilliseconds(duration *time.Duration) *int64 {
	if duration == nil {
		return nil
	}
	milliseconds := duration.Milliseconds()
	return &milliseconds
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}

func writeError(writer http.ResponseWriter, status int, code, message string) {
	writeJSON(writer, status, errorResponse{Error: errorDetail{Code: code, Message: message}})
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}
