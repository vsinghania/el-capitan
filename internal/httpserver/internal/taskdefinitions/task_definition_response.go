package taskdefinitions

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/vsinghania/el-capitan/internal/taskdefinition"
)

type definitionResponse struct {
	Scope         taskdefinition.Scope `json:"scope"`
	ID            string               `json:"id"`
	Name          string               `json:"name"`
	DisplayName   string               `json:"display_name,omitempty"`
	LatestVersion int64                `json:"latest_version"`
}

func toDefinition(definition taskdefinition.Definition) definitionResponse {
	return definitionResponse{
		Scope: taskdefinition.ScopeOf(definition.Owner), ID: definition.ID, Name: definition.Name,
		DisplayName: definition.DisplayName, LatestVersion: definition.LatestVersion,
	}
}

type definitionPageResponse struct {
	Items         []definitionResponse `json:"items"`
	NextAfterName string               `json:"next_after_name,omitempty"`
}

type policyResponse struct {
	MaxSuspensions   int    `json:"max_suspensions"`
	MaxAttempts      int    `json:"max_attempts"`
	AttemptTimeoutMS int64  `json:"attempt_timeout_ms"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      int64  `json:"retry_base_ms"`
	RetryCapMS       int64  `json:"retry_cap_ms"`
}

type versionSummaryResponse struct {
	Scope            taskdefinition.Scope `json:"scope"`
	ID               string               `json:"id"`
	TaskDefinitionID string               `json:"task_definition_id"`
	Name             string               `json:"name"`
	DisplayName      string               `json:"display_name,omitempty"`
	Version          int64                `json:"version"`
	ContentHash      string               `json:"content_hash"`
	Policy           policyResponse       `json:"default_execution_policy"`
	CreatedAt        time.Time            `json:"created_at"`
}

type versionResponse struct {
	versionSummaryResponse
	InputSchema      json.RawMessage        `json:"input_schema"`
	OutputSchema     json.RawMessage        `json:"output_schema"`
	CheckpointSchema json.RawMessage        `json:"checkpoint_schema,omitempty"`
	Suspension       suspensionSchemaFields `json:"suspension,omitzero"`
}

type versionPageResponse struct {
	Items            []versionSummaryResponse `json:"items"`
	NextAfterVersion int64                    `json:"next_after_version,omitempty"`
}

func toVersionSummary(version taskdefinition.VersionSummary) versionSummaryResponse {
	return versionSummaryResponse{
		Scope:            taskdefinition.ScopeOf(version.Owner),
		ID:               version.ID,
		TaskDefinitionID: version.TaskDefinitionID,
		Name:             version.Name,
		DisplayName:      version.DisplayName,
		Version:          version.Version,
		ContentHash:      version.ContentHash,
		CreatedAt:        version.CreatedAt,
		Policy: policyResponse{
			MaxAttempts:      version.Policy.MaxAttempts,
			MaxSuspensions:   version.Policy.MaxSuspensions,
			AttemptTimeoutMS: version.Policy.AttemptTimeout.Milliseconds(),
			TaskTimeoutMS:    version.Policy.TaskTimeoutMilliseconds(),
			RetryBaseMS:      version.Policy.RetryBase.Milliseconds(),
			RetryCapMS:       version.Policy.RetryCap.Milliseconds(),
		},
	}
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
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
