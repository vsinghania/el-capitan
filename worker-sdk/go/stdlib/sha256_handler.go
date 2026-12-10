// Package stdlib provides reusable task contracts and handlers for SDK consumers.
package stdlib

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/vsinghania/workflow-engine/worker-sdk/go"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/jsondocument"
)

// Manifest pins an executable contract to its expected global definition version.
type Manifest struct {
	Name                   string
	Version                int64
	InputSchema            json.RawMessage
	OutputSchema           json.RawMessage
	DefaultExecutionPolicy workflow.TaskDefinitionPolicy
}

func SHA256Manifest() Manifest {
	return Manifest{
		Name: "data.sha256", Version: 1,
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"sha256":{"type":"string","pattern":"^[0-9a-f]{64}$"}},"required":["sha256"],"additionalProperties":false}`),
		DefaultExecutionPolicy: workflow.TaskDefinitionPolicy{
			MaxAttempts: 1, MaxSuspensions: 10, AttemptTimeoutMS: 5000, RetryBaseMS: 1000, RetryCapMS: 1000,
		},
	}
}

// SHA256 hashes the UTF-8 bytes of the value in the version 1 contract.
func SHA256(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	if err := ctx.Err(); err != nil {
		return workflow.HandlerResult{}, err
	}
	decoded, err := jsondocument.Decode(task.Input)
	valueObject, object := decoded.(map[string]any)
	value, valid := valueObject["value"].(string)
	if err != nil || !object || !valid || len(valueObject) != 1 {
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("data.sha256 requires a string value"))
	}
	digest := sha256.Sum256([]byte(value))
	output, err := json.Marshal(struct {
		SHA256 string `json:"sha256"`
	}{SHA256: hex.EncodeToString(digest[:])})
	if err != nil {
		return workflow.HandlerResult{}, err
	}
	return workflow.Success(output), nil
}

// SHA256Registration pins the built-in handler to the complete v1 manifest.
func SHA256Registration() (workflow.DefinitionReference, workflow.HandlerRegistration) {
	return workflow.DefinitionReference{Scope: workflow.GlobalScope, Name: "data.sha256", Version: 1},
		workflow.HandlerRegistration{Handler: SHA256, ExpectedContentHash: "e09bface94a04f66ae7ca77093f1defc798925638b83b52f135208f3a94bee7f"}
}
