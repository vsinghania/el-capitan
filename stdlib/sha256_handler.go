// Package stdlib provides reusable task contracts and handlers for SDK consumers.
package stdlib

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/vsinghania/workflow-engine"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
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
			MaxAttempts: 1, AttemptTimeoutMS: 5000, RetryBaseMS: 1000, RetryCapMS: 1000,
		},
	}
}

// SHA256 hashes the UTF-8 bytes of the value in the version 1 contract.
func SHA256(ctx context.Context, task workflow.Task) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	decoded, err := jsondocument.Decode(task.Input)
	valueObject, object := decoded.(map[string]any)
	value, valid := valueObject["value"].(string)
	if err != nil || !object || !valid || len(valueObject) != 1 {
		return nil, workflow.Permanent(errors.New("data.sha256 requires a string value"))
	}
	digest := sha256.Sum256([]byte(value))
	return json.Marshal(struct {
		SHA256 string `json:"sha256"`
	}{SHA256: hex.EncodeToString(digest[:])})
}

// SHA256Registration pins the built-in handler to the complete v1 manifest.
func SHA256Registration() (workflow.DefinitionReference, workflow.HandlerRegistration) {
	return workflow.DefinitionReference{Scope: workflow.GlobalScope, Name: "data.sha256", Version: 1},
		workflow.HandlerRegistration{Handler: SHA256, ExpectedContentHash: "e8a6266853b8ca8cf30cabd51d873d209ecfd0d4a07f0d4ed0225a1e0688f778"}
}
