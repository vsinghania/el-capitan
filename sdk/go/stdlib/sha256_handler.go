// Package stdlib provides reusable task contracts and handlers for SDK consumers.
package stdlib

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/vsinghania/el-capitan/sdk/go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/jsondocument"
)

// Manifest pins an executable contract to its expected global definition version.
type Manifest struct {
	Name                   string
	Version                int64
	InputSchema            json.RawMessage
	OutputSchema           json.RawMessage
	DefaultExecutionPolicy elcapitan.TaskDefinitionPolicy
}

func SHA256Manifest() Manifest {
	return Manifest{
		Name: "data.sha256", Version: 1,
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"sha256":{"type":"string","pattern":"^[0-9a-f]{64}$"}},"required":["sha256"],"additionalProperties":false}`),
		DefaultExecutionPolicy: elcapitan.TaskDefinitionPolicy{
			MaxAttempts: 1, MaxSuspensions: 10, AttemptTimeoutMS: 5000, RetryBaseMS: 1000, RetryCapMS: 1000,
		},
	}
}

// SHA256Handler executes the built-in global data.sha256 v1 contract. Its zero
// value is ready to use.
type SHA256Handler struct{}

// Metadata pins the handler to the complete v1 manifest.
func (SHA256Handler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{
		Definition:          elcapitan.DefinitionReference{Scope: elcapitan.GlobalScope, Name: "data.sha256", Version: 1},
		ExpectedContentHash: "e09bface94a04f66ae7ca77093f1defc798925638b83b52f135208f3a94bee7f",
	}
}

// Execute hashes the UTF-8 bytes of the value.
func (SHA256Handler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	if err := ctx.Err(); err != nil {
		return elcapitan.HandlerResult{}, err
	}
	decoded, err := jsondocument.Decode(task.Input)
	valueObject, object := decoded.(map[string]any)
	value, valid := valueObject["value"].(string)
	if err != nil || !object || !valid || len(valueObject) != 1 {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("data.sha256 requires a string value"))
	}
	digest := sha256.Sum256([]byte(value))
	output, err := json.Marshal(struct {
		SHA256 string `json:"sha256"`
	}{SHA256: hex.EncodeToString(digest[:])})
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Success(output), nil
}
