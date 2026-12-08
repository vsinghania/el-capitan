// Package schema adapts the JSON Schema compiler to the legacy execution path.
package schema

import (
	"context"
	"errors"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	"github.com/vsinghania/workflow-engine/internal/task"
)

func Validate(ctx context.Context, raw []byte) ([]byte, error) {
	canonical, err := jsonschema.Validate(ctx, raw)
	if errors.Is(err, jsonschema.ErrInvalidSchema) {
		return nil, fmt.Errorf("%v: %w", err, task.ErrInvalidSchema)
	}
	return canonical, err
}
