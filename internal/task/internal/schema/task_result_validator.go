package schema

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
)

type Results struct{}

func (Results) ValidateResult(ctx context.Context, rawSchema, rawResult []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	compiled, err := compileSchema(rawSchema)
	if err != nil {
		return nil, fmt.Errorf("compile stored result schema: %w", err)
	}
	result, err := jsondocument.Decode(rawResult)
	if err != nil || compiled.Validate(result) != nil {
		return nil, execution.ErrInvalidResult
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(result)
}
