package schema

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
)

type ResultValidator struct{}

func (ResultValidator) ValidateResult(ctx context.Context, outputSchemaJSON, resultJSON []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	compiledOutputSchema, err := compileSchema(outputSchemaJSON)
	if err != nil {
		return nil, fmt.Errorf("compile stored result schema: %w", err)
	}
	decodedResult, err := jsondocument.Decode(resultJSON)
	if err != nil || compiledOutputSchema.Validate(decodedResult) != nil {
		return nil, execution.ErrInvalidResult
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(decodedResult)
}
