package schema

import (
	"context"
	"errors"
	"fmt"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task"
)

// Inputs owns immutable compiled schemas. Compile before serving requests, never
// inside a persistence transaction or on each submission.
type Inputs struct {
	schemas map[string]*jsonschema.Schema
}

func NewInputs(definitions []task.Definition) (*Inputs, error) {
	compiled := make(map[string]*jsonschema.Schema, len(definitions))
	for _, definition := range definitions {
		if _, exists := compiled[definition.Type]; exists {
			return nil, errors.New("duplicate input schema type")
		}
		document, err := jsondocument.Decode(definition.InputSchema)
		if err != nil {
			return nil, fmt.Errorf("input schema for %s is invalid", definition.Type)
		}
		compiler := jsonschema.NewCompiler()
		compiler.DefaultDraft(jsonschema.Draft2020)
		compiler.UseLoader(externalResourcesDisabled{})
		const resource = "urn:workflow:input-schema"
		if err := compiler.AddResource(resource, document); err != nil {
			return nil, fmt.Errorf("input schema for %s is invalid", definition.Type)
		}
		inputSchema, err := compiler.Compile(resource)
		if err != nil {
			return nil, fmt.Errorf("input schema for %s could not be compiled", definition.Type)
		}
		compiled[definition.Type] = inputSchema
	}
	return &Inputs{schemas: compiled}, nil
}

func (inputs *Inputs) ValidateInput(ctx context.Context, taskType string, raw []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	compiled, found := inputs.schemas[taskType]
	if !found {
		return job.ErrInvalidRequest
	}
	document, err := jsondocument.Decode(raw)
	if err != nil {
		return job.ErrInvalidRequest
	}
	if err := compiled.Validate(document); err != nil {
		return job.ErrInvalidRequest
	}
	return ctx.Err()
}
