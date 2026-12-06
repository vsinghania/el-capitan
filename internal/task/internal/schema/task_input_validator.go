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

// InputValidator owns immutable compiled schemas. Compile before serving requests, never
// inside a persistence transaction or on each submission.
type InputValidator struct {
	schemasByTaskType map[string]*jsonschema.Schema
}

func NewInputValidator(definitions []task.Definition) (*InputValidator, error) {
	schemasByTaskType := make(map[string]*jsonschema.Schema, len(definitions))
	for _, definition := range definitions {
		if _, exists := schemasByTaskType[definition.Type]; exists {
			return nil, errors.New("duplicate input schema type")
		}
		inputSchema, err := compileSchema(definition.InputSchema)
		if err != nil {
			return nil, fmt.Errorf("input schema for %s could not be compiled", definition.Type)
		}
		schemasByTaskType[definition.Type] = inputSchema
	}
	return &InputValidator{schemasByTaskType: schemasByTaskType}, nil
}

func (inputValidator *InputValidator) ValidateInput(ctx context.Context, taskType string, inputJSON []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	inputSchema, found := inputValidator.schemasByTaskType[taskType]
	if !found {
		return job.ErrInvalidRequest
	}
	decodedInput, err := jsondocument.Decode(inputJSON)
	if err != nil {
		return job.ErrInvalidRequest
	}
	if err := inputSchema.Validate(decodedInput); err != nil {
		return job.ErrInvalidRequest
	}
	return ctx.Err()
}

func compileSchema(schemaJSON []byte) (*jsonschema.Schema, error) {
	schemaDocument, err := jsondocument.Decode(schemaJSON)
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.UseLoader(externalResourcesDisabled{})
	const schemaResource = "urn:workflow:input-schema"
	if err := compiler.AddResource(schemaResource, schemaDocument); err != nil {
		return nil, err
	}
	return compiler.Compile(schemaResource)
}
