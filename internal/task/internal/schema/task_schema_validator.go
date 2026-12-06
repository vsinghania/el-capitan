// Package schema adapts the JSON Schema compiler to the catalog validation port.
package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task"
)

const dialect = "https://json-schema.org/draft/2020-12/schema"

type externalResourcesDisabled struct{}

func (externalResourcesDisabled) Load(string) (any, error) {
	return nil, errors.New("external schema resources are disabled")
}

// Validate returns canonical JSON after validating a Draft 2020-12 document.
// Compilation is local; internal references are supported, network/file loading
// is disabled, and errors omit schema contents.
func Validate(ctx context.Context, raw []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	document, err := jsondocument.Decode(raw)
	if err != nil {
		return nil, fmt.Errorf("malformed schema document: %w", task.ErrInvalidSchema)
	}

	if object, ok := document.(map[string]any); ok {
		if declared, exists := object["$schema"]; exists && declared != dialect {
			return nil, fmt.Errorf("only Draft 2020-12 is supported: %w", task.ErrInvalidSchema)
		}
	}

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.UseLoader(externalResourcesDisabled{})

	const resource = "urn:workflow:task-schema"
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, fmt.Errorf("unsupported schema document: %w", task.ErrInvalidSchema)
	}

	if _, err := compiler.Compile(resource); err != nil {
		return nil, fmt.Errorf("schema compilation failed: %w", task.ErrInvalidSchema)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return json.Marshal(document)
}
