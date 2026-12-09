// Package jsonschema compiles JSON Schemas without accessing external resources.
package jsonschema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
)

const dialect = "https://json-schema.org/draft/2020-12/schema"

var ErrInvalidSchema = errors.New("invalid JSON Schema")

type externalResourcesDisabled struct{}

func (externalResourcesDisabled) Load(string) (any, error) {
	return nil, errors.New("external schema resources are disabled")
}

// Validate returns canonical JSON after compiling a Draft 2020-12 document.
func Validate(ctx context.Context, raw []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	document, err := jsondocument.Decode(raw)
	if err != nil {
		return nil, fmt.Errorf("malformed schema document: %w", ErrInvalidSchema)
	}
	if object, ok := document.(map[string]any); ok {
		if declared, exists := object["$schema"]; exists && declared != dialect {
			return nil, fmt.Errorf("only Draft 2020-12 is supported: %w", ErrInvalidSchema)
		}
	}
	if _, err := Compile(document, "urn:workflow:task-schema"); err != nil {
		return nil, fmt.Errorf("schema compilation failed: %w", ErrInvalidSchema)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(document)
}

// Compile builds a schema from a strictly decoded document at a caller-owned resource URI.
func Compile(document any, resource string) (*jsonschema.Schema, error) {
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.UseLoader(externalResourcesDisabled{})
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, err
	}
	return compiler.Compile(resource)
}

var ErrInvalidValue = errors.New("value does not match JSON Schema")

// ValidateValue validates one value against a persisted contract and returns
// canonical JSON. Compilation failures indicate a stored contract problem.
func ValidateValue(ctx context.Context, schemaJSON, valueJSON []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	schemaDocument, err := jsondocument.Decode(schemaJSON)
	if err != nil {
		return nil, fmt.Errorf("decode stored schema: %w", err)
	}
	schema, err := Compile(schemaDocument, "urn:workflow:task-schema")
	if err != nil {
		return nil, fmt.Errorf("compile stored schema: %w", err)
	}
	document, err := jsondocument.Decode(valueJSON)
	if err != nil || schema.Validate(document) != nil {
		return nil, ErrInvalidValue
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(document)
}
