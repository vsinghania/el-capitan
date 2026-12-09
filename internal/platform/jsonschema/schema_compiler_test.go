package jsonschema_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
)

func TestValidateSchema(t *testing.T) {
	tests := []struct {
		name     string
		document string
		valid    bool
	}{
		{"object", `{"type":"object"}`, true},
		{"boolean", `false`, true},
		{"internal reference", `{"$defs":{"value":{"type":"integer"}},"$ref":"#/$defs/value"}`, true},
		{"external reference", `{"$ref":"https://example.invalid/schema"}`, false},
		{"file reference", `{"$ref":"file:///etc/passwd"}`, false},
		{"unsupported dialect", `{"$schema":"http://json-schema.org/draft-07/schema#"}`, false},
		{"duplicate keys", `{"type":"object","type":"string"}`, false},
		{"invalid keyword", `{"type":"unknown-type"}`, false},
		{"invalid schema kind", `[]`, false},
		{"extra document", `{} {}`, false},
		{"excess nesting", strings.Repeat("[", 66) + "0" + strings.Repeat("]", 66), false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := jsonschema.Validate(t.Context(), []byte(test.document))
			if test.valid && err != nil {
				t.Fatal(err)
			}
			if !test.valid && !errors.Is(err, jsonschema.ErrInvalidSchema) {
				t.Fatalf("expected invalid schema, got %v", err)
			}
		})
	}
}

func TestCanonicalSchemaPreservesLargeIntegers(t *testing.T) {
	left := []byte(`{ "maximum": 9223372036854775807, "type": "integer" }`)
	right := []byte(`{"type":"integer","maximum":9223372036854775807}`)
	canonicalLeft, err := jsonschema.Validate(t.Context(), left)
	if err != nil {
		t.Fatal(err)
	}
	canonicalRight, err := jsonschema.Validate(t.Context(), right)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(canonicalLeft, canonicalRight) {
		t.Fatalf("key order or whitespace changed schema identity")
	}
	if !bytes.Contains(canonicalLeft, []byte("9223372036854775807")) {
		t.Fatal("large integer was rounded")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := jsonschema.Validate(ctx, right); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation identity lost: %v", err)
	}
}
