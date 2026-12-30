package stdlib

import (
	"encoding/json"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/vsinghania/el-capitan/sdk/go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/jsondocument"
)

func TestSHA256HandlerMatchesManifest(t *testing.T) {
	manifest := SHA256Manifest()
	reference := SHA256Handler{}.Metadata().Definition
	if manifest.Name != "data.sha256" || manifest.Version != 1 || reference.Name != manifest.Name || reference.Version != manifest.Version {
		t.Fatal("unexpected manifest identity")
	}
	inputSchema, err := jsondocument.Decode(manifest.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	outputSchema, err := jsondocument.Decode(manifest.OutputSchema)
	if err != nil {
		t.Fatal(err)
	}
	input, err := compileManifestSchema(inputSchema, "urn:workflow:sha256-input-test")
	if err != nil {
		t.Fatal(err)
	}
	output, err := compileManifestSchema(outputSchema, "urn:workflow:sha256-output-test")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		value  string
		digest string
	}{
		{"hello", "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"},
		{"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
	} {
		request := map[string]any{"value": test.value}
		if err := input.Validate(request); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := SHA256Handler{}.Execute(t.Context(), elcapitan.Task{Input: encoded})
		if err != nil {
			t.Fatal(err)
		}
		response, err := jsondocument.Decode(raw.Output)
		if err != nil {
			t.Fatal(err)
		}
		if err := output.Validate(response); err != nil {
			t.Fatal(err)
		}
		if response.(map[string]any)["sha256"] != test.digest {
			t.Fatalf("incorrect digest for %q", test.value)
		}
	}
	for _, raw := range []string{`{}`, `{"value":null}`, `{"value":"hello","extra":true}`} {
		if _, err := (SHA256Handler{}).Execute(t.Context(), elcapitan.Task{Input: json.RawMessage(raw)}); err == nil {
			t.Errorf("invalid manifest input accepted: %s", raw)
		}
	}
}

func compileManifestSchema(document any, resource string) (*jsonschema.Schema, error) {
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, err
	}
	return compiler.Compile(resource)
}
