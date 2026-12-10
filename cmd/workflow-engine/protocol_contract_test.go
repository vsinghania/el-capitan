package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

const openAPIResource = "urn:workflow:openapi"
const taskReadyResource = "urn:workflow:task-ready"

var errUndocumentedProtocolPath = errors.New("URL is outside the documented SDK protocol")

type protocolContract struct {
	document map[string]any
	compiler *jsonschema.Compiler
	mu       sync.Mutex
}

var loadProtocolContract = sync.OnceValues(func() (*protocolContract, error) {
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()

	document, err := readProtocolSchema("../../api/openapi.json")
	if err != nil {
		return nil, err
	}
	notification, err := readProtocolSchema("../../api/schemas/task-ready-v1.json")
	if err != nil {
		return nil, err
	}
	if err := compiler.AddResource(openAPIResource, document); err != nil {
		return nil, err
	}
	if err := compiler.AddResource(taskReadyResource, notification); err != nil {
		return nil, err
	}
	return &protocolContract{document: document, compiler: compiler}, nil
})

func readProtocolSchema(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	value, err := jsondocument.Decode(raw)
	if err != nil {
		return nil, err
	}
	return value.(map[string]any), nil
}

func (contract *protocolContract) compile(location string) (*jsonschema.Schema, error) {
	contract.mu.Lock()
	defer contract.mu.Unlock()
	return contract.compiler.Compile(location)
}

func (contract *protocolContract) validate(location string, raw []byte) error {
	schema, err := contract.compile(location)
	if err != nil {
		return fmt.Errorf("compile %s: %w", location, err)
	}
	value, err := jsondocument.Decode(raw)
	if err != nil {
		return err
	}
	return schema.Validate(value)
}

func (contract *protocolContract) responseSchema(method, path string, status int) (string, error) {
	paths := contract.document["paths"].(map[string]any)
	template := path
	if paths[template] == nil {
		for candidate := range paths {
			if matchesOpenAPIPath(candidate, path) {
				template = candidate
				break
			}
		}
	}
	definition, ok := paths[template].(map[string]any)
	if !ok {
		return "", fmt.Errorf("%s: %w", path, errUndocumentedProtocolPath)
	}
	operation, _ := definition[strings.ToLower(method)].(map[string]any)
	responses, _ := operation["responses"].(map[string]any)
	code := strconv.Itoa(status)
	response, ok := responses[code].(map[string]any)
	if !ok {
		return "", fmt.Errorf("%s %s does not document HTTP %d", method, path, status)
	}
	fragment := "#/paths/" + strings.ReplaceAll(template, "/", "~1") + "/" + strings.ToLower(method) + "/responses/" + code
	if reference, ok := response["$ref"].(string); ok {
		fragment = reference
		components := contract.document["components"].(map[string]any)
		reusable := components["responses"].(map[string]any)
		response = reusable[strings.TrimPrefix(reference, "#/components/responses/")].(map[string]any)
	}
	if response["content"] == nil {
		return "", nil
	}
	return openAPIResource + fragment + "/content/application~1json/schema", nil
}

func matchesOpenAPIPath(template, path string) bool {
	expected, actual := strings.Split(template, "/"), strings.Split(path, "/")
	if len(expected) != len(actual) {
		return false
	}
	for i, segment := range expected {
		if segment == actual[i] {
			continue
		}
		if !strings.HasPrefix(segment, "{") || !strings.HasSuffix(segment, "}") || actual[i] == "" {
			return false
		}
	}
	return true
}

func verifyProtocolResponse(t *testing.T, request *http.Request, status int, raw []byte) {
	t.Helper()
	if !strings.HasPrefix(request.URL.Path, "/v1/") || strings.HasPrefix(request.URL.Path, "/v1/admin/") {
		return
	}
	contract, err := loadProtocolContract()
	if err != nil {
		t.Fatal(err)
	}
	location, err := contract.responseSchema(request.Method, request.URL.Path, status)
	if status == http.StatusNotFound && errors.Is(err, errUndocumentedProtocolPath) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if location == "" {
		if len(raw) != 0 {
			t.Fatalf("unexpected body for %s %s HTTP %d", request.Method, request.URL.Path, status)
		}
		return
	}
	if err := contract.validate(location, raw); err != nil {
		t.Fatalf("%s %s HTTP %d violates OpenAPI: %v", request.Method, request.URL.Path, status, err)
	}
}

func TestProtocolFixtures(t *testing.T) {
	contract, err := loadProtocolContract()
	if err != nil {
		t.Fatal(err)
	}
	fixtures, err := os.ReadFile("../../api/fixtures/protocol-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name   string
		Schema string
		Valid  bool
		Body   json.RawMessage
		Wire   string
	}
	if err := json.Unmarshal(fixtures, &cases); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range cases {
		t.Run(fixture.Name, func(t *testing.T) {
			location := openAPIResource + "#/components/schemas/" + fixture.Schema
			if fixture.Schema == "TaskReadyNotification" {
				location = taskReadyResource
			}
			if _, err := contract.compile(location); err != nil {
				t.Fatal(err)
			}
			raw := fixture.Body
			if fixture.Wire != "" {
				raw = []byte(fixture.Wire)
			}
			err := contract.validate(location, raw)
			if (err == nil) != fixture.Valid {
				t.Fatalf("valid=%t, error=%v", fixture.Valid, err)
			}
		})
	}
}

func TestNotificationTopologyContract(t *testing.T) {
	raw, err := os.ReadFile("../../api/fixtures/task-ready-routing.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		TenantID            string `json:"tenant_id"`
		DefinitionVersionID string `json:"definition_version_id"`
		Ready               string
		Quarantine          string
		Exchange            string
		MaxBodyBytes        int `json:"max_body_bytes"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if workerwire.ReadyQueue(fixture.TenantID, fixture.DefinitionVersionID) != fixture.Ready ||
		workerwire.QuarantineQueue(fixture.TenantID) != fixture.Quarantine ||
		workerwire.DeadLetterExchange(fixture.TenantID) != fixture.Exchange ||
		workerwire.MaxNotificationBytes != fixture.MaxBodyBytes {
		t.Fatal("server worker routing differs from the v1 fixture")
	}
}
