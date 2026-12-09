package workflowdefinitions

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
)

var errMediaType = errors.New("unsupported content type")

type registrationBody struct {
	Name         string          `json:"name"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	Nodes        []nodeBody      `json:"nodes"`
	Output       json.RawMessage `json:"output"`
}

type nodeBody struct {
	Key        string              `json:"key"`
	Kind       string              `json:"kind"`
	Definition definitionReference `json:"definition"`
	DependsOn  []string            `json:"depends_on"`
	Input      json.RawMessage     `json:"input"`
	Policy     policyFields        `json:"execution_policy"`
}

type definitionReference struct {
	Scope   taskdefinition.Scope `json:"scope"`
	Name    string               `json:"name"`
	Version int64                `json:"version"`
}

type policyFields struct {
	MaxSuspensions   *int   `json:"max_suspensions,omitempty"`
	MaxAttempts      *int   `json:"max_attempts,omitempty"`
	AttemptTimeoutMS *int64 `json:"attempt_timeout_ms,omitempty"`
	RetryBaseMS      *int64 `json:"retry_base_ms,omitempty"`
	RetryCapMS       *int64 `json:"retry_cap_ms,omitempty"`
}

func (fields policyFields) overrides() (taskpolicy.Overrides, error) {
	policy := taskpolicy.Overrides{MaxAttempts: fields.MaxAttempts, MaxSuspensions: fields.MaxSuspensions}
	for _, field := range []struct {
		source *int64
		target **time.Duration
	}{
		{fields.AttemptTimeoutMS, &policy.AttemptTimeout},
		{fields.RetryBaseMS, &policy.RetryBase},
		{fields.RetryCapMS, &policy.RetryCap},
	} {
		if field.source == nil {
			continue
		}
		if *field.source < 0 || *field.source > math.MaxInt64/int64(time.Millisecond) {
			return taskpolicy.Overrides{}, taskpolicy.ErrInvalidPolicy
		}
		duration := time.Duration(*field.source) * time.Millisecond
		*field.target = &duration
	}
	return policy, nil
}

func decodeRegistration(writer http.ResponseWriter, request *http.Request) (workflowdefinition.RegisterRequest, error) {
	keys := request.Header.Values("Idempotency-Key")
	if request.URL.RawQuery != "" || len(keys) != 1 {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return workflowdefinition.RegisterRequest{}, errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, workflowdefinition.MaxDefinitionBytes))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrTooLarge
		}
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	document, err := jsondocument.Decode(raw)
	if err != nil {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	if err := validateFields(document); err != nil {
		return workflowdefinition.RegisterRequest{}, err
	}
	var body registrationBody
	if err := json.Unmarshal(raw, &body); err != nil {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	spec := workflowdefinition.Spec{InputSchema: body.InputSchema, OutputSchema: body.OutputSchema, Output: workflowdefinition.Mapping(body.Output)}
	for _, node := range body.Nodes {
		overrides, err := node.Policy.overrides()
		if err != nil {
			return workflowdefinition.RegisterRequest{}, err
		}
		spec.Nodes = append(spec.Nodes, workflowdefinition.NodeSpec{
			Key: node.Key, Kind: node.Kind, DependsOn: node.DependsOn, Input: workflowdefinition.Mapping(node.Input),
			Definition: taskdefinition.VersionReference(node.Definition), Policy: overrides,
		})
	}
	return workflowdefinition.RegisterRequest{Key: keys[0], Name: body.Name, Spec: spec}, nil
}

func validateFields(value any) error {
	document, ok := objectWithFields(value, "name", "input_schema", "output_schema", "nodes", "output")
	if !ok {
		return workflowdefinition.ErrInvalidRequest
	}
	nodes, ok := document["nodes"].([]any)
	if !ok {
		return workflowdefinition.ErrInvalidRequest
	}
	if len(nodes) > workflowdefinition.MaxNodes {
		return workflowdefinition.ErrTooLarge
	}
	for _, entry := range nodes {
		node, ok := objectWithFields(entry, "key", "kind", "definition", "depends_on", "input", "execution_policy")
		if !ok {
			return workflowdefinition.ErrInvalidRequest
		}
		definition, ok := objectWithFields(node["definition"], "scope", "name", "version")
		if !ok || hasNullField(definition) {
			return workflowdefinition.ErrInvalidRequest
		}
		if dependsOn, present := node["depends_on"]; present {
			dependencies, ok := dependsOn.([]any)
			if !ok {
				return workflowdefinition.ErrInvalidRequest
			}
			for _, dependency := range dependencies {
				if _, ok := dependency.(string); !ok {
					return workflowdefinition.ErrInvalidRequest
				}
			}
		}
		if policy, present := node["execution_policy"]; present {
			fields, ok := objectWithFields(policy, "max_attempts", "max_suspensions", "attempt_timeout_ms", "retry_base_ms", "retry_cap_ms")
			if !ok || hasNullField(fields) {
				return taskpolicy.ErrInvalidPolicy
			}
		}
	}
	return nil
}

func objectWithFields(value any, allowed ...string) (map[string]any, bool) {
	fields, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	for name := range fields {
		if !slices.Contains(allowed, name) {
			return nil, false
		}
	}
	return fields, true
}

func hasNullField(fields map[string]any) bool {
	for _, value := range fields {
		if value == nil {
			return true
		}
	}
	return false
}

func parsePage(request *http.Request, cursor string) (url.Values, int, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return nil, 0, workflowdefinition.ErrInvalidRequest
	}
	for key, values := range query {
		if (key != cursor && key != "limit") || len(values) != 1 || values[0] == "" {
			return nil, 0, workflowdefinition.ErrInvalidRequest
		}
	}
	if !query.Has("limit") {
		return query, 0, nil
	}
	limit, err := positiveInteger(query.Get("limit"), strconv.IntSize)
	return query, int(limit), err
}

func positiveInteger(value string, bits int) (int64, error) {
	integer, err := strconv.ParseUint(value, 10, bits-1)
	if err != nil || integer == 0 {
		return 0, workflowdefinition.ErrInvalidRequest
	}
	return int64(integer), nil
}

func workflowName(request *http.Request) (string, error) {
	name := request.PathValue("name")
	if request.URL.RawPath == "" {
		return name, nil
	}
	decoded, err := url.PathUnescape(name)
	if err != nil {
		return "", workflowdefinition.ErrInvalidRequest
	}
	return decoded, nil
}
