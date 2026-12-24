// Package workflowspec decodes the shared HTTP workflow declaration.
package workflowspec

import (
	"encoding/json"
	"math"
	"slices"
	"time"

	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

type specBody struct {
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	Nodes        []nodeBody      `json:"nodes"`
	Output       json.RawMessage `json:"output"`
}

type nodeBody struct {
	Key        string              `json:"key"`
	Kind       string              `json:"kind"`
	Definition DefinitionReference `json:"definition"`
	DependsOn  []string            `json:"depends_on"`
	Input      json.RawMessage     `json:"input"`
	Policy     PolicyFields        `json:"execution_policy"`
}

type DefinitionReference struct {
	Scope   taskdefinition.Scope `json:"scope"`
	Name    string               `json:"name"`
	Version int64                `json:"version"`
}

type PolicyFields struct {
	MaxSuspensions   *int   `json:"max_suspensions,omitempty"`
	MaxAttempts      *int   `json:"max_attempts,omitempty"`
	AttemptTimeoutMS *int64 `json:"attempt_timeout_ms,omitempty"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      *int64 `json:"retry_base_ms,omitempty"`
	RetryCapMS       *int64 `json:"retry_cap_ms,omitempty"`
}

func (fields PolicyFields) overrides() (taskpolicy.Overrides, error) {
	policy := taskpolicy.Overrides{MaxAttempts: fields.MaxAttempts, MaxSuspensions: fields.MaxSuspensions}
	for _, field := range []struct {
		source *int64
		target **time.Duration
	}{
		{fields.AttemptTimeoutMS, &policy.AttemptTimeout},
		{fields.TaskTimeoutMS, &policy.TaskTimeout},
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

// Decode validates the exact field names of a workflow declaration. The
// enclosing request owns its additional fields, such as a registered name.
func Decode(raw []byte, fields map[string]any) (workflowdefinition.Spec, error) {
	if err := validateNodes(fields); err != nil {
		return workflowdefinition.Spec{}, err
	}
	var body specBody
	if err := json.Unmarshal(raw, &body); err != nil {
		return workflowdefinition.Spec{}, workflowdefinition.ErrInvalidRequest
	}
	spec := workflowdefinition.Spec{InputSchema: body.InputSchema, OutputSchema: body.OutputSchema, Output: workflowdefinition.Mapping(body.Output)}
	for _, node := range body.Nodes {
		overrides, err := node.Policy.overrides()
		if err != nil {
			return workflowdefinition.Spec{}, err
		}
		spec.Nodes = append(spec.Nodes, workflowdefinition.NodeSpec{
			Key: node.Key, Kind: node.Kind, DependsOn: node.DependsOn, Input: workflowdefinition.Mapping(node.Input),
			Definition: taskdefinition.VersionReference(node.Definition), Policy: overrides,
		})
	}
	return spec, nil
}

// Fields checks the members of a workflow declaration and its enclosing request.
func Fields(value any, additional ...string) (map[string]any, bool) {
	return objectWithFields(value, append(additional, "input_schema", "output_schema", "nodes", "output")...)
}

func validateNodes(document map[string]any) error {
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
			fields, ok := objectWithFields(policy, "max_attempts", "max_suspensions", "attempt_timeout_ms", "task_timeout_ms", "retry_base_ms", "retry_cap_ms")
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
