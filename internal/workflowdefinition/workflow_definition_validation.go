package workflowdefinition

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
)

var (
	ErrInvalidRequest       = errors.New("invalid workflow definition request")
	ErrInvalidGraph         = errors.New("invalid workflow graph")
	ErrInvalidSchema        = errors.New("invalid workflow schema")
	ErrTooLarge             = errors.New("workflow definition exceeded size limits")
	ErrNotFound             = errors.New("workflow definition or referenced task version not found")
	ErrRegistrationConflict = errors.New("workflow registration key already has different content")
	ErrUnavailable          = errors.New("workflow definition storage is unavailable")

	namePattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
	versionSuffix = regexp.MustCompile(`\.[vV][0-9]+$`)
)

func validName(name string) bool {
	return namePattern.MatchString(name) && !versionSuffix.MatchString(name)
}

// NormalizeSpec validates and canonicalizes a declaration without consulting the registry or policy limits.
func NormalizeSpec(spec Spec) (Spec, error) {
	if len(spec.Nodes) > MaxNodes {
		return Spec{}, ErrTooLarge
	}
	if len(spec.Nodes) == 0 {
		return Spec{}, fmt.Errorf("at least one node is required: %w", ErrInvalidGraph)
	}
	total := len(spec.InputSchema) + len(spec.OutputSchema) + len(spec.Output)
	edges := 0
	for _, node := range spec.Nodes {
		edges += len(node.DependsOn)
		total += len(node.Key) + len(node.Kind) + len(node.Definition.Scope) + len(node.Definition.Name) + len(node.Input)
		for _, predecessor := range node.DependsOn {
			total += len(predecessor)
		}
		if edges > MaxEdges || total > MaxDefinitionBytes {
			return Spec{}, ErrTooLarge
		}
	}

	inputSchema, err := normalizeSchema(spec.InputSchema)
	if err != nil {
		return Spec{}, fmt.Errorf("input schema: %w", err)
	}
	outputSchema, err := normalizeSchema(spec.OutputSchema)
	if err != nil {
		return Spec{}, fmt.Errorf("output schema: %w", err)
	}
	nodes := make([]NodeSpec, 0, len(spec.Nodes))
	for _, node := range spec.Nodes {
		if !identity.ValidDurableIdentifier(node.Key) || node.Kind != TaskNode {
			return Spec{}, fmt.Errorf("node key or kind is unsupported: %w", ErrInvalidGraph)
		}
		node.Definition, err = node.Definition.Normalize()
		if err != nil {
			return Spec{}, fmt.Errorf("node %q requires an exact task definition version: %w", node.Key, ErrInvalidGraph)
		}
		node.DependsOn = canonicalDependencies(node.DependsOn)
		nodes = append(nodes, node)
	}
	slices.SortFunc(nodes, func(a, b NodeSpec) int { return cmp.Compare(a.Key, b.Key) })
	ancestors, err := graphAncestors(nodes)
	if err != nil {
		return Spec{}, err
	}

	for i, node := range nodes {
		nodes[i].Input, err = normalizeMapping(node.Input, func(key string) bool { return ancestors[node.Key][key] })
		if err != nil {
			return Spec{}, fmt.Errorf("node %q input: %w", node.Key, err)
		}
	}
	output, err := normalizeMapping(spec.Output, func(key string) bool { return ancestors[key] != nil })
	if err != nil {
		return Spec{}, fmt.Errorf("workflow output: %w", err)
	}
	normalized := Spec{InputSchema: inputSchema, OutputSchema: outputSchema, Nodes: nodes, Output: output}
	encoded, err := encodeContract("", normalized, nil)
	if err != nil {
		return Spec{}, err
	}
	if len(encoded) > MaxDefinitionBytes {
		return Spec{}, ErrTooLarge
	}
	return normalized, nil
}

func normalizeSchema(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return []byte("true"), nil
	}
	return canonicalDocument(raw, taskdefinition.MaxSchemaBytes, ErrInvalidSchema)
}

func normalizeMapping(mapping Mapping, eligibleNode func(string) bool) (Mapping, error) {
	if len(mapping) > MaxMappingBytes {
		return nil, ErrTooLarge
	}
	document, err := jsondocument.Decode(mapping)
	if err != nil {
		return nil, ErrInvalidMapping
	}
	encoder := mappingEncoder{limit: MaxMappingBytes, resolve: func(reference mappingReference) (any, error) {
		if reference.node != "" && !eligibleNode(reference.node) {
			return nil, fmt.Errorf("node %q is outside the mapping scope: %w", reference.node, ErrInvalidMapping)
		}
		return nil, nil
	}}
	if err := encoder.encode(document, 0, true); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(document)
	if err != nil {
		return nil, ErrInvalidMapping
	}
	if len(canonical) > MaxMappingBytes {
		return nil, ErrTooLarge
	}
	return canonical, nil
}

func canonicalDocument(raw []byte, limit int, invalid error) ([]byte, error) {
	if len(raw) > limit {
		return nil, ErrTooLarge
	}
	canonical, err := jsondocument.Canonicalize(raw)
	if err != nil {
		return nil, invalid
	}
	if len(canonical) > limit {
		return nil, ErrTooLarge
	}
	return canonical, nil
}
