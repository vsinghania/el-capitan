package workflowdefinition

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

func workflowNode(key string, dependencies ...string) NodeSpec {
	return NodeSpec{
		Key: key, Kind: TaskNode, Definition: taskdefinition.VersionReference{Name: "parse", Version: 1},
		DependsOn: dependencies, Input: Mapping("null"),
	}
}

func TestWorkflowGraphValidation(t *testing.T) {
	root := workflowNode("root")
	left := workflowNode("left", "root")
	right := workflowNode("right", "root")
	join := workflowNode("join", "right", "left")
	join.Input = Mapping(`{"root":{"$ref":{"source":"node_output","node":"root","pointer":""}}}`)
	independent := workflowNode("independent")
	oversized := make([]NodeSpec, MaxNodes+1)
	dense := make([]NodeSpec, 46)
	for index := range dense {
		dense[index] = workflowNode(fmt.Sprintf("n%d", index))
		for previous := range index {
			dense[index].DependsOn = append(dense[index].DependsOn, dense[previous].Key)
		}
	}
	for _, test := range []struct {
		name  string
		nodes []NodeSpec
		want  error
	}{
		{"single", []NodeSpec{root}, nil},
		{"diamond and independent branch", []NodeSpec{join, right, independent, left, root}, nil},
		{"missing", []NodeSpec{join, root}, ErrInvalidGraph},
		{"duplicate node", []NodeSpec{root, root}, ErrInvalidGraph},
		{"duplicate edge", []NodeSpec{root, workflowNode("left", "root", "root")}, ErrInvalidGraph},
		{"self edge", []NodeSpec{workflowNode("root", "root")}, ErrInvalidGraph},
		{"direct cycle", []NodeSpec{workflowNode("root", "left"), left}, ErrInvalidGraph},
		{"indirect cycle", []NodeSpec{workflowNode("root", "join"), join, left, right}, ErrInvalidGraph},
		{"unsupported kind", []NodeSpec{{Key: "x", Kind: "workflow"}}, ErrInvalidGraph},
		{"too many nodes", oversized, ErrTooLarge},
		{"too many edges", dense, ErrTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := NormalizeSpec(Spec{Nodes: test.nodes, Output: Mapping("null")})
			if !errors.Is(err, test.want) {
				t.Fatalf("normalize graph: %v, want %v", err, test.want)
			}
		})
	}
	for _, key := range []string{"independent", "left", "join"} {
		t.Run("illegal "+key+" reference", func(t *testing.T) {
			root := root
			root.Input = Mapping(fmt.Sprintf(`{"$ref":{"source":"node_output","node":%q,"pointer":""}}`, key))
			_, err := NormalizeSpec(Spec{Nodes: []NodeSpec{root, left, right, join, independent}, Output: Mapping("true")})
			if !errors.Is(err, ErrInvalidMapping) {
				t.Fatalf("illegal reference accepted: %v", err)
			}
		})
	}
}

func TestWorkflowMappingResolution(t *testing.T) {
	sources := MappingSources{
		WorkflowInput: []byte(`{"a/b":{"~field":[null,9223372036854775807]}}`),
		NodeOutputs:   map[string][]byte{"parse": []byte(`{"$ref":"consumer data"}`)},
	}
	for _, test := range []struct {
		name     string
		mapping  Mapping
		expected string
		want     error
	}{
		{"literal scalar", Mapping("7"), "7", nil},
		{"escaped traversal", Mapping(`{"$ref":{"source":"workflow_input","pointer":"/a~1b/~0field/1"}}`), "9223372036854775807", nil},
		{"nested null and raw output", Mapping(`[{"$ref":{"source":"workflow_input","pointer":"/a~1b/~0field/0"}},{"nested":{"$ref":{"source":"node_output","node":"parse","pointer":""}}}]`),
			`[null,{"nested":{"$ref":"consumer data"}}]`, nil},
		{"literal wrapper", Mapping(`{"$literal":{"$ref":{"source":"not-a-reference"}}}`), `{"$ref":{"source":"not-a-reference"}}`, nil},
		{"missing source", Mapping(`{"$ref":{"source":"node_output","node":"absent","pointer":""}}`), "", ErrMissingSource},
		{"missing member", Mapping(`{"$ref":{"source":"workflow_input","pointer":"/missing"}}`), "", ErrMissingPath},
		{"missing index", Mapping(`{"$ref":{"source":"workflow_input","pointer":"/a~1b/~0field/9"}}`), "", ErrMissingPath},
		{"noncanonical array index", Mapping(`{"$ref":{"source":"workflow_input","pointer":"/a~1b/~0field/01"}}`), "", ErrInvalidTraversal},
		{"traverse null", Mapping(`{"$ref":{"source":"workflow_input","pointer":"/a~1b/~0field/0/field"}}`), "", ErrInvalidTraversal},
		{"ambiguous wrapper", Mapping(`{"$literal":null,"other":true}`), "", ErrInvalidMapping},
		{"invalid pointer", Mapping(`{"$ref":{"source":"workflow_input","pointer":"/a~2b"}}`), "", ErrInvalidMapping},
		{"missing pointer", Mapping(`{"$ref":{"source":"workflow_input"}}`), "", ErrInvalidMapping},
		{"foreign reference field", Mapping(`{"$ref":{"source":"workflow_input","pointer":"","node":"parse"}}`), "", ErrInvalidMapping},
		{"duplicate keys", Mapping(`{"key":1,"key":2}`), "", ErrInvalidMapping},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := ResolveMapping(test.mapping, sources, 1024)
			if !errors.Is(err, test.want) || string(got) != test.expected {
				t.Fatalf("ResolveMapping = %s, %v, want %s, %v", got, err, test.expected, test.want)
			}
		})
	}
	const ref = `{"$ref":{"source":"workflow_input","pointer":""}}`
	_, err := ResolveMapping(Mapping("["+ref+","+ref+"]"), sources, len(sources.WorkflowInput)+5)
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("duplicated expanded source exceeded budget: %v", err)
	}
	deep := Mapping(strings.Repeat("[", 44) + ref + strings.Repeat("]", 44))
	sources.WorkflowInput = []byte(strings.Repeat("[", 25) + "null" + strings.Repeat("]", 25))
	if _, err := ResolveMapping(deep, sources, 4096); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("expanded nesting exceeded budget: %v", err)
	}
}

func TestAnonymousValidationResolvesPinnedNodesWithoutRegistration(t *testing.T) {
	defaults := taskpolicy.DefaultPolicy()
	owner := tenant.TenantContext{TenantID: "planning-tenant"}
	service, err := NewService(Dependencies{
		// Validation must not call a registry write or allocate an ID.
		Repository: validationOnlyRepository{},
		TaskDefinitions: validationTaskDefinitions{version: taskdefinition.Version{
			VersionSummary: taskdefinition.VersionSummary{
				ID: "exact-version", Owner: owner.TenantID, Name: "parse", Version: 1, Policy: defaults,
			},
		}},
		ValidateSchema: func(ctx context.Context, document []byte) error {
			_, err := jsonschema.Validate(ctx, document)
			return err
		},
		NewID: func() string {
			t.Error("anonymous validation allocated an identity")
			return ""
		},
	}, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	node := workflowNode("parse")
	node.Policy.MaxSuspensions = new(0)
	spec := Spec{Nodes: []NodeSpec{node}, Output: Mapping("null")}
	result, err := service.Validate(t.Context(), owner, spec)
	if err != nil || len(result.Nodes) != 1 || result.Nodes[0].DefinitionVersionID != "exact-version" ||
		result.Nodes[0].ID != "" || result.Nodes[0].Policy.MaxSuspensions == nil || *result.Nodes[0].Policy.MaxSuspensions != 0 {
		t.Fatalf("anonymous validation produced %+v, %v", result, err)
	}
	spec.Nodes[0].Policy.MaxSuspensions = new(101)
	if _, err := service.Validate(t.Context(), owner, spec); !errors.Is(err, taskpolicy.ErrInvalidPolicy) {
		t.Fatalf("anonymous validation accepted an excessive suspension budget: %v", err)
	}
}

type validationOnlyRepository struct {
	IDefinitionRepository
}

type validationTaskDefinitions struct {
	version taskdefinition.Version
}

func (definitions validationTaskDefinitions) GetVersion(_ context.Context, scope tenant.TenantContext, reference taskdefinition.VersionReference) (taskdefinition.Version, error) {
	if scope.TenantID != definitions.version.Owner || reference.Name != definitions.version.Name || reference.Version != definitions.version.Version {
		return taskdefinition.Version{}, taskdefinition.ErrNotFound
	}
	return definitions.version, nil
}
