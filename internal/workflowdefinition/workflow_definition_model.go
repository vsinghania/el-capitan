// Package workflowdefinition owns immutable workflow graphs and declarative mappings.
package workflowdefinition

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const (
	MaxDefinitionBytes = 1 << 20
	MaxNodes           = 100
	MaxEdges           = 1000
	MaxMappingBytes    = 64 << 10
	TaskNode           = "task"
)

type Spec struct {
	InputSchema  []byte
	OutputSchema []byte
	Nodes        []NodeSpec
	Output       Mapping
}

type NodeSpec struct {
	Key        string
	Kind       string
	Definition taskdefinition.VersionReference
	DependsOn  []string
	Input      Mapping
	Policy     taskpolicy.Overrides
}

type Mapping []byte

type Node struct {
	NodeSpec
	ID                    string
	DefinitionOwner       tenant.TenantID
	DefinitionVersionID   string
	DefinitionContentHash string
}

type ValidatedSpec struct {
	InputSchema  []byte
	OutputSchema []byte
	Nodes        []Node
	Output       Mapping
}

// Definition is a logical definition. DisplayName is empty when none is set.
type Definition struct {
	ID            string
	Name          string
	DisplayName   string
	LatestVersion int64
}

// DefinitionUpdate changes metadata of a logical definition.
type DefinitionUpdate struct {
	Name        string
	DisplayName displayname.Change
}

// VersionSummary describes an immutable version. DisplayName is the exception:
// it is the current display name of the logical definition.
type VersionSummary struct {
	ID                   string
	WorkflowDefinitionID string
	Name                 string
	DisplayName          string
	Version              int64
	ContentHash          string
	CreatedAt            time.Time
}

type Version struct {
	VersionSummary
	ValidatedSpec
}

type RegisterRequest struct {
	Key         string
	Name        string
	DisplayName displayname.Change
	Spec        Spec
}

type Registration struct {
	DefinitionID string
	DisplayName  displayname.Change
	Key          string
	Fingerprint  string
	Version      Version
}

type RegisteredVersion struct {
	Summary     VersionSummary
	Fingerprint string
}

type DefinitionQuery struct {
	AfterName string
	Limit     int
}

type VersionQuery struct {
	Name         string
	AfterVersion int64
	Limit        int
}

type DefinitionPage struct {
	Items         []Definition
	NextAfterName string
}

type VersionPage struct {
	Items            []VersionSummary
	NextAfterVersion int64
}

// ResolvedContentHash uses the same contract encoding as registered workflows.
func (spec ValidatedSpec) ResolvedContentHash() (string, error) {
	declaration := Spec{InputSchema: spec.InputSchema, OutputSchema: spec.OutputSchema, Output: spec.Output}
	declaration.Nodes = make([]NodeSpec, 0, len(spec.Nodes))
	for _, node := range spec.Nodes {
		declaration.Nodes = append(declaration.Nodes, node.NodeSpec)
	}
	return contractHash("", declaration, spec.Nodes)
}

// Fingerprint hashes a normalized declaration before resolving definitions.
func (spec Spec) Fingerprint() (string, error) {
	return contractHash("", spec, nil)
}
