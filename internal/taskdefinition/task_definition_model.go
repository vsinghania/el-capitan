// Package taskdefinition owns the dynamic registry of executable task contracts.
package taskdefinition

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type Scope string

const (
	TenantScope Scope = "tenant"
	GlobalScope Scope = "global"
)

func ScopeOf(owner tenant.TenantID) Scope {
	if owner == tenant.SystemID {
		return GlobalScope
	}
	return TenantScope
}

type Definition struct {
	Owner         tenant.TenantID
	ID            string
	Name          string
	LatestVersion int64
}

type VersionSummary struct {
	Owner            tenant.TenantID
	ID               string
	TaskDefinitionID string
	Name             string
	Version          int64
	ContentHash      string
	Policy           taskpolicy.Policy
	CreatedAt        time.Time
}

type Version struct {
	VersionSummary
	InputSchema  []byte
	OutputSchema []byte
	InteractionSchemas
}

type PolicyOverrides = taskpolicy.Overrides

type RegisterRequest struct {
	Key          string
	Name         string
	InputSchema  []byte
	OutputSchema []byte
	InteractionSchemas
	Policy PolicyOverrides
}

type DefinitionQuery struct {
	Scope     Scope
	AfterName string
	Limit     int
}

type VersionQuery struct {
	Scope        Scope
	Name         string
	AfterVersion int64
	Limit        int
}

type VersionReference struct {
	Scope   Scope
	Name    string
	Version int64
}

type DefinitionPage struct {
	Items         []Definition
	NextAfterName string
}

type VersionPage struct {
	Items            []VersionSummary
	NextAfterVersion int64
}

// Registration carries the complete, validated contract into the atomic write.
type Registration struct {
	ExpectedVersion int64
	DefinitionID    string
	Version         Version
	Key             string
	Fingerprint     string
}

type RegisteredVersion struct {
	Version     Version
	Fingerprint string
}

func (reference VersionReference) Normalize() (VersionReference, error) {
	if reference.Scope == "" {
		reference.Scope = TenantScope
	}
	if (reference.Scope != TenantScope && reference.Scope != GlobalScope) || !validName(reference.Name) || reference.Version < 1 {
		return VersionReference{}, ErrInvalidRequest
	}
	return reference, nil
}

// InteractionSchemas optionally constrain opaque application documents.
type InteractionSchemas struct {
	CheckpointSchema        []byte
	SuspensionRequestSchema []byte
	ResumeInputSchema       []byte
}
