// Package taskdefinition owns the dynamic registry of executable task contracts.
package taskdefinition

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/tenant"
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

// Definition is a logical definition. DisplayName is empty when none is set.
type Definition struct {
	Owner         tenant.TenantID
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
	Owner            tenant.TenantID
	ID               string
	TaskDefinitionID string
	Name             string
	DisplayName      string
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
	DisplayName  displayname.Change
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
	DisplayName     displayname.Change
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
