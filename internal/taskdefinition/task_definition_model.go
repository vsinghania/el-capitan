// Package taskdefinition owns the dynamic registry of executable task contracts.
package taskdefinition

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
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
	Policy           task.Policy
	CreatedAt        time.Time
}

type Version struct {
	VersionSummary
	InputSchema  []byte
	OutputSchema []byte
}

// PolicyOverrides records only the fields explicitly supplied by the consumer.
type PolicyOverrides struct {
	MaxAttempts    *int
	AttemptTimeout *time.Duration
	RetryBase      *time.Duration
	RetryCap       *time.Duration
}

type RegisterRequest struct {
	Key          string
	Name         string
	InputSchema  []byte
	OutputSchema []byte
	Policy       PolicyOverrides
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
