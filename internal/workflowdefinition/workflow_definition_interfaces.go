package workflowdefinition

import (
	"context"

	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type IService interface {
	Register(context.Context, tenant.TenantContext, RegisterRequest) (VersionSummary, bool, error)
	// UpdateDefinition changes metadata and creates no version.
	UpdateDefinition(context.Context, tenant.TenantContext, DefinitionUpdate) (Definition, error)
	ListDefinitions(context.Context, tenant.TenantContext, DefinitionQuery) (DefinitionPage, error)
	ListVersions(context.Context, tenant.TenantContext, VersionQuery) (VersionPage, error)
	GetVersion(context.Context, tenant.TenantContext, string, int64) (Version, error)
	// GetLatestVersion returns the newest committed version of a named workflow.
	GetLatestVersion(context.Context, tenant.TenantContext, string) (Version, error)
	// Validate resolves an anonymous graph for callers that do not need registration.
	Validate(context.Context, tenant.TenantContext, Spec) (ValidatedSpec, error)
}

type ITaskDefinitionReader interface {
	GetVersion(context.Context, tenant.TenantContext, taskdefinition.VersionReference) (taskdefinition.Version, error)
}

type IDefinitionRepository interface {
	FindRegistration(context.Context, tenant.TenantContext, string) (RegisteredVersion, bool, error)
	// Register allocates a version and commits its complete graph and any
	// supplied display name atomically.
	Register(context.Context, tenant.TenantContext, Registration) (VersionSummary, error)
	UpdateDefinition(context.Context, tenant.TenantContext, DefinitionUpdate) (Definition, error)
	ListDefinitions(context.Context, tenant.TenantContext, DefinitionQuery) ([]Definition, error)
	ListVersions(context.Context, tenant.TenantContext, VersionQuery) ([]VersionSummary, error)
	GetVersion(context.Context, tenant.TenantContext, string, int64) (Version, error)
	GetLatestVersion(context.Context, tenant.TenantContext, string) (Version, error)
}
