package taskdefinition

import (
	"context"

	"github.com/vsinghania/workflow-engine/internal/tenant"
)

// IService registers and reads immutable executable contracts.
type IService interface {
	Register(context.Context, tenant.TenantContext, RegisterRequest) (version Version, created bool, err error)
	ListDefinitions(context.Context, tenant.TenantContext, DefinitionQuery) (DefinitionPage, error)
	ListVersions(context.Context, tenant.TenantContext, VersionQuery) (VersionPage, error)
	GetVersion(context.Context, tenant.TenantContext, VersionReference) (Version, error)
	InstallGlobal(context.Context, RegisterRequest, int64) (version Version, created bool, err error)
}

type IDefinitionRepository interface {
	FindRegistration(ctx context.Context, owner tenant.TenantContext, key string) (RegisteredVersion, bool, error)
	// Register commits the identity, new version and counter in one transaction.
	// A conflict rolls back both the version and any counter increment.
	Register(context.Context, tenant.TenantContext, Registration) (Version, error)
	ListDefinitions(context.Context, tenant.TenantContext, DefinitionQuery) ([]Definition, error)
	ListVersions(context.Context, tenant.TenantContext, VersionQuery) ([]VersionSummary, error)
	GetVersion(ctx context.Context, owner tenant.TenantContext, name string, version int64) (Version, error)
}

type SchemaValidator func(context.Context, []byte) error
