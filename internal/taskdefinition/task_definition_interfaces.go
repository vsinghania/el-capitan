package taskdefinition

import "context"

// IService registers and reads immutable executable contracts.
type IService interface {
	Register(context.Context, RegisterRequest) (version Version, created bool, err error)
	ListDefinitions(context.Context, DefinitionQuery) (DefinitionPage, error)
	ListVersions(context.Context, VersionQuery) (VersionPage, error)
	GetVersion(context.Context, string, int64) (Version, error)
}

type IDefinitionRepository interface {
	FindRegistration(ctx context.Context, key string) (RegisteredVersion, bool, error)
	// Register commits the identity, new version and counter in one transaction.
	// ErrRegistrationConflict means a key was taken and all changes rolled back.
	Register(context.Context, Registration) (Version, error)
	ListDefinitions(context.Context, DefinitionQuery) ([]Definition, error)
	ListVersions(context.Context, VersionQuery) ([]VersionSummary, error)
	GetVersion(ctx context.Context, name string, version int64) (Version, error)
}

type SchemaValidator func(context.Context, []byte) error
