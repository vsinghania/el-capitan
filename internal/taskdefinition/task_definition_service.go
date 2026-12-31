package taskdefinition

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type Options struct {
	Defaults taskpolicy.Policy
	Limits   taskpolicy.PolicyLimits
}

type Dependencies struct {
	Repository     IDefinitionRepository
	ValidateSchema SchemaValidator
	NewID          func() string
}

type definitionService struct {
	dependencies Dependencies
	options      Options
}

func NewService(dependencies Dependencies, options Options) (IService, error) {
	if dependencies.Repository == nil || dependencies.ValidateSchema == nil || dependencies.NewID == nil {
		return nil, errors.New("task definition service requires a repository, schema validator and ID generator")
	}
	if err := options.Defaults.Validate(options.Limits); err != nil {
		return nil, fmt.Errorf("task definition policy defaults: %w", err)
	}
	return &definitionService{dependencies: dependencies, options: options}, nil
}

// Register resolves an existing key before compilation or applying current policy.
func (service *definitionService) Register(ctx context.Context, owner tenant.TenantContext, request RegisterRequest) (Version, bool, error) {
	return service.register(ctx, owner, request, 0)
}

func (service *definitionService) register(ctx context.Context, owner tenant.TenantContext, request RegisterRequest, expectedVersion int64) (Version, bool, error) {
	if !owner.Valid() {
		return Version{}, false, ErrInvalidRequest
	}
	version, err := registrationVersion(request)
	if err != nil {
		return Version{}, false, err
	}
	explicitPolicy, err := json.Marshal(request.Policy.Contract())
	if err != nil {
		return Version{}, false, fmt.Errorf("encode registration policy: %w", err)
	}
	fingerprint, err := request.DisplayName.ExtendFingerprint(hashContract(version, explicitPolicy))
	if err != nil {
		return Version{}, false, fmt.Errorf("encode registration metadata: %w", err)
	}
	existing, found, err := service.findReplay(ctx, owner, request.Key, fingerprint)
	if err != nil || found {
		return existing, false, err
	}

	version.Owner = owner.TenantID
	version, err = service.resolveContract(ctx, version, request.Policy)
	if err != nil {
		return Version{}, false, err
	}
	version.ID = service.dependencies.NewID()
	registered, err := service.dependencies.Repository.Register(ctx, owner, Registration{
		ExpectedVersion: expectedVersion,
		DefinitionID:    service.dependencies.NewID(),
		DisplayName:     request.DisplayName,
		Version:         version,
		Key:             request.Key,
		Fingerprint:     fingerprint,
	})
	if errors.Is(err, ErrRegistrationConflict) {
		// The repository rolled back the losing transaction. The winning key
		// is committed and visible to this new query.
		existing, found, err := service.findReplay(ctx, owner, request.Key, fingerprint)
		if err == nil && !found {
			err = errors.New("committed task definition registration could not be found")
		}
		return existing, false, err
	}
	if err != nil {
		return Version{}, false, err
	}
	return registered, true, nil
}

func (service *definitionService) findReplay(ctx context.Context, owner tenant.TenantContext, key, fingerprint string) (Version, bool, error) {
	existing, found, err := service.dependencies.Repository.FindRegistration(ctx, owner, key)
	if err != nil || !found {
		return Version{}, false, err
	}
	if existing.Fingerprint != fingerprint {
		return Version{}, true, ErrRegistrationConflict
	}
	return existing.Version, true, nil
}

func (service *definitionService) resolveContract(ctx context.Context, version Version, overrides PolicyOverrides) (Version, error) {
	if err := service.validateContractSchemas(ctx, version); err != nil {
		return Version{}, err
	}
	policy, err := overrides.Resolve(service.options.Defaults, service.options.Limits)
	if err != nil {
		return Version{}, err
	}
	version.Policy = policy
	resolvedPolicy, err := json.Marshal(version.Policy.Contract())
	if err != nil {
		return Version{}, fmt.Errorf("encode resolved policy: %w", err)
	}
	version.ContentHash = hashContract(version, resolvedPolicy)
	return version, nil
}

func (service *definitionService) validateContractSchemas(ctx context.Context, version Version) error {
	if err := service.dependencies.ValidateSchema(ctx, version.InputSchema); err != nil {
		return fmt.Errorf("input schema: %w", err)
	}
	if err := service.dependencies.ValidateSchema(ctx, version.OutputSchema); err != nil {
		return fmt.Errorf("output schema: %w", err)
	}
	for _, field := range []struct {
		name   string
		schema []byte
	}{
		{"checkpoint", version.CheckpointSchema},
		{"suspension request", version.SuspensionRequestSchema},
		{"resume input", version.ResumeInputSchema},
	} {
		if len(field.schema) == 0 {
			continue
		}
		if err := service.dependencies.ValidateSchema(ctx, field.schema); err != nil {
			return fmt.Errorf("%s schema: %w", field.name, err)
		}
	}
	return nil
}

func hashContract(version Version, encodedPolicy []byte) string {
	hash := sha256.New()
	// Names and canonical JSON contain no raw NUL, making the tuple unambiguous.
	for _, part := range [][]byte{[]byte(version.Name), version.InputSchema, version.OutputSchema, encodedPolicy, version.CheckpointSchema, version.SuspensionRequestSchema, version.ResumeInputSchema} {
		_, _ = hash.Write(part)
		_, _ = hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func (service *definitionService) UpdateDefinition(ctx context.Context, owner tenant.TenantContext, update DefinitionUpdate) (Definition, error) {
	if !owner.Valid() || !validName(update.Name) || !update.DisplayName.Supplied() {
		return Definition{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.UpdateDefinition(ctx, owner, update)
}

func (service *definitionService) ListDefinitions(ctx context.Context, actor tenant.TenantContext, query DefinitionQuery) (DefinitionPage, error) {
	owner, err := readOwner(actor, query.Scope)
	if err != nil {
		return DefinitionPage{}, err
	}
	limit, err := pageSize(query.Limit)
	if err != nil || query.AfterName != "" && !validName(query.AfterName) {
		return DefinitionPage{}, ErrInvalidRequest
	}
	query.Limit = limit + 1
	items, err := service.dependencies.Repository.ListDefinitions(ctx, owner, query)
	if err != nil {
		return DefinitionPage{}, err
	}
	page := DefinitionPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterName = page.Items[limit-1].Name
	}
	return page, nil
}

func (service *definitionService) ListVersions(ctx context.Context, actor tenant.TenantContext, query VersionQuery) (VersionPage, error) {
	owner, err := readOwner(actor, query.Scope)
	if err != nil {
		return VersionPage{}, err
	}
	limit, err := pageSize(query.Limit)
	if err != nil || !validName(query.Name) || query.AfterVersion < 0 {
		return VersionPage{}, ErrInvalidRequest
	}
	query.Limit = limit + 1
	items, err := service.dependencies.Repository.ListVersions(ctx, owner, query)
	if err != nil {
		return VersionPage{}, err
	}
	page := VersionPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterVersion = page.Items[limit-1].Version
	}
	return page, nil
}

func (service *definitionService) GetVersion(ctx context.Context, actor tenant.TenantContext, reference VersionReference) (Version, error) {
	reference, err := reference.Normalize()
	if err != nil {
		return Version{}, err
	}
	owner, err := readOwner(actor, reference.Scope)
	if err != nil {
		return Version{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.GetVersion(ctx, owner, reference.Name, reference.Version)
}

func readOwner(actor tenant.TenantContext, scope Scope) (tenant.TenantContext, error) {
	if !actor.Valid() {
		return tenant.TenantContext{}, ErrInvalidRequest
	}
	switch scope {
	case "", TenantScope:
		return actor, nil
	case GlobalScope:
		return tenant.TenantContext{TenantID: tenant.SystemID}, nil
	default:
		return tenant.TenantContext{}, ErrInvalidRequest
	}
}

// InstallGlobal verifies or installs a manifest's exact, immutable version.
// The expected allocation is checked under the logical row lock.
func (service *definitionService) InstallGlobal(ctx context.Context, request RegisterRequest, expectedVersion int64) (Version, bool, error) {
	contract, err := registrationVersion(request)
	if err != nil || expectedVersion < 1 || request.Policy.MaxAttempts == nil ||
		request.Policy.AttemptTimeout == nil || request.Policy.RetryBase == nil || request.Policy.RetryCap == nil || request.Policy.MaxSuspensions == nil {
		return Version{}, false, ErrInvalidRequest
	}
	// A matching installed manifest remains valid after operator limits change.
	if request.Policy.TaskTimeout != nil && *request.Policy.TaskTimeout <= 0 {
		return Version{}, false, taskpolicy.ErrInvalidPolicy
	}
	policy := request.Policy.Apply(taskpolicy.Policy{})
	encoded, err := json.Marshal(policy.Contract())
	if err != nil {
		return Version{}, false, fmt.Errorf("encode expected policy: %w", err)
	}
	expectedHash := hashContract(contract, encoded)
	system := tenant.TenantContext{TenantID: tenant.SystemID}
	existing, err := service.dependencies.Repository.GetVersion(ctx, system, request.Name, expectedVersion)
	if err == nil {
		return verifiedManifestVersion(existing, expectedVersion, expectedHash, false)
	}
	if !errors.Is(err, ErrNotFound) {
		return Version{}, false, err
	}
	if expectedVersion > 1 {
		// A manifest labels only a new definition. Operators own the name afterwards.
		request.DisplayName = displayname.Change{}
	}
	registered, created, err := service.register(ctx, system, request, expectedVersion)
	if errors.Is(err, ErrUnexpectedVersion) {
		// A concurrent writer may have installed this exact contract with a different key.
		existing, lookupErr := service.dependencies.Repository.GetVersion(ctx, system, request.Name, expectedVersion)
		if lookupErr == nil {
			return verifiedManifestVersion(existing, expectedVersion, expectedHash, false)
		}
		if !errors.Is(lookupErr, ErrNotFound) {
			return Version{}, false, lookupErr
		}
	}
	if err != nil {
		return Version{}, false, err
	}
	return verifiedManifestVersion(registered, expectedVersion, expectedHash, created)
}

func verifiedManifestVersion(version Version, expectedVersion int64, expectedHash string, created bool) (Version, bool, error) {
	if version.Version != expectedVersion || version.ContentHash != expectedHash {
		return Version{}, false, ErrUnexpectedVersion
	}
	return version, created, nil
}
