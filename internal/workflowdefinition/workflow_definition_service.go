package workflowdefinition

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type Dependencies struct {
	Repository      IDefinitionRepository
	TaskDefinitions ITaskDefinitionReader
	ValidateSchema  taskdefinition.SchemaValidator
	NewID           func() string
}

type definitionService struct {
	dependencies Dependencies
	limits       taskpolicy.PolicyLimits
}

func NewService(dependencies Dependencies, limits taskpolicy.PolicyLimits) (IService, error) {
	if dependencies.Repository == nil || dependencies.TaskDefinitions == nil || dependencies.ValidateSchema == nil || dependencies.NewID == nil {
		return nil, errors.New("workflow definition service requires a repository, task definition reader, schema validator and ID generator")
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	return &definitionService{dependencies: dependencies, limits: limits}, nil
}

func (service *definitionService) Register(ctx context.Context, owner tenant.TenantContext, request RegisterRequest) (VersionSummary, bool, error) {
	if !owner.ValidExecutionTenant() || !validName(request.Name) || !identity.ValidIdempotencyKey(request.Key) {
		return VersionSummary{}, false, ErrInvalidRequest
	}
	spec, err := NormalizeSpec(request.Spec)
	if err != nil {
		return VersionSummary{}, false, err
	}
	fingerprint, err := contractHash(request.Name, spec, nil)
	if err != nil {
		return VersionSummary{}, false, err
	}
	fingerprint, err = request.DisplayName.ExtendFingerprint(fingerprint)
	if err != nil {
		return VersionSummary{}, false, err
	}
	existing, found, err := service.findReplay(ctx, owner, request.Key, fingerprint)
	if err != nil || found {
		return existing, false, err
	}

	validated, err := service.resolveSpec(ctx, owner, spec)
	if err != nil {
		return VersionSummary{}, false, err
	}
	contentHash, err := contractHash(request.Name, spec, validated.Nodes)
	if err != nil {
		return VersionSummary{}, false, err
	}
	for index := range validated.Nodes {
		validated.Nodes[index].ID = service.dependencies.NewID()
	}
	registered, err := service.dependencies.Repository.Register(ctx, owner, Registration{
		DefinitionID: service.dependencies.NewID(),
		DisplayName:  request.DisplayName,
		Key:          request.Key,
		Fingerprint:  fingerprint,
		Version: Version{
			VersionSummary: VersionSummary{ID: service.dependencies.NewID(), Name: request.Name, ContentHash: contentHash},
			ValidatedSpec:  validated,
		},
	})
	if errors.Is(err, ErrRegistrationConflict) {
		// A competing insert rolled back its counter update. The winning
		// key is visible from a new transaction.
		existing, found, err := service.findReplay(ctx, owner, request.Key, fingerprint)
		if err == nil && !found {
			err = errors.New("committed workflow registration could not be found")
		}
		return existing, false, err
	}
	return registered, err == nil, err
}

func (service *definitionService) findReplay(ctx context.Context, owner tenant.TenantContext, key, fingerprint string) (VersionSummary, bool, error) {
	existing, found, err := service.dependencies.Repository.FindRegistration(ctx, owner, key)
	if err != nil || !found {
		return VersionSummary{}, false, err
	}
	if existing.Fingerprint != fingerprint {
		return VersionSummary{}, true, ErrRegistrationConflict
	}
	return existing.Summary, true, nil
}

func (service *definitionService) Validate(ctx context.Context, owner tenant.TenantContext, spec Spec) (ValidatedSpec, error) {
	if !owner.ValidExecutionTenant() {
		return ValidatedSpec{}, ErrInvalidRequest
	}
	spec, err := NormalizeSpec(spec)
	if err != nil {
		return ValidatedSpec{}, err
	}
	return service.resolveSpec(ctx, owner, spec)
}

func (service *definitionService) resolveSpec(ctx context.Context, owner tenant.TenantContext, spec Spec) (ValidatedSpec, error) {
	if err := service.dependencies.ValidateSchema(ctx, spec.InputSchema); err != nil {
		return ValidatedSpec{}, fmt.Errorf("input schema: %w", err)
	}
	if err := service.dependencies.ValidateSchema(ctx, spec.OutputSchema); err != nil {
		return ValidatedSpec{}, fmt.Errorf("output schema: %w", err)
	}
	resolved := make(map[taskdefinition.VersionReference]taskdefinition.Version)
	nodes := make([]Node, 0, len(spec.Nodes))
	for _, node := range spec.Nodes {
		definition, exists := resolved[node.Definition]
		if !exists {
			var err error
			definition, err = service.resolveTaskVersion(ctx, owner, node.Definition)
			if err != nil {
				return ValidatedSpec{}, err
			}
			resolved[node.Definition] = definition
		}
		if !referenceOwnerMatches(owner.TenantID, node.Definition.Scope, definition.Owner) {
			return ValidatedSpec{}, ErrNotFound
		}
		if _, err := node.Policy.Resolve(definition.Policy, service.limits); err != nil {
			return ValidatedSpec{}, fmt.Errorf("node %q: %w", node.Key, err)
		}
		nodes = append(nodes, Node{
			NodeSpec:              node,
			DefinitionOwner:       definition.Owner,
			DefinitionVersionID:   definition.ID,
			DefinitionContentHash: definition.ContentHash,
		})
	}
	return ValidatedSpec{
		InputSchema:  spec.InputSchema,
		OutputSchema: spec.OutputSchema,
		Nodes:        nodes,
		Output:       spec.Output,
	}, nil
}

func (service *definitionService) resolveTaskVersion(ctx context.Context, owner tenant.TenantContext, reference taskdefinition.VersionReference) (taskdefinition.Version, error) {
	version, err := service.dependencies.TaskDefinitions.GetVersion(ctx, owner, reference)
	switch {
	case errors.Is(err, taskdefinition.ErrNotFound):
		return taskdefinition.Version{}, ErrNotFound
	case errors.Is(err, taskdefinition.ErrUnavailable):
		return taskdefinition.Version{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	default:
		return version, err
	}
}

// encodeContract uses JSON tuples to keep the hash representation independent
// of DTOs and storage. Resolved content appends the pinned task content hash.
func encodeContract(name string, spec Spec, resolved []Node) ([]byte, error) {
	nodes := make([][]any, 0, len(spec.Nodes))
	for index, node := range spec.Nodes {
		reference := []any{node.Definition.Scope, node.Definition.Name, node.Definition.Version}
		if resolved != nil {
			reference = append(reference, resolved[index].DefinitionContentHash)
		}
		policy := []any{node.Policy.MaxAttempts, node.Policy.AttemptTimeout, node.Policy.RetryBase, node.Policy.RetryCap, node.Policy.MaxSuspensions}
		if node.Policy.TaskTimeout != nil {
			policy = append(policy, node.Policy.TaskTimeout)
		}
		nodes = append(nodes, []any{node.Key, node.Kind, reference, node.DependsOn, json.RawMessage(node.Input), policy})
	}
	return json.Marshal([]any{name, json.RawMessage(spec.InputSchema), json.RawMessage(spec.OutputSchema), nodes, json.RawMessage(spec.Output)})
}

func contractHash(name string, spec Spec, resolved []Node) (string, error) {
	encoded, err := encodeContract(name, spec, resolved)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func referenceOwnerMatches(owner tenant.TenantID, scope taskdefinition.Scope, referenced tenant.TenantID) bool {
	if scope == taskdefinition.GlobalScope {
		return referenced == tenant.SystemID
	}
	return referenced == owner
}

func (service *definitionService) UpdateDefinition(ctx context.Context, owner tenant.TenantContext, update DefinitionUpdate) (Definition, error) {
	if !owner.ValidExecutionTenant() || !validName(update.Name) || !update.DisplayName.Supplied() {
		return Definition{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.UpdateDefinition(ctx, owner, update)
}

func (service *definitionService) ListDefinitions(ctx context.Context, owner tenant.TenantContext, query DefinitionQuery) (DefinitionPage, error) {
	limit, err := pageSize(query.Limit)
	if err != nil || !owner.ValidExecutionTenant() || query.AfterName != "" && !validName(query.AfterName) {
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
		page.NextAfterName = items[limit-1].Name
	}
	return page, nil
}

func (service *definitionService) ListVersions(ctx context.Context, owner tenant.TenantContext, query VersionQuery) (VersionPage, error) {
	limit, err := pageSize(query.Limit)
	if err != nil || !owner.ValidExecutionTenant() || !validName(query.Name) || query.AfterVersion < 0 {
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
		page.NextAfterVersion = items[limit-1].Version
	}
	return page, nil
}

func (service *definitionService) GetVersion(ctx context.Context, owner tenant.TenantContext, name string, version int64) (Version, error) {
	if !owner.ValidExecutionTenant() || !validName(name) || version < 1 {
		return Version{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.GetVersion(ctx, owner, name, version)
}

func (service *definitionService) GetLatestVersion(ctx context.Context, owner tenant.TenantContext, name string) (Version, error) {
	if !owner.ValidExecutionTenant() || !validName(name) {
		return Version{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.GetLatestVersion(ctx, owner, name)
}

func pageSize(limit int) (int, error) {
	if limit < 0 || limit > 100 {
		return 0, ErrInvalidRequest
	}
	if limit == 0 {
		return 25, nil
	}
	return limit, nil
}
