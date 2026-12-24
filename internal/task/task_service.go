package task

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type Dependencies struct {
	Repository    ITaskRepository
	Definitions   IDefinitionResolver
	ValidateInput InputValidator
	NewID         func() string
	Observer      ISubmissionObserver
}

type taskService struct {
	dependencies Dependencies
	limits       taskpolicy.PolicyLimits
}

func NewService(dependencies Dependencies, limits taskpolicy.PolicyLimits) (IService, error) {
	if dependencies.Repository == nil || dependencies.Definitions == nil || dependencies.ValidateInput == nil || dependencies.NewID == nil {
		return nil, errors.New("task service requires a repository, definition resolver, input validator and ID generator")
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	return &taskService{dependencies: dependencies, limits: limits}, nil
}

func (service *taskService) Submit(ctx context.Context, scope tenant.TenantContext, request SubmitRequest) (Task, bool, error) {
	request, fingerprint, err := canonicalSubmission(scope, request)
	if err != nil {
		return Task{}, false, err
	}
	existing, found, err := service.findReplay(ctx, scope, request.Key, fingerprint)
	if err != nil {
		return Task{}, false, err
	}
	if found {
		service.observe(ctx, existing, false)
		return existing, false, nil
	}

	version, err := service.dependencies.Definitions.GetVersion(ctx, scope, request.Definition)
	if err != nil {
		return Task{}, false, err
	}
	if err := service.dependencies.ValidateInput(ctx, version.InputSchema, request.Input); err != nil {
		return Task{}, false, err
	}
	policy, err := request.Policy.Resolve(version.Policy, service.limits)
	if err != nil {
		return Task{}, false, err
	}
	correlationID := request.CorrelationID
	if correlationID == "" {
		correlationID = service.dependencies.NewID()
	}
	taskID := service.dependencies.NewID()
	created, err := service.dependencies.Repository.Create(ctx, scope, Submission{
		Task:              Task{ID: taskID, DefinitionVersionID: version.ID, Input: request.Input, Policy: policy, CorrelationID: correlationID},
		DefinitionOwnerID: version.Owner, DispatchID: service.dependencies.NewID(), Key: request.Key, Fingerprint: fingerprint,
	})
	if err != nil {
		return Task{}, false, err
	}
	if !created {
		existing, found, err := service.findReplay(ctx, scope, request.Key, fingerprint)
		if err == nil && !found {
			err = errors.New("committed task submission could not be found")
		}
		if err == nil {
			service.observe(ctx, existing, false)
		}
		return existing, false, err
	}
	accepted, err := service.dependencies.Repository.GetTask(ctx, scope, taskID)
	if err == nil {
		service.observe(ctx, accepted, true)
	}
	return accepted, err == nil, err
}

func (service *taskService) findReplay(ctx context.Context, scope tenant.TenantContext, key, fingerprint string) (Task, bool, error) {
	existing, storedFingerprint, found, err := service.dependencies.Repository.FindSubmission(ctx, scope, key)
	if err == nil && found && storedFingerprint != fingerprint {
		return Task{}, true, ErrConflict
	}
	return existing, found, err
}

func (service *taskService) observe(ctx context.Context, accepted Task, created bool) {
	if service.dependencies.Observer != nil {
		service.dependencies.Observer.Accepted(ctx, accepted, created)
	}
}

func (service *taskService) GetTask(ctx context.Context, scope tenant.TenantContext, id string) (Task, error) {
	if !scope.ValidExecutionTenant() || !identity.ValidDurableIdentifier(id) {
		return Task{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.GetTask(ctx, scope, id)
}

func (service *taskService) ListTasks(ctx context.Context, scope tenant.TenantContext, query Query) (Page, error) {
	if !scope.ValidExecutionTenant() || query.Limit < 0 || query.Limit > 100 ||
		query.AfterID != "" && !identity.ValidDurableIdentifier(query.AfterID) || !validStatusFilter(query.Status) {
		return Page{}, ErrInvalidRequest
	}
	if query.Limit == 0 {
		query.Limit = 25
	}
	limit := query.Limit
	query.Limit++
	items, err := service.dependencies.Repository.ListTasks(ctx, scope, query)
	if err != nil {
		return Page{}, err
	}
	page := Page{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterID = page.Items[limit-1].ID
	}
	return page, nil
}

func canonicalSubmission(scope tenant.TenantContext, request SubmitRequest) (SubmitRequest, string, error) {
	if !scope.ValidExecutionTenant() || !identity.ValidIdempotencyKey(request.Key) ||
		(request.CorrelationID != "" && !identity.ValidIdempotencyKey(request.CorrelationID)) {
		return SubmitRequest{}, "", ErrInvalidRequest
	}
	reference, err := request.Definition.Normalize()
	if err != nil {
		return SubmitRequest{}, "", ErrInvalidRequest
	}
	if len(request.Input) > MaxInputBytes {
		return SubmitRequest{}, "", ErrPayloadTooLarge
	}
	canonical, err := jsondocument.Canonicalize(request.Input)
	if err != nil {
		return SubmitRequest{}, "", ErrInvalidInput
	}
	if len(canonical) > MaxInputBytes {
		return SubmitRequest{}, "", ErrPayloadTooLarge
	}
	request.Definition, request.Input = reference, canonical
	// Correlation identifies the originating request. The consumer-controlled
	// definition, input and explicit overrides identify the submission.
	type policyFields struct {
		MaxAttempts    *int
		AttemptTimeout *time.Duration
		RetryBase      *time.Duration
		RetryCap       *time.Duration
	}
	policy := policyFields{
		MaxAttempts:    request.Policy.MaxAttempts,
		AttemptTimeout: request.Policy.AttemptTimeout,
		RetryBase:      request.Policy.RetryBase,
		RetryCap:       request.Policy.RetryCap,
	}
	contract := struct {
		Definition taskdefinition.VersionReference
		Input      json.RawMessage
		Policy     any
	}{reference, canonical, policy}
	if request.Policy.TaskTimeout != nil {
		contract.Policy = request.Policy.Contract()
	} else if request.Policy.MaxSuspensions != nil {
		contract.Policy = struct {
			policyFields
			MaxSuspensions int
		}{policy, *request.Policy.MaxSuspensions}
	}
	encoded, err := json.Marshal(contract)
	if err != nil {
		return SubmitRequest{}, "", err
	}
	sum := sha256.Sum256(encoded)
	return request, hex.EncodeToString(sum[:]), nil
}

func validStatusFilter(status Status) bool {
	switch status {
	case "", Blocked, Queued, Running, RetryWait, Suspended, Succeeded, Failed, Skipped:
		return true
	default:
		return false
	}
}
