package workflowrun

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

type Dependencies struct {
	Repository          IAdmissionRepository
	WorkflowDefinitions IWorkflowDefinitionReader
	TaskDefinitions     ITaskDefinitionReader
	ValidateInput       InputValidator
	NewID               func() string
}

type runService struct {
	dependencies Dependencies
	limits       taskpolicy.PolicyLimits
}

func NewService(dependencies Dependencies, limits taskpolicy.PolicyLimits) (IService, error) {
	if dependencies.Repository == nil || dependencies.WorkflowDefinitions == nil ||
		dependencies.TaskDefinitions == nil || dependencies.ValidateInput == nil || dependencies.NewID == nil {
		return nil, errors.New("workflow run service requires persistence, definition readers, a schema validator and an ID generator")
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	return &runService{dependencies: dependencies, limits: limits}, nil
}

func (service *runService) Submit(ctx context.Context, scope tenant.TenantContext, request SubmitRequest) (Summary, bool, error) {
	if !scope.ValidExecutionTenant() {
		return Summary{}, false, ErrInvalidRequest
	}
	request, fingerprint, err := canonicalSubmission(request)
	if err != nil {
		return Summary{}, false, err
	}
	existing, found, err := service.findReplay(ctx, scope, request.Key, fingerprint)
	if err != nil || found {
		return existing, false, err
	}

	admission, err := service.prepareAdmission(ctx, scope, request, fingerprint)
	if err != nil {
		return Summary{}, false, err
	}
	run, created, err := service.dependencies.Repository.Admit(ctx, scope, admission)
	if err != nil || created {
		return run, created, err
	}
	existing, found, err = service.findReplay(ctx, scope, request.Key, fingerprint)
	if err == nil && !found {
		err = errors.New("committed workflow submission could not be found")
	}
	return existing, false, err
}

func (service *runService) Prepare(ctx context.Context, scope tenant.TenantContext, request PrepareRequest) (Admission, error) {
	if !scope.ValidExecutionTenant() || request.Definition.Version < LatestVersion {
		return Admission{}, ErrInvalidRequest
	}
	input, err := canonicalInput(request.Input)
	if err != nil {
		return Admission{}, err
	}
	return service.prepareAdmission(ctx, scope, SubmitRequest{Definition: &request.Definition, Input: input}, "")
}

func (service *runService) findReplay(ctx context.Context, scope tenant.TenantContext, key, fingerprint string) (Summary, bool, error) {
	run, stored, found, err := service.dependencies.Repository.FindSubmission(ctx, scope, key)
	if err == nil && found && stored != fingerprint {
		return Summary{}, true, ErrConflict
	}
	return run, found, err
}

func (service *runService) prepareAdmission(ctx context.Context, scope tenant.TenantContext, request SubmitRequest, fingerprint string) (Admission, error) {
	spec, run, err := service.resolveDefinition(ctx, scope, request)
	if err != nil {
		return Admission{}, err
	}
	if err := service.dependencies.ValidateInput(ctx, spec.InputSchema, request.Input); err != nil {
		return Admission{}, err
	}
	run.ID = service.dependencies.NewID()
	run.Status = Running
	run.CorrelationID = request.CorrelationID
	if run.CorrelationID == "" {
		run.CorrelationID = service.dependencies.NewID()
	}
	snapshot := Run{
		Summary:      run,
		Input:        request.Input,
		InputSchema:  spec.InputSchema,
		OutputSchema: spec.OutputSchema,
		Output:       spec.Output,
	}
	nodes, err := service.prepareRunNodes(ctx, scope, snapshot, spec.Nodes)
	if err != nil {
		return Admission{}, err
	}
	return Admission{
		Run:         snapshot,
		Key:         request.Key,
		Fingerprint: fingerprint,
		Nodes:       nodes,
	}, nil
}

func (service *runService) prepareRunNodes(ctx context.Context, scope tenant.TenantContext, run Run, nodes []workflowdefinition.Node) ([]NodeAdmission, error) {
	preparedNodes := make([]NodeAdmission, 0, len(nodes))
	resolved := make(map[taskdefinition.VersionReference]taskdefinition.Version)
	for _, node := range nodes {
		definition, exists := resolved[node.Definition]
		if !exists {
			var err error
			definition, err = service.dependencies.TaskDefinitions.GetVersion(ctx, scope, node.Definition)
			if err != nil {
				return nil, err
			}
			resolved[node.Definition] = definition
		}
		prepared, err := service.prepareNode(ctx, scope, run, node, definition)
		if err != nil {
			return nil, fmt.Errorf("prepare node %q: %w", node.Key, err)
		}
		preparedNodes = append(preparedNodes, prepared)
	}
	return preparedNodes, nil
}

func (service *runService) resolveDefinition(ctx context.Context, scope tenant.TenantContext, request SubmitRequest) (workflowdefinition.ValidatedSpec, Summary, error) {
	if reference := request.Definition; reference != nil {
		version, err := service.registeredVersion(ctx, scope, *reference)
		return version.ValidatedSpec, Summary{
			Definition:            &DefinitionReference{Name: reference.Name, Version: version.Version},
			DefinitionVersionID:   version.ID,
			DefinitionContentHash: version.ContentHash,
		}, err
	}

	spec, err := service.dependencies.WorkflowDefinitions.Validate(ctx, scope, *request.InlineDefinition)
	if err != nil {
		return workflowdefinition.ValidatedSpec{}, Summary{}, err
	}
	hash, err := spec.ResolvedContentHash()
	return spec, Summary{DefinitionContentHash: hash}, err
}

func (service *runService) registeredVersion(ctx context.Context, scope tenant.TenantContext, reference DefinitionReference) (workflowdefinition.Version, error) {
	if reference.Version == LatestVersion {
		return service.dependencies.WorkflowDefinitions.GetLatestVersion(ctx, scope, reference.Name)
	}
	return service.dependencies.WorkflowDefinitions.GetVersion(ctx, scope, reference.Name, reference.Version)
}

func (service *runService) prepareNode(ctx context.Context, scope tenant.TenantContext, run Run, node workflowdefinition.Node, definition taskdefinition.Version) (NodeAdmission, error) {
	if definition.ID != node.DefinitionVersionID || definition.Owner != node.DefinitionOwner ||
		definition.ContentHash != node.DefinitionContentHash {
		return NodeAdmission{}, workflowdefinition.ErrNotFound
	}
	policy, err := node.Policy.Resolve(definition.Policy, service.limits)
	if err != nil {
		return NodeAdmission{}, err
	}
	prepared := NodeAdmission{
		Node: Node{
			ID:        service.dependencies.NewID(),
			Key:       node.Key,
			Kind:      node.Kind,
			TaskID:    service.dependencies.NewID(),
			Input:     node.Input,
			DependsOn: node.DependsOn,
		},
		Task: task.Task{
			TenantID:            scope.TenantID,
			WorkflowRunID:       run.ID,
			DefinitionVersionID: definition.ID,
			Definition:          node.Definition,
			CorrelationID:       run.CorrelationID,
			Status:              task.Blocked,
			Policy:              policy,
		},
		DefinitionOwner: definition.Owner,
	}
	prepared.Task.ID = prepared.Node.TaskID
	if len(node.DependsOn) != 0 {
		return prepared, nil
	}
	if err := service.prepareRoot(ctx, run.Input, definition.InputSchema, &prepared); err != nil {
		return NodeAdmission{}, err
	}
	return prepared, nil
}

func (service *runService) prepareRoot(ctx context.Context, workflowInput, taskSchema []byte, prepared *NodeAdmission) error {
	input, err := workflowdefinition.ResolveMapping(prepared.Node.Input, workflowdefinition.MappingSources{WorkflowInput: workflowInput}, task.MaxInputBytes)
	switch {
	case errors.Is(err, workflowdefinition.ErrMissingPath), errors.Is(err, workflowdefinition.ErrInvalidTraversal),
		errors.Is(err, workflowdefinition.ErrTooLarge):
		prepared.Task.Status = task.Failed
		prepared.Task.ErrorCode = "input_mapping_failed"
		return nil
	case err != nil:
		return err
	}
	err = service.dependencies.ValidateInput(ctx, taskSchema, input)
	if errors.Is(err, ErrInvalidInput) {
		prepared.Task.Status = task.Failed
		prepared.Task.ErrorCode = "invalid_task_input"
		return nil
	}
	if err != nil {
		return err
	}
	prepared.Task.Input = input
	prepared.Task.Status = task.Queued
	prepared.DispatchID = service.dependencies.NewID()
	return nil
}

func (service *runService) GetRun(ctx context.Context, scope tenant.TenantContext, runID string) (Run, error) {
	if !scope.ValidExecutionTenant() || !identity.ValidDurableIdentifier(runID) {
		return Run{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.GetRun(ctx, scope, runID)
}

func (service *runService) ListRuns(ctx context.Context, scope tenant.TenantContext, query RunQuery) (RunPage, error) {
	limit, err := pageSize(query.Limit, query.AfterID)
	if err != nil || !scope.ValidExecutionTenant() ||
		query.ScheduleID != "" && !identity.ValidDurableIdentifier(query.ScheduleID) {
		return RunPage{}, ErrInvalidRequest
	}
	query.Limit = limit + 1
	items, err := service.dependencies.Repository.ListRuns(ctx, scope, query)
	if err != nil {
		return RunPage{}, err
	}
	page := RunPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterID = items[limit-1].ID
	}
	return page, nil
}

func (service *runService) GetNode(ctx context.Context, scope tenant.TenantContext, runID, key string) (Node, error) {
	if !scope.ValidExecutionTenant() || !identity.ValidDurableIdentifier(runID) || !identity.ValidDurableIdentifier(key) {
		return Node{}, ErrInvalidRequest
	}
	return service.dependencies.Repository.GetNode(ctx, scope, runID, key)
}

func (service *runService) ListNodes(ctx context.Context, scope tenant.TenantContext, runID string, query NodeQuery) (NodePage, error) {
	limit, err := pageSize(query.Limit, query.AfterKey)
	if err != nil || !scope.ValidExecutionTenant() || !identity.ValidDurableIdentifier(runID) {
		return NodePage{}, ErrInvalidRequest
	}
	query.Limit = limit + 1
	items, err := service.dependencies.Repository.ListNodes(ctx, scope, runID, query)
	if err != nil {
		return NodePage{}, err
	}
	page := NodePage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterKey = items[limit-1].Key
	}
	return page, nil
}

func pageSize(limit int, cursor string) (int, error) {
	if limit < 0 || limit > 100 || cursor != "" && !identity.ValidDurableIdentifier(cursor) {
		return 0, ErrInvalidRequest
	}
	if limit == 0 {
		return 25, nil
	}
	return limit, nil
}

func canonicalSubmission(request SubmitRequest) (SubmitRequest, string, error) {
	if !identity.ValidIdempotencyKey(request.Key) ||
		(request.CorrelationID != "" && !identity.ValidIdempotencyKey(request.CorrelationID)) ||
		(request.Definition == nil) == (request.InlineDefinition == nil) {
		return SubmitRequest{}, "", ErrInvalidRequest
	}
	if request.Definition != nil && request.Definition.Version < 1 {
		return SubmitRequest{}, "", ErrInvalidRequest
	}
	input, err := canonicalInput(request.Input)
	if err != nil {
		return SubmitRequest{}, "", err
	}
	request.Input = input
	if request.InlineDefinition != nil {
		spec, err := workflowdefinition.NormalizeSpec(*request.InlineDefinition)
		if err != nil {
			return SubmitRequest{}, "", err
		}
		request.InlineDefinition = &spec
	}
	// Definition JSON documents must be encoded as JSON, including their
	// canonical content. Only the original declaration identifies a replay.
	var inlineHash string
	if request.InlineDefinition != nil {
		inlineHash, err = request.InlineDefinition.Fingerprint()
		if err != nil {
			return SubmitRequest{}, "", err
		}
	}
	payload, err := json.Marshal([]any{request.Definition, inlineHash, json.RawMessage(input)})
	if err != nil {
		return SubmitRequest{}, "", err
	}
	digest := sha256.Sum256(payload)
	return request, hex.EncodeToString(digest[:]), nil
}

func canonicalInput(raw []byte) ([]byte, error) {
	if len(raw) > MaxInputBytes {
		return nil, ErrTooLarge
	}
	input, err := jsondocument.Canonicalize(raw)
	if err != nil {
		return nil, ErrInvalidInput
	}
	if len(input) > MaxInputBytes {
		return nil, ErrTooLarge
	}
	return input, nil
}
