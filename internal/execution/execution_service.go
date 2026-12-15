package execution

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type Service struct {
	executionRepository IExecutionRepository
	resultValidator     ResultValidator
	schemaValidator     taskdefinition.SchemaValidator
	definitions         IDefinitionResolver
	newID               func() string
	observer            ILifecycleObserver
}

func NewService(executionRepository IExecutionRepository, definitions IDefinitionResolver, resultValidator ResultValidator, schemaValidator taskdefinition.SchemaValidator, newID func() string, observer ILifecycleObserver) (*Service, error) {
	if executionRepository == nil || definitions == nil || resultValidator == nil || schemaValidator == nil || newID == nil {
		return nil, errors.New("execution requires a repository, definition resolver, result validator and ID generator")
	}
	return &Service{
		executionRepository: executionRepository,
		resultValidator:     resultValidator,
		schemaValidator:     schemaValidator,
		definitions:         definitions,
		newID:               newID,
		observer:            observer,
	}, nil
}

func (executionService *Service) RegisterWorker(ctx context.Context, scope tenant.TenantContext, registration Registration) ([]taskdefinition.VersionSummary, error) {
	if !scope.ValidExecutionTenant() || !identity.ValidDurableIdentifier(registration.WorkerID) ||
		len(registration.Capabilities) == 0 || len(registration.Capabilities) > MaxWorkerTaskTypes {
		return nil, ErrInvalidRequest
	}
	seen := make(map[taskdefinition.VersionReference]struct{}, len(registration.Capabilities))
	versions := make([]taskdefinition.VersionSummary, 0, len(registration.Capabilities))
	for _, capability := range registration.Capabilities {
		reference, err := capability.Normalize()
		if err != nil {
			return nil, ErrInvalidRequest
		}
		if _, duplicate := seen[reference]; duplicate {
			return nil, ErrInvalidRequest
		}
		version, err := executionService.definitions.GetVersion(ctx, scope, reference)
		if err != nil {
			return nil, err
		}
		seen[reference] = struct{}{}
		versions = append(versions, version.VersionSummary)
	}
	return versions, nil
}

func (executionService *Service) ClaimDispatch(ctx context.Context, scope tenant.TenantContext, claimRequest Claim) (*Assignment, error) {
	if !scope.ValidExecutionTenant() || !validDurableIdentifiers(claimRequest.WorkerID, claimRequest.RequestID, claimRequest.DispatchID, claimRequest.TaskID, claimRequest.DefinitionVersionID) {
		return nil, ErrInvalidRequest
	}
	attemptID := executionService.newID()
	if !identity.ValidDurableIdentifier(attemptID) {
		return nil, errors.New("attempt ID generator returned an invalid identifier")
	}
	return executionService.executionRepository.ClaimDispatch(ctx, scope, claimRequest, attemptID)
}

func (executionService *Service) RenewLease(ctx context.Context, scope tenant.TenantContext, owner Ownership) (LeaseTiming, error) {
	if !validOwnershipRequest(scope, owner) {
		return LeaseTiming{}, ErrInvalidRequest
	}
	timing, err := executionService.executionRepository.RenewLease(ctx, scope, owner)
	if err == nil {
		executionService.observe("heartbeat_renewed")
		slog.DebugContext(ctx, "task lease renewed", "tenant_id", scope.TenantID, "task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"worker_id", owner.WorkerID, "fencing_token", owner.FencingToken)
	} else if errors.Is(err, ErrStaleOwner) {
		executionService.observe("heartbeat_rejected")
		slog.DebugContext(ctx, "task lease renewal rejected", "tenant_id", scope.TenantID, "task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"worker_id", owner.WorkerID, "fencing_token", owner.FencingToken)
	}
	return timing, err
}

func (executionService *Service) observe(event string) {
	if executionService.observer != nil {
		executionService.observer.ObserveExecution(event)
	}
}

func (executionService *Service) CompleteAttempt(ctx context.Context, scope tenant.TenantContext, completion Completion) error {
	owner := Ownership{
		WorkerID:     completion.WorkerID,
		TaskID:       completion.TaskID,
		AttemptID:    completion.AttemptID,
		FencingToken: completion.FencingToken,
	}
	if !validOwnershipRequest(scope, owner) {
		return ErrInvalidRequest
	}
	completion, err := executionService.prepareCompletion(ctx, scope, owner, completion)
	if err != nil {
		return err
	}
	transition, err := executionService.executionRepository.FinalizeAttempt(ctx, scope, completion, completionFingerprint(completion))
	if transition.Status == "retry_wait" {
		executionService.observe("retry_scheduled")
	}
	if transition.Reason == AttemptsExhausted {
		executionService.observe("retry_exhausted")
	}
	return err
}

func (executionService *Service) prepareCompletion(ctx context.Context, scope tenant.TenantContext, owner Ownership, completion Completion) (Completion, error) {
	switch completion.ErrorCode {
	case "":
		result, err := executionService.validateResult(ctx, scope, completion.TaskID, completion.Result)
		if errors.Is(err, ErrInvalidResult) {
			// Invalid results cannot match a committed fingerprint. Prefer
			// stale-owner over a result error for a superseded attempt.
			if ownershipErr := executionService.executionRepository.CheckAttemptOwnership(ctx, scope, owner); ownershipErr != nil {
				return Completion{}, ownershipErr
			}
		}
		if err != nil {
			return Completion{}, err
		}
		completion.Result = result
	case HandlerFailed, RetryableFailure, PermanentFailure, InvalidResult, HandlerPanicked:
		if len(completion.Result) != 0 {
			return Completion{}, ErrInvalidRequest
		}
	default:
		return Completion{}, ErrInvalidRequest
	}
	return completion, nil
}

func completionFingerprint(completion Completion) string {
	// The failure code cannot occur as an unquoted JSON value.
	fingerprint := sha256.Sum256(append([]byte(completion.ErrorCode), completion.Result...))
	return hex.EncodeToString(fingerprint[:])
}

func (executionService *Service) validateResult(ctx context.Context, scope tenant.TenantContext, taskID string, result []byte) ([]byte, error) {
	if len(result) == 0 || len(result) > MaxResultBytes {
		return nil, ErrInvalidResult
	}
	outputSchema, err := executionService.executionRepository.GetTaskOutputSchema(ctx, scope, taskID)
	if err != nil {
		return nil, err
	}
	canonicalResult, err := executionService.resultValidator(ctx, outputSchema, result)
	if len(canonicalResult) > MaxResultBytes {
		return nil, ErrInvalidResult
	}
	return canonicalResult, err
}

func (executionService *Service) ListTaskAttempts(ctx context.Context, scope tenant.TenantContext, taskID string, query AttemptQuery) (AttemptPage, error) {
	if !scope.ValidExecutionTenant() || !identity.ValidDurableIdentifier(taskID) || query.AfterNumber < 0 || query.Limit < 0 || query.Limit > 100 {
		return AttemptPage{}, ErrInvalidRequest
	}
	if query.Limit == 0 {
		query.Limit = 25
	}
	limit := query.Limit
	query.Limit++
	attempts, err := executionService.executionRepository.ListTaskAttempts(ctx, scope, taskID, query)
	if err != nil {
		return AttemptPage{}, err
	}
	page := AttemptPage{Items: attempts}
	if len(attempts) > limit {
		page.Items = attempts[:limit]
		page.NextAfterNumber = attempts[limit-1].Number
	}
	return page, nil
}

func validDurableIdentifiers(identifiers ...string) bool {
	for _, identifier := range identifiers {
		if !identity.ValidDurableIdentifier(identifier) {
			return false
		}
	}
	return true
}

// Checkpoint validates opaque payloads before the repository commits the fenced write.
func (executionService *Service) Checkpoint(ctx context.Context, scope tenant.TenantContext, request CheckpointOperation) (int64, error) {
	if !validInteractionOperation(scope, request) {
		return 0, ErrInvalidRequest
	}
	schemas, err := executionService.executionRepository.GetInteractionSchemas(ctx, scope, request.TaskID)
	if err != nil {
		return 0, err
	}
	state, valid, err := executionService.validateDocument(ctx, request.State, schemas.CheckpointSchema, MaxCheckpointBytes)
	if err != nil {
		return 0, err
	}
	request.State = state
	fingerprint := interactionFingerprint("checkpoint", request)
	revision, err := executionService.executionRepository.Checkpoint(ctx, scope, request, fingerprint, valid)
	if err == nil {
		executionService.observe("checkpoint_accepted")
	}
	return revision, err
}

func (executionService *Service) Suspend(ctx context.Context, scope tenant.TenantContext, request SuspensionOperation) (SuspensionResult, error) {
	if !validInteractionOperation(scope, request.CheckpointOperation) {
		return SuspensionResult{}, ErrInvalidRequest
	}
	schemas, err := executionService.executionRepository.GetInteractionSchemas(ctx, scope, request.TaskID)
	if err != nil {
		return SuspensionResult{}, err
	}
	request, validationErr := executionService.prepareSuspension(ctx, request, schemas)
	if validationErr != nil {
		return SuspensionResult{}, validationErr
	}
	fingerprint := interactionFingerprint("suspend", request)
	result, committed, err := executionService.executionRepository.Suspend(ctx, scope, request, fingerprint, executionService.newID())
	if committed && err == nil {
		event := "task_suspended"
		if result.ErrorCode != "" {
			event = result.ErrorCode
		}
		executionService.observe(event)
		slog.InfoContext(ctx, "task suspension resolved", "task_id", request.TaskID, "tenant_id", scope.TenantID, "attempt_id", request.AttemptID,
			"suspension_id", result.SuspensionID, "error_code", result.ErrorCode)
	}
	return result, err
}

func (executionService *Service) prepareSuspension(ctx context.Context, request SuspensionOperation, schemas taskdefinition.InteractionSchemas) (SuspensionOperation, error) {
	state, checkpointValid, err := executionService.validateDocument(ctx, request.State, schemas.CheckpointSchema, MaxCheckpointBytes)
	if err != nil {
		return request, err
	}
	payload, requestValid, err := executionService.validateDocument(ctx, request.Request, schemas.SuspensionRequestSchema, MaxInteractionBytes)
	if err != nil {
		return request, err
	}
	request.State, request.Request = state, payload
	request.InvalidPayload = request.InvalidPayload || !checkpointValid || !requestValid
	if request.TimeoutMS != nil && (*request.TimeoutMS < 1 || *request.TimeoutMS > math.MaxInt64/int64(time.Millisecond)) {
		request.InvalidPayload = true
	}
	if len(request.ResumeInputSchema) > 0 {
		schema, canonical := canonicalInteraction(request.ResumeInputSchema, MaxInteractionBytes)
		request.ResumeInputSchema = schema
		request.InvalidPayload = request.InvalidPayload || !canonical
		if canonical {
			err := executionService.schemaValidator(ctx, schema)
			if err != nil && !errors.Is(err, ErrInvalidResumeInput) {
				return request, err
			}
			request.InvalidPayload = request.InvalidPayload || err != nil
		}
	}
	return request, nil
}

func (executionService *Service) validateDocument(ctx context.Context, raw, schema []byte, limit int) ([]byte, bool, error) {
	canonical, valid := canonicalInteraction(raw, limit)
	if !valid || len(schema) == 0 {
		return canonical, valid, nil
	}
	_, err := executionService.resultValidator(ctx, schema, canonical)
	if errors.Is(err, ErrInvalidResult) {
		return canonical, false, nil
	}
	return canonical, err == nil, err
}

func (executionService *Service) GetSuspension(ctx context.Context, scope tenant.TenantContext, target SuspensionTarget) (SuspensionHistory, error) {
	if !validSuspensionTarget(scope, target) {
		return SuspensionHistory{}, ErrInvalidRequest
	}
	return executionService.executionRepository.GetSuspension(ctx, scope, target)
}

func (executionService *Service) ListSuspensions(ctx context.Context, scope tenant.TenantContext, taskID string, query SuspensionQuery) (SuspensionPage, error) {
	if !scope.ValidExecutionTenant() || !validDurableIdentifiers(taskID) || query.AfterNumber < 0 || query.Limit < 0 || query.Limit > 100 {
		return SuspensionPage{}, ErrInvalidRequest
	}
	if query.Limit == 0 {
		query.Limit = 25
	}
	limit := query.Limit
	query.Limit++
	items, err := executionService.executionRepository.ListSuspensions(ctx, scope, taskID, query)
	if err != nil {
		return SuspensionPage{}, err
	}
	page := SuspensionPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterNumber = items[limit-1].Number
	}
	return page, nil
}

func (executionService *Service) Resume(ctx context.Context, scope tenant.TenantContext, request ResumeRequest) (SuspensionTransition, error) {
	if !validSuspensionTarget(scope, request.SuspensionTarget) || !identity.ValidIdempotencyKey(request.Key) {
		return SuspensionTransition{}, ErrInvalidRequest
	}
	input, valid, err := executionService.prepareResumeInput(ctx, scope, request)
	if err != nil {
		return SuspensionTransition{}, err
	}
	request.Input = input
	result, committed, err := executionService.executionRepository.Resume(ctx, scope, request,
		interactionFingerprint("resume", request.Input), executionService.newID(), valid)
	if committed && err == nil {
		executionService.observe("task_resumed")
		slog.InfoContext(ctx, "task resumed", "task_id", request.TaskID, "tenant_id", scope.TenantID, "suspension_id", request.SuspensionID)
	}
	return result, err
}

func (executionService *Service) prepareResumeInput(ctx context.Context, scope tenant.TenantContext, request ResumeRequest) ([]byte, bool, error) {
	suspension, err := executionService.executionRepository.GetSuspension(ctx, scope, request.SuspensionTarget)
	if err != nil {
		return nil, false, err
	}
	schemas, err := executionService.executionRepository.GetInteractionSchemas(ctx, scope, request.TaskID)
	if err != nil {
		return nil, false, err
	}
	input, valid, err := executionService.validateDocument(ctx, request.Input, schemas.ResumeInputSchema, MaxInteractionBytes)
	if err != nil {
		return nil, false, err
	}
	if valid {
		input, valid, err = executionService.validateDocument(ctx, input, suspension.ResumeInputSchema, MaxInteractionBytes)
		if err != nil {
			return nil, false, err
		}
	}
	return input, valid, nil
}

func (executionService *Service) Terminate(ctx context.Context, scope tenant.TenantContext, request TerminateRequest) (SuspensionTransition, error) {
	if !validSuspensionTarget(scope, request.SuspensionTarget) || !identity.ValidIdempotencyKey(request.Key) ||
		request.Reason == "" || len(request.Reason) > MaxTerminationReasonBytes || !utf8.ValidString(request.Reason) ||
		strings.ContainsRune(request.Reason, 0) {
		return SuspensionTransition{}, ErrInvalidRequest
	}
	result, committed, err := executionService.executionRepository.Terminate(ctx, scope, request, interactionFingerprint("terminate", request.Reason))
	if committed && err == nil {
		executionService.observe(SuspensionTerminated)
		slog.InfoContext(ctx, "task suspension terminated", "task_id", request.TaskID, "tenant_id", scope.TenantID, "suspension_id", request.SuspensionID)
	}
	return result, err
}

func validOwnershipRequest(scope tenant.TenantContext, owner Ownership) bool {
	return scope.ValidExecutionTenant() &&
		validDurableIdentifiers(owner.WorkerID, owner.TaskID, owner.AttemptID) &&
		owner.FencingToken > 0
}

func validInteractionOperation(scope tenant.TenantContext, request CheckpointOperation) bool {
	return validOwnershipRequest(scope, request.Ownership) &&
		identity.ValidDurableIdentifier(request.OperationID) &&
		request.ExpectedRevision >= 0
}

func validSuspensionTarget(scope tenant.TenantContext, target SuspensionTarget) bool {
	return scope.ValidExecutionTenant() && validDurableIdentifiers(target.TaskID, target.SuspensionID)
}

func canonicalInteraction(raw []byte, limit int) ([]byte, bool) {
	if len(raw) > limit {
		return raw, false
	}
	canonical, err := jsondocument.Canonicalize(raw)
	if err != nil || len(canonical) > limit {
		return raw, false
	}
	return canonical, true
}

func interactionFingerprint[T CheckpointOperation | SuspensionOperation | []byte | string](operation string, payload T) string {
	// The payload types contain only JSON-safe scalars and byte slices.
	encoded, _ := json.Marshal(payload)
	fingerprint := sha256.Sum256(append(append([]byte(operation), 0), encoded...))
	return hex.EncodeToString(fingerprint[:])
}
