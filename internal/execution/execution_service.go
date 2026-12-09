package execution

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type Service struct {
	executionRepository IExecutionRepository
	resultValidator     ResultValidator
	definitions         IDefinitionResolver
	newAttemptID        func() string
	observer            ILifecycleObserver
}

func NewService(executionRepository IExecutionRepository, definitions IDefinitionResolver, resultValidator ResultValidator, newAttemptID func() string, observer ILifecycleObserver) (*Service, error) {
	if executionRepository == nil || definitions == nil || resultValidator == nil || newAttemptID == nil {
		return nil, errors.New("execution requires a repository, definition resolver, result validator and ID generator")
	}
	return &Service{
		executionRepository: executionRepository,
		resultValidator:     resultValidator,
		definitions:         definitions,
		newAttemptID:        newAttemptID,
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
	attemptID := executionService.newAttemptID()
	if !identity.ValidDurableIdentifier(attemptID) {
		return nil, errors.New("attempt ID generator returned an invalid identifier")
	}
	return executionService.executionRepository.ClaimDispatch(ctx, scope, claimRequest, attemptID)
}

func (executionService *Service) RenewLease(ctx context.Context, scope tenant.TenantContext, owner Ownership) (LeaseTiming, error) {
	if !scope.ValidExecutionTenant() || !validDurableIdentifiers(owner.WorkerID, owner.TaskID, owner.AttemptID) || owner.FencingToken < 1 {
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
	if !scope.ValidExecutionTenant() || !validDurableIdentifiers(completion.WorkerID, completion.TaskID, completion.AttemptID) || completion.FencingToken < 1 {
		return ErrInvalidRequest
	}
	switch completion.ErrorCode {
	case "":
		result, err := executionService.validateResult(ctx, scope, completion.TaskID, completion.Result)
		if errors.Is(err, ErrInvalidResult) {
			// Invalid results cannot match a committed fingerprint. Prefer
			// stale-owner over a result error for a superseded attempt.
			owner := Ownership{
				WorkerID: completion.WorkerID, TaskID: completion.TaskID,
				AttemptID: completion.AttemptID, FencingToken: completion.FencingToken,
			}
			if ownershipErr := executionService.executionRepository.CheckAttemptOwnership(ctx, scope, owner); ownershipErr != nil {
				return ownershipErr
			}
		}
		if err != nil {
			return err
		}
		completion.Result = result
	case HandlerFailed, RetryableFailure, PermanentFailure, InvalidResult, HandlerPanicked:
		if len(completion.Result) != 0 {
			return ErrInvalidRequest
		}
	default:
		return ErrInvalidRequest
	}

	// The failure code cannot occur as an unquoted JSON value.
	completionFingerprint := sha256.Sum256(append([]byte(completion.ErrorCode), completion.Result...))
	transition, err := executionService.executionRepository.FinalizeAttempt(ctx, scope, completion, hex.EncodeToString(completionFingerprint[:]))
	if transition.Status == "retry_wait" {
		executionService.observe("retry_scheduled")
	}
	if transition.Reason == AttemptsExhausted {
		executionService.observe("retry_exhausted")
	}
	return err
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
