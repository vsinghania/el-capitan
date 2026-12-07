package execution

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type Service struct {
	executionRepository IExecutionRepository
	resultValidator     IResultValidator
	newAttemptID        func() string
	observer            ILifecycleObserver
}

func NewService(executionRepository IExecutionRepository, resultValidator IResultValidator, newAttemptID func() string, observer ILifecycleObserver) (*Service, error) {
	if executionRepository == nil || resultValidator == nil || newAttemptID == nil {
		return nil, errors.New("execution requires a repository, result validator and ID generator")
	}
	return &Service{
		executionRepository: executionRepository,
		resultValidator:     resultValidator,
		newAttemptID:        newAttemptID,
		observer:            observer,
	}, nil
}

func (executionService *Service) RegisterWorker(ctx context.Context, registration Registration) error {
	if !identity.ValidDurableIdentifier(registration.WorkerID) || len(registration.SupportedTaskTypes) == 0 || len(registration.SupportedTaskTypes) > MaxWorkerTaskTypes {
		return ErrInvalidRequest
	}
	declaredTaskTypes := make(map[string]struct{}, len(registration.SupportedTaskTypes))
	for _, taskType := range registration.SupportedTaskTypes {
		if _, alreadyDeclared := declaredTaskTypes[taskType]; alreadyDeclared || task.ValidateType(taskType) != nil {
			return ErrInvalidRequest
		}
		declaredTaskTypes[taskType] = struct{}{}
	}
	registeredTaskTypeCount, err := executionService.executionRepository.CountRegisteredTaskTypes(ctx, registration.SupportedTaskTypes)
	if err != nil {
		return fmt.Errorf("check worker task types: %w", err)
	}
	if registeredTaskTypeCount != len(registration.SupportedTaskTypes) {
		return ErrInvalidRequest
	}
	return nil
}

func (executionService *Service) ClaimDispatch(ctx context.Context, claimRequest Claim) (*Assignment, error) {
	if !validDurableIdentifiers(claimRequest.WorkerID, claimRequest.RequestID, claimRequest.DispatchID, claimRequest.TaskID) ||
		task.ValidateType(claimRequest.TaskType) != nil {
		return nil, ErrInvalidRequest
	}
	attemptID := executionService.newAttemptID()
	if !identity.ValidDurableIdentifier(attemptID) {
		return nil, errors.New("attempt ID generator returned an invalid identifier")
	}
	return executionService.executionRepository.ClaimDispatch(ctx, claimRequest, attemptID)
}

func (executionService *Service) RenewLease(ctx context.Context, owner Ownership) (LeaseTiming, error) {
	if !validDurableIdentifiers(owner.WorkerID, owner.TaskID, owner.AttemptID) || owner.FencingToken < 1 {
		return LeaseTiming{}, ErrInvalidRequest
	}
	timing, err := executionService.executionRepository.RenewLease(ctx, owner)
	if err == nil {
		executionService.observe("heartbeat_renewed")
		slog.DebugContext(ctx, "task lease renewed", "task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"worker_id", owner.WorkerID, "fencing_token", owner.FencingToken)
	} else if errors.Is(err, ErrStaleOwner) {
		executionService.observe("heartbeat_rejected")
		slog.DebugContext(ctx, "task lease renewal rejected", "task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"worker_id", owner.WorkerID, "fencing_token", owner.FencingToken)
	}
	return timing, err
}

func (executionService *Service) observe(event string) {
	if executionService.observer != nil {
		executionService.observer.ObserveExecution(event)
	}
}

func (executionService *Service) CompleteAttempt(ctx context.Context, completion Completion) error {
	if !validDurableIdentifiers(completion.WorkerID, completion.TaskID, completion.AttemptID) || completion.FencingToken < 1 {
		return ErrInvalidRequest
	}
	switch completion.ErrorCode {
	case "":
		result, err := executionService.validateResult(ctx, completion.TaskID, completion.Result)
		if errors.Is(err, ErrInvalidResult) {
			// Invalid results cannot match a committed fingerprint. Prefer
			// stale-owner over a result error for a superseded attempt.
			owner := Ownership{
				WorkerID: completion.WorkerID, TaskID: completion.TaskID,
				AttemptID: completion.AttemptID, FencingToken: completion.FencingToken,
			}
			if ownershipErr := executionService.executionRepository.CheckAttemptOwnership(ctx, owner); ownershipErr != nil {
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
	transition, err := executionService.executionRepository.FinalizeAttempt(ctx, completion, hex.EncodeToString(completionFingerprint[:]))
	if transition.Status == "retry_wait" {
		executionService.observe("retry_scheduled")
	}
	if transition.Reason == AttemptsExhausted {
		executionService.observe("retry_exhausted")
	}
	return err
}

func (executionService *Service) validateResult(ctx context.Context, taskID string, result []byte) ([]byte, error) {
	if len(result) == 0 || len(result) > MaxResultBytes {
		return nil, ErrInvalidResult
	}
	outputSchema, err := executionService.executionRepository.GetTaskOutputSchema(ctx, taskID)
	if err != nil {
		return nil, err
	}
	canonicalResult, err := executionService.resultValidator.ValidateResult(ctx, outputSchema, result)
	if len(canonicalResult) > MaxResultBytes {
		return nil, ErrInvalidResult
	}
	return canonicalResult, err
}

func (executionService *Service) ListJobAttempts(ctx context.Context, jobID string) ([]Attempt, error) {
	if !identity.ValidDurableIdentifier(jobID) {
		return nil, ErrInvalidRequest
	}
	return executionService.executionRepository.ListJobAttempts(ctx, jobID)
}

func validDurableIdentifiers(identifiers ...string) bool {
	for _, identifier := range identifiers {
		if !identity.ValidDurableIdentifier(identifier) {
			return false
		}
	}
	return true
}
