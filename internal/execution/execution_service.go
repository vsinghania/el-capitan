package execution

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type Service struct {
	executionRepository IExecutionRepository
	resultValidator     IResultValidator
	newAttemptID        func() string
}

func NewService(executionRepository IExecutionRepository, resultValidator IResultValidator, newAttemptID func() string) (*Service, error) {
	if executionRepository == nil || resultValidator == nil || newAttemptID == nil {
		return nil, errors.New("execution requires a repository, result validator and ID generator")
	}
	return &Service{
		executionRepository: executionRepository,
		resultValidator:     resultValidator,
		newAttemptID:        newAttemptID,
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

func (executionService *Service) CompleteAttempt(ctx context.Context, completion Completion) error {
	if !validDurableIdentifiers(completion.WorkerID, completion.TaskID, completion.AttemptID) || completion.FencingToken < 1 {
		return ErrInvalidRequest
	}
	switch completion.ErrorCode {
	case "":
		if len(completion.Result) == 0 || len(completion.Result) > MaxResultBytes {
			return ErrInvalidResult
		}
		outputSchema, err := executionService.executionRepository.GetTaskOutputSchema(ctx, completion.TaskID)
		if err != nil {
			return err
		}
		canonicalResult, err := executionService.resultValidator.ValidateResult(ctx, outputSchema, completion.Result)
		if err != nil {
			return err
		}
		if len(canonicalResult) > MaxResultBytes {
			return ErrInvalidResult
		}
		completion.Result = canonicalResult
	case HandlerFailed:
		if len(completion.Result) != 0 {
			return ErrInvalidRequest
		}
	default:
		return ErrInvalidRequest
	}

	// The failure code cannot occur as an unquoted JSON value.
	completionFingerprint := sha256.Sum256(append([]byte(completion.ErrorCode), completion.Result...))
	return executionService.executionRepository.FinalizeAttempt(ctx, completion, hex.EncodeToString(completionFingerprint[:]))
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
