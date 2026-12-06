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
	repository IExecutionRepository
	results    IResultValidator
	newID      func() string
}

func NewService(repository IExecutionRepository, results IResultValidator, newID func() string) (*Service, error) {
	if repository == nil || results == nil || newID == nil {
		return nil, errors.New("execution requires a repository, result validator and ID generator")
	}
	return &Service{repository: repository, results: results, newID: newID}, nil
}

func (service *Service) Register(ctx context.Context, request Registration) error {
	if !identity.ValidDurableIdentifier(request.WorkerID) || len(request.Types) == 0 || len(request.Types) > MaxTypes {
		return ErrInvalidRequest
	}
	seen := make(map[string]struct{}, len(request.Types))
	for _, taskType := range request.Types {
		if _, exists := seen[taskType]; exists || task.ValidateType(taskType) != nil {
			return ErrInvalidRequest
		}
		seen[taskType] = struct{}{}
	}
	count, err := service.repository.RegisteredTypes(ctx, request.Types)
	if err != nil {
		return fmt.Errorf("check worker task types: %w", err)
	}
	if count != len(request.Types) {
		return ErrInvalidRequest
	}
	return nil
}

func (service *Service) Claim(ctx context.Context, request Claim) (*Assignment, error) {
	if !validIdentifiers(request.WorkerID, request.RequestID, request.DispatchID, request.TaskID) ||
		task.ValidateType(request.Type) != nil {
		return nil, ErrInvalidRequest
	}
	attemptID := service.newID()
	if !identity.ValidDurableIdentifier(attemptID) {
		return nil, errors.New("attempt ID generator returned an invalid identifier")
	}
	return service.repository.Claim(ctx, request, attemptID)
}

func (service *Service) Complete(ctx context.Context, request Completion) error {
	if !validIdentifiers(request.WorkerID, request.TaskID, request.AttemptID) || request.FencingToken < 1 {
		return ErrInvalidRequest
	}
	switch request.ErrorCode {
	case "":
		if len(request.Result) == 0 || len(request.Result) > MaxResult {
			return ErrInvalidResult
		}
		schema, err := service.repository.OutputSchema(ctx, request.TaskID)
		if err != nil {
			return err
		}
		result, err := service.results.ValidateResult(ctx, schema, request.Result)
		if err != nil {
			return err
		}
		if len(result) > MaxResult {
			return ErrInvalidResult
		}
		request.Result = result
	case HandlerFailed:
		if len(request.Result) != 0 {
			return ErrInvalidRequest
		}
	default:
		return ErrInvalidRequest
	}

	// The failure code cannot occur as an unquoted JSON value.
	fingerprint := sha256.Sum256(append([]byte(request.ErrorCode), request.Result...))
	return service.repository.Resolve(ctx, request, hex.EncodeToString(fingerprint[:]))
}

func (service *Service) ListAttempts(ctx context.Context, jobID string) ([]Attempt, error) {
	if !identity.ValidDurableIdentifier(jobID) {
		return nil, ErrInvalidRequest
	}
	return service.repository.ListAttempts(ctx, jobID)
}

func validIdentifiers(values ...string) bool {
	for _, value := range values {
		if !identity.ValidDurableIdentifier(value) {
			return false
		}
	}
	return true
}
