package execution

import "context"

type IService interface {
	RegisterWorker(ctx context.Context, registration Registration) error
	ClaimDispatch(ctx context.Context, claimRequest Claim) (*Assignment, error)
	CompleteAttempt(ctx context.Context, completion Completion) error
	ListJobAttempts(ctx context.Context, jobID string) ([]Attempt, error)
}

// IExecutionRepository serializes ownership changes on the named task.
// A nil assignment denotes an obsolete dispatch. ClaimDispatch and FinalizeAttempt replay
// committed requests and check deadlines using the authoritative store's clock.
type IExecutionRepository interface {
	CountRegisteredTaskTypes(ctx context.Context, taskTypes []string) (int, error)
	ClaimDispatch(ctx context.Context, claimRequest Claim, attemptID string) (*Assignment, error)
	GetTaskOutputSchema(ctx context.Context, taskID string) ([]byte, error)
	FinalizeAttempt(ctx context.Context, completion Completion, completionFingerprint string) error
	ListJobAttempts(ctx context.Context, jobID string) ([]Attempt, error)
}

// IResultValidator validates and canonicalizes a JSON result with the stored schema.
type IResultValidator interface {
	ValidateResult(ctx context.Context, outputSchemaJSON, resultJSON []byte) ([]byte, error)
}
