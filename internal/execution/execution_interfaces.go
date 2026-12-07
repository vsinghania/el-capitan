package execution

import (
	"context"
	"time"
)

type IService interface {
	RegisterWorker(ctx context.Context, registration Registration) error
	ClaimDispatch(ctx context.Context, claimRequest Claim) (*Assignment, error)
	RenewLease(ctx context.Context, owner Ownership) (LeaseTiming, error)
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
	CheckAttemptOwnership(ctx context.Context, owner Ownership) error
	RenewLease(ctx context.Context, owner Ownership) (LeaseTiming, error)
	FinalizeAttempt(ctx context.Context, completion Completion, completionFingerprint string) (Transition, error)
	ListJobAttempts(ctx context.Context, jobID string) ([]Attempt, error)
}

// IResultValidator validates and canonicalizes a JSON result with the stored schema.
type IResultValidator interface {
	ValidateResult(ctx context.Context, outputSchemaJSON, resultJSON []byte) ([]byte, error)
}

// ILifecycleRepository runs bounded sweeps, committing related state and outbox
// changes atomically per task. It reports committed transitions even on partial failure.
type ILifecycleRepository interface {
	Sweep(ctx context.Context, kind SweepKind, limit int, staleAge time.Duration) (SweepResult, error)
}

// ILifecycleObserver receives bounded execution labels and aggregate scan observations.
type ILifecycleObserver interface {
	ObserveExecution(event string)
	ObserveExecutionSweep(kind SweepKind, result SweepResult, failed bool)
}
