package execution

import (
	"context"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"time"
)

type IService interface {
	RegisterWorker(ctx context.Context, scope tenant.TenantContext, registration Registration) ([]taskdefinition.VersionSummary, error)
	ClaimDispatch(ctx context.Context, scope tenant.TenantContext, claimRequest Claim) (*Assignment, error)
	RenewLease(ctx context.Context, scope tenant.TenantContext, owner Ownership) (LeaseTiming, error)
	CompleteAttempt(ctx context.Context, scope tenant.TenantContext, completion Completion) error
	ListTaskAttempts(ctx context.Context, scope tenant.TenantContext, taskID string, query AttemptQuery) (AttemptPage, error)
}

// IExecutionRepository serializes ownership changes on the named task.
// A nil assignment denotes an obsolete dispatch. ClaimDispatch and FinalizeAttempt replay
// committed requests and check deadlines using the authoritative store's clock.
type IExecutionRepository interface {
	ClaimDispatch(ctx context.Context, scope tenant.TenantContext, claimRequest Claim, attemptID string) (*Assignment, error)
	GetTaskOutputSchema(ctx context.Context, scope tenant.TenantContext, taskID string) ([]byte, error)
	CheckAttemptOwnership(ctx context.Context, scope tenant.TenantContext, owner Ownership) error
	RenewLease(ctx context.Context, scope tenant.TenantContext, owner Ownership) (LeaseTiming, error)
	FinalizeAttempt(ctx context.Context, scope tenant.TenantContext, completion Completion, completionFingerprint string) (Transition, error)
	ListTaskAttempts(ctx context.Context, scope tenant.TenantContext, taskID string, query AttemptQuery) ([]Attempt, error)
}

// ResultValidator validates and canonicalizes a JSON result with the stored schema.
type ResultValidator func(ctx context.Context, outputSchemaJSON, resultJSON []byte) ([]byte, error)

type IDefinitionResolver interface {
	GetVersion(context.Context, tenant.TenantContext, taskdefinition.VersionReference) (taskdefinition.Version, error)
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
