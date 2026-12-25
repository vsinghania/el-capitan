package execution

import (
	"context"
	"time"

	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type IService interface {
	Checkpoint(context.Context, tenant.TenantContext, CheckpointOperation) (int64, error)
	Suspend(context.Context, tenant.TenantContext, SuspensionOperation) (SuspensionResult, error)
	GetSuspension(context.Context, tenant.TenantContext, SuspensionTarget) (SuspensionHistory, error)
	ListSuspensions(context.Context, tenant.TenantContext, string, SuspensionQuery) (SuspensionPage, error)
	Resume(context.Context, tenant.TenantContext, ResumeRequest) (SuspensionTransition, error)
	Terminate(context.Context, tenant.TenantContext, TerminateRequest) (SuspensionTransition, error)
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
	Checkpoint(ctx context.Context, owner tenant.TenantContext, request CheckpointOperation, fingerprint string, validPayload bool) (int64, error)
	Suspend(ctx context.Context, owner tenant.TenantContext, request SuspensionOperation, fingerprint, suspensionID string) (SuspensionResult, bool, error)
	GetInteractionSchemas(context.Context, tenant.TenantContext, string) (taskdefinition.InteractionSchemas, error)
	GetSuspension(context.Context, tenant.TenantContext, SuspensionTarget) (SuspensionHistory, error)
	ListSuspensions(context.Context, tenant.TenantContext, string, SuspensionQuery) ([]SuspensionSummary, error)
	Resume(ctx context.Context, owner tenant.TenantContext, request ResumeRequest, fingerprint, dispatchID string, validPayload bool) (SuspensionTransition, bool, error)
	Terminate(ctx context.Context, owner tenant.TenantContext, request TerminateRequest, fingerprint string) (SuspensionTransition, bool, error)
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
	RecoverExpired(ctx context.Context, limit int) (SweepResult, error)
	ActivateRetries(ctx context.Context, limit int) (SweepResult, error)
	ReconcileDispatches(ctx context.Context, limit int, staleAge time.Duration) (SweepResult, error)
	ExpireSuspensions(ctx context.Context, limit int) (SweepResult, error)
}

// ILifecycleObserver receives bounded execution labels and aggregate scan observations.
type ILifecycleObserver interface {
	ObserveExecution(event string)
	ObserveExecutionSweep(kind SweepKind, result SweepResult, failed bool)
}
