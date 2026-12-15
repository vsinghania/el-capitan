package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/identity"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/jsondocument"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

const checkpointWindow = 5 * time.Second

var (
	ErrCheckpointClosed    = errors.New("checkpoint operations are closed for this attempt")
	ErrCheckpointUncertain = errors.New("checkpoint revision could not be reconciled")
	ErrCheckpointRejected  = errors.New("checkpoint was rejected")
)

// HandlerResult represents exactly one success or suspension outcome.
type HandlerResult struct {
	Output     json.RawMessage
	Suspension *Suspension
}

func Success(output json.RawMessage) HandlerResult {
	return HandlerResult{Output: output}
}

func Suspend(outcome Suspension) HandlerResult {
	return HandlerResult{Suspension: &outcome}
}

// Suspension asks the engine to atomically checkpoint and end the attempt.
type Suspension struct {
	Checkpoint         json.RawMessage
	Request            json.RawMessage
	ResumeInputSchema  json.RawMessage
	Timeout            *time.Duration
	ConsumeResumeInput bool
}

type PendingResume struct {
	SuspensionID string
	Input        json.RawMessage
}

type CheckpointRequest struct {
	State              json.RawMessage
	ConsumeResumeInput bool
}

type checkpointManager struct {
	attemptCtx                   context.Context
	apiClient                    workerAPIClient
	owner                        protocol.Heartbeat
	stopForAuthenticationFailure func()

	closed    atomic.Bool
	gate      chan struct{} // Owns the revision and uncertainty state across a bounded write.
	revision  int64
	uncertain bool
}

func newCheckpointManager(ctx context.Context, client workerAPIClient, owner protocol.Heartbeat, revision int64, stop func()) *checkpointManager {
	return &checkpointManager{
		attemptCtx:                   ctx,
		apiClient:                    client,
		owner:                        owner,
		revision:                     revision,
		gate:                         make(chan struct{}, 1),
		stopForAuthenticationFailure: stop,
	}
}

func (manager *checkpointManager) checkpoint(ctx context.Context, request CheckpointRequest) error {
	if manager.closed.Load() {
		return ErrCheckpointClosed
	}
	select {
	case manager.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-manager.attemptCtx.Done():
		return manager.attemptCtx.Err()
	}
	defer func() { <-manager.gate }()
	if manager.closed.Load() {
		return ErrCheckpointClosed
	}
	if manager.uncertain {
		return ErrCheckpointUncertain
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := manager.attemptCtx.Err(); err != nil {
		return err
	}

	if !validInteractionDocument(request.State, 256<<10) {
		return ErrCheckpointRejected
	}
	operation := protocol.Checkpoint{
		Heartbeat:          manager.owner,
		OperationID:        identity.NewID(),
		ExpectedRevision:   new(manager.revision),
		State:              slices.Clone(request.State),
		ConsumeResumeInput: request.ConsumeResumeInput,
	}
	status, revision, err := manager.writeCheckpoint(ctx, operation)
	return manager.recordCheckpointResult(status, revision, err)
}

func (manager *checkpointManager) writeCheckpoint(ctx context.Context, operation protocol.Checkpoint) (int, int64, error) {
	callCtx, cancel := context.WithTimeout(ctx, checkpointWindow)
	stop := context.AfterFunc(manager.attemptCtx, cancel)
	status, revision, err := manager.sendCheckpoint(callCtx, operation)
	stop()
	cancel()
	if err != nil && !errors.Is(err, ErrWorkerAuthentication) && manager.attemptCtx.Err() == nil {
		// Ignore only caller cancellation for reconciliation. Loss of
		// ownership and worker shutdown still bound the identical retry.
		reconcileCtx, cancel := context.WithTimeout(manager.attemptCtx, checkpointWindow)
		status, revision, err = manager.sendCheckpoint(reconcileCtx, operation)
		cancel()
	}
	return status, revision, err
}

// The caller holds the gate while classifying the write and updating the revision.
func (manager *checkpointManager) recordCheckpointResult(status int, revision int64, err error) error {
	switch {
	case errors.Is(err, ErrWorkerAuthentication):
		manager.uncertain = true
		manager.stopForAuthenticationFailure()
		return err
	case err != nil || status == http.StatusConflict || status == 0:
		manager.uncertain = true
		return fmt.Errorf("%w: checkpoint HTTP status %d", ErrCheckpointUncertain, status)
	case status != http.StatusOK:
		return fmt.Errorf("%w: checkpoint HTTP status %d", ErrCheckpointRejected, status)
	default:
		manager.revision = revision
		return nil
	}
}

func (manager *checkpointManager) sendCheckpoint(ctx context.Context, operation protocol.Checkpoint) (int, int64, error) {
	var response protocol.CheckpointResult
	status, err := manager.apiClient.postWithRetry(ctx, protocol.CheckpointPath, operation, func(body []byte, _ time.Time) error {
		if err := json.Unmarshal(body, &response); err != nil || response.Revision != *operation.ExpectedRevision+1 {
			return ErrCheckpointUncertain
		}
		return nil
	})
	return status, response.Revision, err
}

// finish closes checkpointing and waits for an active operation to drain.
// An unknown revision is independent of whether the drain completed.
func (manager *checkpointManager) finish(ctx context.Context) (revision int64, known bool, err error) {
	manager.closed.Store(true)
	select {
	case manager.gate <- struct{}{}:
		defer func() { <-manager.gate }()
		return manager.revision, !manager.uncertain, ctx.Err()
	case <-ctx.Done():
		return 0, false, ctx.Err()
	}
}

func suspensionOperation(owner protocol.Heartbeat, revision int64, outcome Suspension, invalid bool) protocol.Suspension {
	operation := protocol.Suspension{
		Heartbeat:          owner,
		ExpectedRevision:   new(revision),
		OperationID:        identity.NewID(),
		Checkpoint:         outcome.Checkpoint,
		Request:            outcome.Request,
		ResumeInputSchema:  outcome.ResumeInputSchema,
		ConsumeResumeInput: outcome.ConsumeResumeInput,
		InvalidPayload:     invalid,
	}
	if !validInteractionDocument(outcome.Checkpoint, 256<<10) {
		operation.Checkpoint, operation.InvalidPayload = nil, true
	}
	if !validInteractionDocument(outcome.Request, 64<<10) {
		operation.Request, operation.InvalidPayload = nil, true
	}
	if len(outcome.ResumeInputSchema) > 0 && !validInteractionDocument(outcome.ResumeInputSchema, 64<<10) {
		operation.ResumeInputSchema, operation.InvalidPayload = nil, true
	}
	if outcome.Timeout != nil {
		operation.TimeoutMS = new(outcome.Timeout.Milliseconds())
		if *outcome.Timeout <= 0 || *outcome.Timeout%time.Millisecond != 0 {
			operation.InvalidPayload = true
		}
	}
	return operation
}

func decodeSuspensionOutcome(body []byte, _ time.Time) error {
	var outcome protocol.SuspensionResult
	if err := json.Unmarshal(body, &outcome); err != nil {
		return err
	}
	if (outcome.ErrorCode == "" && identity.ValidDurableIdentifier(outcome.SuspensionID)) ||
		(outcome.SuspensionID == "" && (outcome.ErrorCode == "invalid_suspension" || outcome.ErrorCode == "suspension_budget_exhausted")) {
		return nil
	}
	return errors.New("invalid suspension response")
}

func validInteractionDocument(raw json.RawMessage, maxBytes int) bool {
	if len(raw) == 0 || len(raw) > maxBytes {
		return false
	}
	_, err := jsondocument.Decode(raw)
	return err == nil
}
