package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

type claimedAssignment struct {
	wire              protocol.Assignment
	definition        DefinitionReference
	window            ownershipWindow
	heartbeatInterval time.Duration
}

func (assignment claimedAssignment) task(checkpoints *checkpointManager) Task {
	var pending *PendingResume
	if assignment.wire.PendingResume != nil {
		pending = &PendingResume{SuspensionID: assignment.wire.PendingResume.SuspensionID, Input: assignment.wire.PendingResume.Input}
	}
	return Task{
		TaskID:              assignment.wire.TaskID,
		AttemptID:           assignment.wire.AttemptID,
		Definition:          assignment.definition,
		DefinitionVersionID: assignment.wire.DefinitionVersionID,
		Input:               assignment.wire.Input,
		CorrelationID:       assignment.wire.CorrelationID,
		FencingToken:        assignment.wire.FencingToken,
		DeadlineAt:          assignment.wire.DeadlineAt,
		LeaseExpiresAt:      assignment.wire.LeaseExpiresAt,
		CheckpointState:     assignment.wire.Checkpoint,
		CheckpointRevision:  assignment.wire.CheckpointRevision,
		PendingResume:       pending,
		SuspensionCount:     assignment.wire.SuspensionCount,
		MaxSuspensions:      assignment.wire.MaxSuspensions,
		FailureCount:        assignment.wire.FailureCount,
		MaxAttempts:         assignment.wire.MaxAttempts,
		checkpoints:         checkpoints,
	}
}

type ownershipWindow struct {
	leaseUntil time.Time
	deadline   time.Time
}

// Anchor relative time at the start of the successful HTTP request. This
// discounts the full round trip, including time spent awaiting the response.
func localOwnershipWindow(timing protocol.LeaseTiming, sentAt time.Time) (ownershipWindow, error) {
	if timing.LeaseExpiresAt.IsZero() || timing.DeadlineAt.IsZero() || timing.LeaseExpiresAt.After(timing.DeadlineAt) ||
		timing.LeaseRemainingMS < 0 || timing.LeaseRemainingMS > timing.DeadlineRemainingMS ||
		timing.DeadlineRemainingMS > (24*time.Hour).Milliseconds() {
		return ownershipWindow{}, errors.New("invalid ownership timing")
	}
	return ownershipWindow{
		leaseUntil: sentAt.Add(time.Duration(timing.LeaseRemainingMS) * time.Millisecond),
		deadline:   sentAt.Add(time.Duration(timing.DeadlineRemainingMS) * time.Millisecond),
	}, nil
}

func (window ownershipWindow) canAcceptRenewal(renewed ownershipWindow, receivedAt time.Time) bool {
	return receivedAt.Before(window.leaseUntil) && receivedAt.Before(renewed.leaseUntil)
}

func (window ownershipWindow) afterRenewal(renewed ownershipWindow) ownershipWindow {
	// Retain an earlier safe estimate for the fixed deadline. An existing
	// lease bound is still safe even if this response incurred a longer RTT.
	if renewed.deadline.Before(window.deadline) {
		window.deadline = renewed.deadline
	}
	if renewed.leaseUntil.After(window.leaseUntil) {
		window.leaseUntil = renewed.leaseUntil
	}
	if window.leaseUntil.After(window.deadline) {
		window.leaseUntil = window.deadline
	}
	return window
}

func renewOwnership(attemptCtx context.Context, client workerAPIClient, owner protocol.Heartbeat, assignment claimedAssignment) {
	window := assignment.window
	for attemptCtx.Err() == nil {
		remaining := time.Until(window.leaseUntil)
		if remaining <= 0 {
			return
		}
		heartbeatCtx, cancelHeartbeat := context.WithDeadline(attemptCtx, window.leaseUntil)
		pause(heartbeatCtx, heartbeatDelay(assignment.heartbeatInterval, remaining))
		renewed, err := client.renewLease(heartbeatCtx, owner)
		now := time.Now()
		cancelHeartbeat()
		if err != nil {
			return
		}
		if !window.canAcceptRenewal(renewed, now) {
			return
		}
		window = window.afterRenewal(renewed)
	}
}

func heartbeatDelay(interval, remaining time.Duration) time.Duration {
	// A short deadline or a slow claim response can leave less time than the normal cadence.
	return max(time.Millisecond, min(interval, remaining/3))
}
