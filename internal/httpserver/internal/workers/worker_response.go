package workers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

func writeWorkerOutcome(writer http.ResponseWriter, request *http.Request, err error) {
	switch {
	case err == nil:
		writer.WriteHeader(http.StatusNoContent)
	case errors.Is(err, execution.ErrInvalidRequest):
		writeError(writer, http.StatusBadRequest, "invalid_request", "invalid worker request")
	case errors.Is(err, taskdefinition.ErrNotFound):
		writeError(writer, http.StatusNotFound, "not_found", "definition version not found")
	case errors.Is(err, execution.ErrInvalidResult):
		writeError(writer, http.StatusUnprocessableEntity, "invalid_result", "invalid task result")
	case errors.Is(err, execution.ErrInvalidCheckpoint):
		writeError(writer, http.StatusUnprocessableEntity, "invalid_checkpoint", "checkpoint or resume acknowledgement is invalid")
	case errors.Is(err, execution.ErrInteractionConflict):
		writeError(writer, http.StatusConflict, "interaction_conflict", "operation conflicts with committed state")
	case errors.Is(err, execution.ErrStaleOwner):
		writeError(writer, http.StatusConflict, "stale_owner", "attempt ownership is no longer valid")
	case errors.Is(err, execution.ErrInteractionUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, taskdefinition.ErrUnavailable):
		writeError(writer, http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable")
	default:
		slog.ErrorContext(request.Context(), "worker operation failed",
			"operation", request.Method+" "+request.Pattern, "error", "execution storage failure")
		writeError(writer, http.StatusInternalServerError, "internal_error", "worker operation failed")
	}
}

func writeError(writer http.ResponseWriter, status int, code, message string) {
	writeJSON(writer, status, map[string]map[string]string{"error": {"code": code, "message": message}})
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func toLeaseTiming(timing execution.LeaseTiming) workerwire.LeaseTiming {
	return workerwire.LeaseTiming{
		LeaseExpiresAt:      timing.LeaseExpiresAt,
		DeadlineAt:          timing.DeadlineAt,
		LeaseRemainingMS:    timing.LeaseRemaining.Milliseconds(),
		DeadlineRemainingMS: timing.DeadlineRemaining.Milliseconds(),
	}
}

func toAssignmentResponse(assignment execution.Assignment) workerwire.Assignment {
	var pendingResume *workerwire.PendingResume
	if assignment.PendingResume != nil {
		pendingResume = &workerwire.PendingResume{SuspensionID: assignment.PendingResume.SuspensionID, Input: assignment.PendingResume.Input}
	}
	return workerwire.Assignment{
		Checkpoint:          assignment.Checkpoint,
		CheckpointRevision:  assignment.CheckpointRevision,
		PendingResume:       pendingResume,
		SuspensionCount:     assignment.SuspensionCount,
		MaxSuspensions:      assignment.MaxSuspensions,
		FailureCount:        assignment.FailureCount,
		MaxAttempts:         assignment.MaxAttempts,
		TaskID:              assignment.TaskID,
		AttemptID:           assignment.AttemptID,
		DefinitionVersionID: assignment.DefinitionVersionID,
		Input:               assignment.Input,
		CorrelationID:       assignment.CorrelationID,
		FencingToken:        assignment.FencingToken,
		LeaseTiming:         toLeaseTiming(assignment.LeaseTiming),
		HeartbeatIntervalMS: assignment.HeartbeatInterval.Milliseconds(),
	}
}
