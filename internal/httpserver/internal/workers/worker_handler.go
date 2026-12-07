// Package workers adapts the v1 worker HTTP protocol to execution operations.
package workers

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type Handler struct {
	executionService execution.IService
}

func NewHandler(executionService execution.IService) (*Handler, error) {
	if executionService == nil {
		return nil, errors.New("worker HTTP handler requires an execution service")
	}
	return &Handler{executionService: executionService}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	for _, path := range []string{workerwire.RegisterPath, workerwire.ClaimPath, workerwire.HeartbeatPath, workerwire.CompletePath} {
		router.HandleFunc(path, func(writer http.ResponseWriter, _ *http.Request) {
			writer.Header().Set("Allow", "POST")
			writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "use POST for worker operations")
		})
	}
	router.Post(workerwire.RegisterPath, handler.registerWorker)
	router.Post(workerwire.ClaimPath, handler.claimDispatch)
	router.Post(workerwire.HeartbeatPath, handler.renewLease)
	router.Post(workerwire.CompletePath, handler.completeAttempt)
}

func (handler *Handler) registerWorker(writer http.ResponseWriter, request *http.Request) {
	var registrationRequest workerwire.Registration
	if !decodeWorkerRequest(writer, request, &registrationRequest) {
		return
	}
	err := handler.executionService.RegisterWorker(request.Context(), execution.Registration{
		WorkerID:           registrationRequest.WorkerID,
		SupportedTaskTypes: registrationRequest.Types,
	})
	writeWorkerOutcome(writer, request, err)
}

func (handler *Handler) claimDispatch(writer http.ResponseWriter, request *http.Request) {
	var claimRequest workerwire.Claim
	if !decodeWorkerRequest(writer, request, &claimRequest) {
		return
	}
	assignment, err := handler.executionService.ClaimDispatch(request.Context(), execution.Claim{
		WorkerID: claimRequest.WorkerID, RequestID: claimRequest.RequestID,
		DispatchID: claimRequest.DispatchID, TaskID: claimRequest.TaskID, TaskType: claimRequest.Type,
	})
	if err != nil || assignment == nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	writer.Header().Set("X-Correlation-ID", assignment.CorrelationID)
	writeJSON(writer, http.StatusOK, workerwire.Assignment{
		JobID: assignment.JobID, TaskID: assignment.TaskID, AttemptID: assignment.AttemptID,
		Type: assignment.TaskType, Input: assignment.Input, CorrelationID: assignment.CorrelationID,
		FencingToken: assignment.FencingToken, LeaseTiming: toLeaseTiming(assignment.LeaseTiming),
		HeartbeatIntervalMS: assignment.HeartbeatInterval.Milliseconds(),
	})
}

func (handler *Handler) renewLease(writer http.ResponseWriter, request *http.Request) {
	var heartbeatRequest workerwire.Heartbeat
	if !decodeWorkerRequest(writer, request, &heartbeatRequest) {
		return
	}
	timing, err := handler.executionService.RenewLease(request.Context(), execution.Ownership{
		WorkerID: heartbeatRequest.WorkerID, TaskID: heartbeatRequest.TaskID, AttemptID: heartbeatRequest.AttemptID,
		FencingToken: heartbeatRequest.FencingToken,
	})
	if err != nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toLeaseTiming(timing))
}

func (handler *Handler) completeAttempt(writer http.ResponseWriter, request *http.Request) {
	var completionRequest workerwire.Completion
	if !decodeWorkerRequest(writer, request, &completionRequest) {
		return
	}
	err := handler.executionService.CompleteAttempt(request.Context(), execution.Completion{
		WorkerID: completionRequest.WorkerID, TaskID: completionRequest.TaskID, AttemptID: completionRequest.AttemptID,
		FencingToken: completionRequest.FencingToken, Result: completionRequest.Result, ErrorCode: completionRequest.ErrorCode,
	})
	writeWorkerOutcome(writer, request, err)
}
