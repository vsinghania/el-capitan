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
	execution execution.IService
}

func NewHandler(service execution.IService) (*Handler, error) {
	if service == nil {
		return nil, errors.New("worker HTTP handler requires an execution service")
	}
	return &Handler{execution: service}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	for _, path := range []string{workerwire.RegisterPath, workerwire.ClaimPath, workerwire.CompletePath} {
		router.HandleFunc(path, func(writer http.ResponseWriter, _ *http.Request) {
			writer.Header().Set("Allow", "POST")
			writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "use POST for worker operations")
		})
	}
	router.Post(workerwire.RegisterPath, handler.register)
	router.Post(workerwire.ClaimPath, handler.claim)
	router.Post(workerwire.CompletePath, handler.complete)
}

func (handler *Handler) register(writer http.ResponseWriter, request *http.Request) {
	var payload workerwire.Registration
	if !readRequest(writer, request, &payload) {
		return
	}
	err := handler.execution.Register(request.Context(), execution.Registration{
		WorkerID: payload.WorkerID,
		Types:    payload.Types,
	})
	writeOutcome(writer, request, err)
}

func (handler *Handler) claim(writer http.ResponseWriter, request *http.Request) {
	var payload workerwire.Claim
	if !readRequest(writer, request, &payload) {
		return
	}
	assignment, err := handler.execution.Claim(request.Context(), execution.Claim{
		WorkerID: payload.WorkerID, RequestID: payload.RequestID,
		DispatchID: payload.DispatchID, TaskID: payload.TaskID, Type: payload.Type,
	})
	if err != nil || assignment == nil {
		writeOutcome(writer, request, err)
		return
	}
	writer.Header().Set("X-Correlation-ID", assignment.CorrelationID)
	writeJSON(writer, http.StatusOK, workerwire.Assignment{
		JobID: assignment.JobID, TaskID: assignment.TaskID, AttemptID: assignment.AttemptID,
		Type: assignment.Type, Input: assignment.Input, CorrelationID: assignment.CorrelationID,
		FencingToken: assignment.FencingToken, DeadlineAt: assignment.DeadlineAt,
	})
}

func (handler *Handler) complete(writer http.ResponseWriter, request *http.Request) {
	var payload workerwire.Completion
	if !readRequest(writer, request, &payload) {
		return
	}
	err := handler.execution.Complete(request.Context(), execution.Completion{
		WorkerID: payload.WorkerID, TaskID: payload.TaskID, AttemptID: payload.AttemptID,
		FencingToken: payload.FencingToken, Result: payload.Result, ErrorCode: payload.ErrorCode,
	})
	writeOutcome(writer, request, err)
}
