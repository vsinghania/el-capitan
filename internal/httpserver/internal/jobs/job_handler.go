// Package jobs translates job HTTP requests into transport-independent use cases.
package jobs

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/job"
)

type Handler struct {
	jobService     job.IService
	attemptHistory IAttemptHistory
}

func NewHandler(jobService job.IService, attemptHistory IAttemptHistory) (*Handler, error) {
	if jobService == nil {
		return nil, errors.New("job HTTP handler requires a job service")
	}
	return &Handler{jobService: jobService, attemptHistory: attemptHistory}, nil
}

// RegisterRoutes mounts job endpoints on a caller-owned router. It does not
// start a server or install process-wide middleware and operational endpoints.
func (handler *Handler) RegisterRoutes(router chi.Router) {
	router.HandleFunc("/v1/jobs", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Allow", "POST")
		writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "use POST for submissions")
	})
	router.HandleFunc("/v1/jobs/{id}", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Allow", "GET, HEAD")
		writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "use GET for inspection")
	})
	// Register specific methods after the all-method fallbacks so they take
	// precedence while other methods retain the existing JSON 405 responses.
	router.Post("/v1/jobs", handler.submit)
	router.Get("/v1/jobs/{id}", handler.getJob)
	router.Head("/v1/jobs/{id}", handler.getJob)
	if handler.attemptHistory != nil {
		router.HandleFunc("/v1/jobs/{id}/attempts", func(writer http.ResponseWriter, _ *http.Request) {
			writer.Header().Set("Allow", "GET, HEAD")
			writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "use GET for inspection")
		})
		router.Get("/v1/jobs/{id}/attempts", handler.getAttempts)
		router.Head("/v1/jobs/{id}/attempts", handler.getAttempts)
	}
}

func writeJobError(writer http.ResponseWriter, request *http.Request, err error) {
	switch {
	case errors.Is(err, job.ErrInvalidRequest):
		writeError(writer, http.StatusBadRequest, "invalid_input", "submission validation failed")
	case errors.Is(err, job.ErrPayloadTooLarge):
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "input exceeded 64 KiB")
	case errors.Is(err, job.ErrSubmissionConflict):
		writeError(writer, http.StatusConflict, "idempotency_conflict", "key already has different content")
	case errors.Is(err, job.ErrNotFound):
		writeError(writer, http.StatusNotFound, "not_found", "job not found")
	case errors.Is(err, job.ErrBrokerUnavailable):
		writeError(writer, http.StatusServiceUnavailable, "broker_unavailable", "new submissions are temporarily unavailable")
	case errors.Is(err, job.ErrTemporarilyUnavailable), errors.Is(err, context.DeadlineExceeded):
		writeError(writer, http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable")
	case errors.Is(err, context.Canceled):
		writeError(writer, http.StatusServiceUnavailable, "request_cancelled", "request was cancelled")
	default:
		slog.ErrorContext(request.Context(), "HTTP operation failed",
			"operation", request.Method+" "+request.Pattern,
			"error", "internal operation failure",
		)
		writeError(writer, http.StatusInternalServerError, "internal_error", "internal operation failed")
	}
}

func (handler *Handler) getJob(writer http.ResponseWriter, request *http.Request) {
	jobID, err := inspectionIdentifier(request)
	if err != nil {
		writeJobError(writer, request, err)
		return
	}
	inspectedJob, err := handler.jobService.GetJob(request.Context(), jobID)
	if err != nil {
		writeJobError(writer, request, err)
		return
	}
	writer.Header().Set("X-Correlation-ID", inspectedJob.CorrelationID)
	writeJSON(writer, http.StatusOK, toJobResponse(inspectedJob))
}

func (handler *Handler) submit(writer http.ResponseWriter, request *http.Request) {
	submission, requestError := decodeSubmissionRequest(writer, request)
	if requestError != nil {
		writeError(writer, requestError.status, requestError.code, requestError.message)
		return
	}
	acceptedJob, jobCreated, err := handler.jobService.Submit(request.Context(), submission)
	if err != nil {
		writeJobError(writer, request, err)
		return
	}
	status := http.StatusOK
	if jobCreated {
		status = http.StatusAccepted
	}
	writer.Header().Set("Location", "/v1/jobs/"+acceptedJob.ID)
	writer.Header().Set("X-Correlation-ID", acceptedJob.CorrelationID)
	writeJSON(writer, status, toJobResponse(acceptedJob))
}

func (handler *Handler) getAttempts(writer http.ResponseWriter, request *http.Request) {
	jobID, err := inspectionIdentifier(request)
	if err != nil {
		writeJobError(writer, request, err)
		return
	}
	attempts, err := handler.attemptHistory.ListJobAttempts(request.Context(), jobID)
	switch {
	case errors.Is(err, execution.ErrInvalidRequest):
		writeJobError(writer, request, job.ErrInvalidRequest)
	case errors.Is(err, execution.ErrJobNotFound):
		writeJobError(writer, request, job.ErrNotFound)
	case err != nil:
		writeJobError(writer, request, err)
	default:
		writeJSON(writer, http.StatusOK, toAttemptsResponse(attempts))
	}
}
