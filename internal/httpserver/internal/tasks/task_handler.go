package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/el-capitan/internal/execution"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type IExecutionInspection interface {
	ListSuspensions(context.Context, tenant.TenantContext, string, execution.SuspensionQuery) (execution.SuspensionPage, error)
	GetSuspension(context.Context, tenant.TenantContext, execution.SuspensionTarget) (execution.SuspensionHistory, error)
	Resume(context.Context, tenant.TenantContext, execution.ResumeRequest) (execution.SuspensionTransition, error)
	Terminate(context.Context, tenant.TenantContext, execution.TerminateRequest) (execution.SuspensionTransition, error)
	ListTaskAttempts(context.Context, tenant.TenantContext, string, execution.AttemptQuery) (execution.AttemptPage, error)
}

type Handler struct {
	service task.IService
	history IExecutionInspection
	auth    *httpauth.Middleware
}

func NewHandler(service task.IService, history IExecutionInspection, auth *httpauth.Middleware) (*Handler, error) {
	if service == nil || history == nil || auth == nil {
		return nil, errors.New("task HTTP handler requires admission, attempt history and authentication")
	}
	return &Handler{service: service, history: history, auth: auth}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	protected := router.With(handler.auth.Tenant)
	protected.Post("/v1/tasks", handler.submit)
	protected.Get("/v1/tasks", handler.list)
	protected.Get("/v1/tasks/{task_id}", handler.get)
	protected.Get("/v1/tasks/{task_id}/attempts", handler.listAttempts)
	const suspensionsPath = "/v1/tasks/{task_id}/suspensions"
	protected.Get(suspensionsPath, handler.listSuspensions)
	protected.Get(suspensionsPath+"/{suspension_id}", handler.getSuspension)
	protected.Post(suspensionsPath+"/{suspension_id}/resume", handler.resume)
	protected.Post(suspensionsPath+"/{suspension_id}/terminate", handler.terminate)
}

func (handler *Handler) submit(writer http.ResponseWriter, request *http.Request) {
	submission, err := decodeSubmission(writer, request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	ctx := request.Context()
	accepted, created, err := handler.service.Submit(ctx, httpauth.TenantFrom(ctx), submission)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writer.Header().Set("Location", "/v1/tasks/"+accepted.ID)
	writer.Header().Set("X-Correlation-ID", accepted.CorrelationID)
	status := http.StatusOK
	if created {
		status = http.StatusAccepted
	}
	writeJSON(writer, status, toTaskResponse(accepted))
}

func (handler *Handler) get(writer http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery != "" {
		writeError(writer, request, task.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	found, err := handler.service.GetTask(ctx, httpauth.TenantFrom(ctx), chi.URLParam(request, "task_id"))
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writer.Header().Set("X-Correlation-ID", found.CorrelationID)
	writeJSON(writer, http.StatusOK, toTaskResponse(found))
}

func (handler *Handler) list(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := readPageQuery(request, "after_id", "status")
	if err != nil {
		writeError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.service.ListTasks(ctx, httpauth.TenantFrom(ctx), task.Query{AfterID: query.Get("after_id"), Limit: limit, Status: task.Status(query.Get("status"))})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	items := make([]taskResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, toTaskResponse(item))
	}
	writeJSON(writer, http.StatusOK, taskPageResponse{Items: items, NextAfterID: page.NextAfterID})
}

func (handler *Handler) listAttempts(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := readPageQuery(request, "after_number")
	if err != nil {
		writeError(writer, request, err)
		return
	}
	after, err := positiveField(query, "after_number")
	if err != nil {
		writeError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.history.ListTaskAttempts(ctx, httpauth.TenantFrom(ctx), chi.URLParam(request, "task_id"), execution.AttemptQuery{AfterNumber: after, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	items := make([]attemptResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, toAttemptResponse(item))
	}
	writeJSON(writer, http.StatusOK, attemptPageResponse{Items: items, NextAfterNumber: page.NextAfterNumber})
}

func writeError(writer http.ResponseWriter, request *http.Request, err error) {
	status, code, message := http.StatusBadRequest, "invalid_request", "invalid task request"
	switch {
	case errors.Is(err, errMediaType):
		status, code, message = http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json"
	case errors.Is(err, tenant.ErrSuspended):
		status, code, message = http.StatusForbidden, httpauth.TenantSuspendedCode, httpauth.TenantSuspendedMessage
	case errors.Is(err, task.ErrPayloadTooLarge):
		status, code, message = http.StatusRequestEntityTooLarge, "payload_too_large", "task input exceeded size limit"
	case errors.Is(err, task.ErrNotFound), errors.Is(err, taskdefinition.ErrNotFound):
		status, code, message = http.StatusNotFound, "not_found", "task or definition version not found"
	case errors.Is(err, execution.ErrInteractionConflict):
		status, code, message = http.StatusConflict, "interaction_conflict", "suspension is no longer eligible or key conflicts with committed state"
	case errors.Is(err, execution.ErrInvalidResumeInput):
		status, code, message = http.StatusUnprocessableEntity, "invalid_resume_input", "resume input is missing, too large or fails validation"
	case errors.Is(err, task.ErrConflict):
		status, code, message = http.StatusConflict, "idempotency_conflict", "submission key already has different content"
	case errors.Is(err, task.ErrInvalidInput):
		status, code, message = http.StatusUnprocessableEntity, "invalid_input", "task input does not match the definition"
	case errors.Is(err, taskpolicy.ErrInvalidPolicy):
		status, code, message = http.StatusUnprocessableEntity, "invalid_policy", "execution policy exceeded limits or is invalid"
	case errors.Is(err, task.ErrInvalidRequest), errors.Is(err, execution.ErrInvalidRequest), errors.Is(err, taskdefinition.ErrInvalidRequest):
	case errors.Is(err, execution.ErrInteractionUnavailable), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, taskdefinition.ErrUnavailable), errors.Is(err, task.ErrUnavailable):
		status, code, message = http.StatusServiceUnavailable, "temporarily_unavailable", "task storage temporarily unavailable"
	default:
		status, code, message = http.StatusInternalServerError, "internal_error", "task operation failed"
		slog.ErrorContext(request.Context(), "task operation failed", "operation", request.Method, "error", "task storage or contract failure")
	}
	writeJSON(writer, status, map[string]map[string]string{"error": {"code": code, "message": message}})
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func (handler *Handler) listSuspensions(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := readPageQuery(request, "after_number")
	if err != nil {
		writeError(writer, request, err)
		return
	}
	after, err := positiveField(query, "after_number")
	if err != nil {
		writeError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.history.ListSuspensions(ctx, httpauth.TenantFrom(ctx),
		chi.URLParam(request, "task_id"), execution.SuspensionQuery{AfterNumber: after, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	items := make([]suspensionSummaryResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, toSuspensionSummary(item))
	}
	writeJSON(writer, http.StatusOK, suspensionPageResponse{Items: items, NextAfterNumber: page.NextAfterNumber})
}

func (handler *Handler) getSuspension(writer http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery != "" {
		writeError(writer, request, task.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	history, err := handler.history.GetSuspension(ctx, httpauth.TenantFrom(ctx), suspensionTarget(request))
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, suspensionHistoryResponse{
		suspensionSummaryResponse: toSuspensionSummary(history.SuspensionSummary),
		Checkpoint:                history.Checkpoint, Request: history.Request, ResumeInputSchema: history.ResumeInputSchema,
		ResumeInput: history.ResumeInput, TerminationReason: history.TerminationReason,
	})
}

func (handler *Handler) resume(writer http.ResponseWriter, request *http.Request) {
	var body resumeBody
	key, err := decodeSuspensionTransition(writer, request, &body, execution.MaxInteractionBytes+4096)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	ctx := request.Context()
	result, err := handler.history.Resume(ctx, httpauth.TenantFrom(ctx), execution.ResumeRequest{
		SuspensionTarget: suspensionTarget(request), Key: key, Input: body.Input,
	})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, suspensionTransitionResponse(result))
}

func (handler *Handler) terminate(writer http.ResponseWriter, request *http.Request) {
	var body terminationBody
	// JSON escaping can expand the bounded reason by up to six bytes per character.
	key, err := decodeSuspensionTransition(writer, request, &body, execution.MaxTerminationReasonBytes*6+4096)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	ctx := request.Context()
	result, err := handler.history.Terminate(ctx, httpauth.TenantFrom(ctx), execution.TerminateRequest{
		SuspensionTarget: suspensionTarget(request), Key: key, Reason: body.Reason,
	})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, suspensionTransitionResponse(result))
}

func suspensionTarget(request *http.Request) execution.SuspensionTarget {
	return execution.SuspensionTarget{
		TaskID: chi.URLParam(request, "task_id"), SuspensionID: chi.URLParam(request, "suspension_id"),
	}
}
