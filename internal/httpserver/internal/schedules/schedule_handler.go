package schedules

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const (
	schedulesPath = "/v1/schedules"
	schedulePath  = schedulesPath + "/{schedule_id}"
)

type Handler struct {
	service      schedule.IService
	authenticate func(http.Handler) http.Handler
}

func NewHandler(service schedule.IService, middleware *httpauth.Middleware) (*Handler, error) {
	if service == nil {
		return nil, errors.New("schedule handler requires a service")
	}
	return &Handler{service: service, authenticate: middleware.Tenant}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.authenticate)
	router.Post(schedulesPath, handler.create)
	router.Get(schedulesPath, handler.list)
	router.Head(schedulesPath, handler.list)
	router.Get(schedulePath, handler.get)
	router.Head(schedulePath, handler.get)
	router.Patch(schedulePath, handler.update)
	router.Delete(schedulePath, handler.delete)
	router.Post(schedulePath+"/pause", handler.pause)
	router.Post(schedulePath+"/resume", handler.resume)
}

func (handler *Handler) create(writer http.ResponseWriter, request *http.Request) {
	input, err := decodeCreate(writer, request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	item, created, err := handler.service.Create(ctx, httpauth.TenantFrom(ctx), input)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		logChange(ctx, "schedule created", item)
	}
	writer.Header().Set("Location", schedulesPath+"/"+item.ID)
	writeJSON(writer, status, describe(item))
}

func (handler *Handler) list(writer http.ResponseWriter, request *http.Request) {
	query, err := parsePage(request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.service.List(ctx, httpauth.TenantFrom(ctx), query)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	items := make([]scheduleSummaryResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, summarize(item))
	}
	writeJSON(writer, http.StatusOK, schedulePageResponse{Items: items, NextAfterID: page.NextAfterID})
}

func (handler *Handler) get(writer http.ResponseWriter, request *http.Request) {
	item, err := applyByID(request, handler.service.Get)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, describe(item))
}

func (handler *Handler) update(writer http.ResponseWriter, request *http.Request) {
	update, err := decodeUpdate(writer, request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	item, err := handler.service.Update(ctx, httpauth.TenantFrom(ctx), request.PathValue("schedule_id"), update)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	logChange(ctx, "schedule updated", item)
	writeJSON(writer, http.StatusOK, describe(item))
}

func (handler *Handler) pause(writer http.ResponseWriter, request *http.Request) {
	item, err := applyByID(request, handler.service.Pause)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	logChange(request.Context(), "schedule paused", item)
	writeJSON(writer, http.StatusOK, describe(item))
}

func (handler *Handler) resume(writer http.ResponseWriter, request *http.Request) {
	item, err := applyByID(request, handler.service.Resume)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	logChange(request.Context(), "schedule resumed", item)
	writeJSON(writer, http.StatusOK, describe(item))
}

func (handler *Handler) delete(writer http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery != "" {
		handleError(writer, request, schedule.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	owner, id := httpauth.TenantFrom(ctx), request.PathValue("schedule_id")
	if err := handler.service.Delete(ctx, owner, id); err != nil {
		handleError(writer, request, err)
		return
	}
	slog.InfoContext(ctx, "schedule deleted", "tenant_id", owner.TenantID, "schedule_id", id)
	writer.WriteHeader(http.StatusNoContent)
}

func applyByID(request *http.Request, operation func(context.Context, tenant.TenantContext, string) (schedule.Schedule, error)) (schedule.Schedule, error) {
	if request.URL.RawQuery != "" {
		return schedule.Schedule{}, schedule.ErrInvalidRequest
	}
	ctx := request.Context()
	return operation(ctx, httpauth.TenantFrom(ctx), request.PathValue("schedule_id"))
}

func logChange(ctx context.Context, message string, item schedule.Schedule) {
	slog.InfoContext(ctx, message, "tenant_id", item.TenantID, "schedule_id", item.ID, "status", item.Status)
}

func handleError(writer http.ResponseWriter, request *http.Request, err error) {
	status, detail := scheduleError(err)
	if status == http.StatusInternalServerError {
		ctx := request.Context()
		slog.ErrorContext(ctx, "schedule operation failed", "tenant_id", httpauth.TenantFrom(ctx).TenantID)
	}
	writeJSON(writer, status, errorResponse{Error: detail})
}

func scheduleError(err error) (int, errorDetail) {
	switch {
	case errors.Is(err, errMediaType):
		return http.StatusUnsupportedMediaType, errorDetail{"unsupported_media_type", "Content-Type must be application/json"}
	case errors.Is(err, tenant.ErrSuspended):
		return http.StatusForbidden, errorDetail{httpauth.TenantSuspendedCode, httpauth.TenantSuspendedMessage}
	case errors.Is(err, errTooLarge), errors.Is(err, workflowrun.ErrTooLarge):
		return http.StatusRequestEntityTooLarge, errorDetail{"payload_too_large", "schedule request exceeded a size limit"}
	case errors.Is(err, errInvalidDuration):
		return http.StatusBadRequest, errorDetail{"invalid_input", "durations must be strings such as 30s, 5m or 2h"}
	case errors.Is(err, schedule.ErrInvalidCron):
		return http.StatusBadRequest, errorDetail{"invalid_cron", "cron expression must have five fields, an IANA timezone and a future occurrence"}
	case errors.Is(err, schedule.ErrInvalidRequest), errors.Is(err, schedule.ErrInvalidInput),
		errors.Is(err, workflowrun.ErrInvalidRequest), errors.Is(err, workflowdefinition.ErrInvalidRequest):
		return http.StatusBadRequest, errorDetail{"invalid_input", "schedule request is invalid"}
	case errors.Is(err, workflowrun.ErrInvalidInput):
		return http.StatusUnprocessableEntity, errorDetail{"invalid_workflow_input", "workflow input must match the definition"}
	case errors.Is(err, taskpolicy.ErrInvalidPolicy):
		return http.StatusUnprocessableEntity, errorDetail{"invalid_policy", "workflow execution policy exceeds the configured limits"}
	case errors.Is(err, schedule.ErrNotFound), errors.Is(err, workflowdefinition.ErrNotFound), errors.Is(err, taskdefinition.ErrNotFound):
		return http.StatusNotFound, errorDetail{"not_found", "schedule or definition version not found"}
	case errors.Is(err, schedule.ErrConflict):
		return http.StatusConflict, errorDetail{"idempotency_conflict", "key already has different content"}
	case errors.Is(err, schedule.ErrLimitReached):
		return http.StatusConflict, errorDetail{"schedule_limit_reached", "tenant has reached its schedule limit"}
	case errors.Is(err, schedule.ErrExpired):
		return http.StatusConflict, errorDetail{"schedule_expired", "an expired schedule cannot be changed"}
	case errors.Is(err, schedule.ErrCompleted):
		return http.StatusConflict, errorDetail{"schedule_completed", "a completed schedule cannot be changed"}
	case errors.Is(err, schedule.ErrActivated):
		return http.StatusConflict, errorDetail{"schedule_activated", "initial delay cannot change after first activation"}
	case errors.Is(err, schedule.ErrChanged):
		return http.StatusConflict, errorDetail{"schedule_changed", "schedule changed during the update"}
	case errors.Is(err, schedule.ErrUnavailable), errors.Is(err, workflowdefinition.ErrUnavailable), errors.Is(err, taskdefinition.ErrUnavailable),
		errors.Is(err, workflowrun.ErrUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, errorDetail{"temporarily_unavailable", "service temporarily unavailable"}
	default:
		return http.StatusInternalServerError, errorDetail{"internal_error", "internal operation failed"}
	}
}
