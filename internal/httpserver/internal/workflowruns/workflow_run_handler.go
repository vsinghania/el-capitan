package workflowruns

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const runsPath = "/v1/workflow-runs"

type Handler struct {
	service      workflowrun.IService
	authenticate func(http.Handler) http.Handler
}

func NewHandler(service workflowrun.IService, middleware *httpauth.Middleware) (*Handler, error) {
	if service == nil {
		return nil, errors.New("workflow run handler requires a service")
	}
	return &Handler{service: service, authenticate: middleware.Tenant}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.authenticate)
	router.Post(runsPath, handler.submit)
	router.Get(runsPath, handler.listRuns)
	router.Head(runsPath, handler.listRuns)
	router.Get(runsPath+"/{run_id}", handler.getRun)
	router.Head(runsPath+"/{run_id}", handler.getRun)
	router.Get(runsPath+"/{run_id}/nodes", handler.listNodes)
	router.Head(runsPath+"/{run_id}/nodes", handler.listNodes)
	router.Get(runsPath+"/{run_id}/nodes/{node_key}", handler.getNode)
	router.Head(runsPath+"/{run_id}/nodes/{node_key}", handler.getNode)
}

func (handler *Handler) submit(writer http.ResponseWriter, request *http.Request) {
	input, err := decodeSubmission(writer, request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	owner := httpauth.TenantFrom(ctx)
	run, created, err := handler.service.Submit(ctx, owner, input)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusAccepted
		slog.InfoContext(ctx, "workflow run admitted", "tenant_id", owner.TenantID, "workflow_run_id", run.ID, "correlation_id", run.CorrelationID)
	}
	writer.Header().Set("Location", runsPath+"/"+run.ID)
	writer.Header().Set("X-Correlation-ID", run.CorrelationID)
	writeJSON(writer, status, summarize(run))
}

func (handler *Handler) getRun(writer http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery != "" {
		handleError(writer, request, workflowrun.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	run, err := handler.service.GetRun(ctx, httpauth.TenantFrom(ctx), request.PathValue("run_id"))
	if err != nil {
		handleError(writer, request, err)
		return
	}
	writer.Header().Set("X-Correlation-ID", run.CorrelationID)
	writeJSON(writer, http.StatusOK, runResponse{
		runSummaryResponse: summarize(run.Summary), Input: run.Input, InputSchema: run.InputSchema,
		OutputSchema: run.OutputSchema, Output: json.RawMessage(run.Output), Result: run.Result,
	})
}

func (handler *Handler) listRuns(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := parsePage(request, "after_id", "schedule_id")
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.service.ListRuns(ctx, httpauth.TenantFrom(ctx), workflowrun.RunQuery{
		AfterID: query.Get("after_id"), ScheduleID: query.Get("schedule_id"), Limit: limit,
	})
	if err != nil {
		handleError(writer, request, err)
		return
	}
	items := make([]runSummaryResponse, 0, len(page.Items))
	for _, run := range page.Items {
		items = append(items, summarize(run))
	}
	writeJSON(writer, http.StatusOK, runPageResponse{Items: items, NextAfterID: page.NextAfterID})
}

func (handler *Handler) listNodes(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := parsePage(request, "after_key")
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.service.ListNodes(ctx, httpauth.TenantFrom(ctx), request.PathValue("run_id"), workflowrun.NodeQuery{AfterKey: query.Get("after_key"), Limit: limit})
	if err != nil {
		handleError(writer, request, err)
		return
	}
	items := make([]nodeResponse, 0, len(page.Items))
	for _, node := range page.Items {
		items = append(items, describeNode(node))
	}
	writeJSON(writer, http.StatusOK, nodePageResponse{Items: items, NextAfterKey: page.NextAfterKey})
}

func (handler *Handler) getNode(writer http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery != "" {
		handleError(writer, request, workflowrun.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	node, err := handler.service.GetNode(ctx, httpauth.TenantFrom(ctx), request.PathValue("run_id"), request.PathValue("node_key"))
	if err != nil {
		handleError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, describeNode(node))
}

func handleError(writer http.ResponseWriter, request *http.Request, err error) {
	status, detail := workflowRunError(err)
	if status == http.StatusInternalServerError {
		ctx := request.Context()
		slog.ErrorContext(ctx, "workflow run operation failed", "tenant_id", httpauth.TenantFrom(ctx).TenantID)
	}
	writeJSON(writer, status, errorResponse{Error: detail})
}

func workflowRunError(err error) (int, errorDetail) {
	switch {
	case errors.Is(err, errMediaType):
		return http.StatusUnsupportedMediaType, errorDetail{"unsupported_media_type", "Content-Type must be application/json"}
	case errors.Is(err, tenant.ErrSuspended):
		return http.StatusForbidden, errorDetail{httpauth.TenantSuspendedCode, httpauth.TenantSuspendedMessage}
	case errors.Is(err, workflowrun.ErrTooLarge), errors.Is(err, workflowdefinition.ErrTooLarge):
		return http.StatusRequestEntityTooLarge, errorDetail{"payload_too_large", "workflow submission exceeded a size limit"}
	case errors.Is(err, workflowrun.ErrInvalidRequest), errors.Is(err, workflowdefinition.ErrInvalidRequest):
		return http.StatusBadRequest, errorDetail{"invalid_input", "workflow run request is invalid"}
	case errors.Is(err, workflowrun.ErrInvalidInput):
		return http.StatusUnprocessableEntity, errorDetail{"invalid_workflow_input", "workflow input must match the definition"}
	case errors.Is(err, workflowdefinition.ErrInvalidGraph), errors.Is(err, workflowdefinition.ErrInvalidMapping):
		return http.StatusBadRequest, errorDetail{"invalid_graph", "workflow graph or mapping is invalid"}
	case errors.Is(err, workflowdefinition.ErrInvalidSchema):
		return http.StatusBadRequest, errorDetail{"invalid_schema", "workflow schemas must be valid Draft 2020-12 schemas"}
	case errors.Is(err, taskpolicy.ErrInvalidPolicy):
		return http.StatusBadRequest, errorDetail{"invalid_policy", "node execution policy is invalid"}
	case errors.Is(err, workflowrun.ErrConflict):
		return http.StatusConflict, errorDetail{"idempotency_conflict", "key already has different content"}
	case errors.Is(err, workflowrun.ErrNotFound), errors.Is(err, workflowdefinition.ErrNotFound), errors.Is(err, taskdefinition.ErrNotFound):
		return http.StatusNotFound, errorDetail{"not_found", "workflow run, node or definition version not found"}
	case errors.Is(err, workflowrun.ErrUnavailable), errors.Is(err, workflowdefinition.ErrUnavailable), errors.Is(err, taskdefinition.ErrUnavailable),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, errorDetail{"temporarily_unavailable", "service temporarily unavailable"}
	default:
		return http.StatusInternalServerError, errorDetail{"internal_error", "internal operation failed"}
	}
}
