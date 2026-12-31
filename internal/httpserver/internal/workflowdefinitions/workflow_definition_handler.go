package workflowdefinitions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

const definitionsPath = "/v1/workflow-definitions"

type Handler struct {
	service      workflowdefinition.IService
	authenticate func(http.Handler) http.Handler
}

func NewHandler(service workflowdefinition.IService, middleware *httpauth.Middleware) (*Handler, error) {
	if service == nil {
		return nil, errors.New("workflow definition handler requires a service")
	}
	return &Handler{service: service, authenticate: middleware.Tenant}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.authenticate)
	router.Post(definitionsPath, handler.register)
	router.Get(definitionsPath, handler.list)
	router.Head(definitionsPath, handler.list)
	router.Patch(definitionsPath+"/{name}", handler.update)
	router.Get(definitionsPath+"/{name}/versions", handler.listVersions)
	router.Head(definitionsPath+"/{name}/versions", handler.listVersions)
	router.Get(definitionsPath+"/{name}/versions/{version}", handler.getVersion)
	router.Head(definitionsPath+"/{name}/versions/{version}", handler.getVersion)
}

func (handler *Handler) register(writer http.ResponseWriter, request *http.Request) {
	input, err := decodeRegistration(writer, request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	owner := httpauth.TenantFrom(ctx)
	version, created, err := handler.service.Register(ctx, owner, input)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		slog.InfoContext(ctx, "workflow definition registered", "tenant_id", owner.TenantID,
			"workflow_definition_id", version.WorkflowDefinitionID, "version", version.Version)
	}
	writer.Header().Set("Location", fmt.Sprintf("%s/%s/versions/%d", definitionsPath, version.Name, version.Version))
	writeJSON(writer, status, summarize(version))
}

func (handler *Handler) update(writer http.ResponseWriter, request *http.Request) {
	name, err := workflowName(request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	displayName, err := decodeUpdate(writer, request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	owner := httpauth.TenantFrom(ctx)
	definition, err := handler.service.UpdateDefinition(ctx, owner, workflowdefinition.DefinitionUpdate{Name: name, DisplayName: displayName})
	if err != nil {
		handleError(writer, request, err)
		return
	}
	slog.InfoContext(ctx, "workflow definition updated", "tenant_id", owner.TenantID, "api_key_id", owner.APIKeyID,
		"workflow_definition_id", definition.ID)
	writeJSON(writer, http.StatusOK, definitionResponse(definition))
}

func (handler *Handler) list(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := parsePage(request, "after_name")
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.service.ListDefinitions(ctx, httpauth.TenantFrom(ctx), workflowdefinition.DefinitionQuery{AfterName: query.Get("after_name"), Limit: limit})
	if err != nil {
		handleError(writer, request, err)
		return
	}
	items := make([]definitionResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, definitionResponse(item))
	}
	writeJSON(writer, http.StatusOK, definitionPageResponse{Items: items, NextAfterName: page.NextAfterName})
}

func (handler *Handler) listVersions(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := parsePage(request, "after_version")
	if err != nil {
		handleError(writer, request, err)
		return
	}
	var after int64
	if query.Has("after_version") {
		after, err = positiveInteger(query.Get("after_version"), 64)
		if err != nil {
			handleError(writer, request, err)
			return
		}
	}
	name, err := workflowName(request)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	ctx := request.Context()
	page, err := handler.service.ListVersions(ctx, httpauth.TenantFrom(ctx), workflowdefinition.VersionQuery{Name: name, AfterVersion: after, Limit: limit})
	if err != nil {
		handleError(writer, request, err)
		return
	}
	items := make([]versionSummaryResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, summarize(item))
	}
	writeJSON(writer, http.StatusOK, versionPageResponse{Items: items, NextAfterVersion: page.NextAfterVersion})
}

func (handler *Handler) getVersion(writer http.ResponseWriter, request *http.Request) {
	name, nameErr := workflowName(request)
	version, err := positiveInteger(request.PathValue("version"), 64)
	if err != nil || nameErr != nil || request.URL.RawQuery != "" {
		handleError(writer, request, workflowdefinition.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	contract, err := handler.service.GetVersion(ctx, httpauth.TenantFrom(ctx), name, version)
	if err != nil {
		handleError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toVersionResponse(contract))
}

func handleError(writer http.ResponseWriter, request *http.Request, err error) {
	switch {
	case errors.Is(err, errMediaType):
		writeError(writer, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
	case errors.Is(err, tenant.ErrSuspended):
		writeError(writer, http.StatusForbidden, httpauth.TenantSuspendedCode, httpauth.TenantSuspendedMessage)
	case errors.Is(err, workflowdefinition.ErrTooLarge):
		writeError(writer, http.StatusRequestEntityTooLarge, "definition_too_large", "workflow definition exceeded a size limit")
	case errors.Is(err, workflowdefinition.ErrInvalidRequest):
		writeError(writer, http.StatusBadRequest, "invalid_input", "workflow definition request is invalid")
	case errors.Is(err, workflowdefinition.ErrInvalidGraph), errors.Is(err, workflowdefinition.ErrInvalidMapping):
		writeError(writer, http.StatusBadRequest, "invalid_graph", "workflow graph or mapping is invalid")
	case errors.Is(err, workflowdefinition.ErrInvalidSchema):
		writeError(writer, http.StatusBadRequest, "invalid_schema", "workflow schemas must be valid Draft 2020-12 schemas")
	case errors.Is(err, taskpolicy.ErrInvalidPolicy):
		writeError(writer, http.StatusBadRequest, "invalid_policy", "node execution policy is invalid")
	case errors.Is(err, workflowdefinition.ErrRegistrationConflict):
		writeError(writer, http.StatusConflict, "idempotency_conflict", "key already has different content")
	case errors.Is(err, workflowdefinition.ErrNotFound):
		writeError(writer, http.StatusNotFound, "not_found", "workflow definition or referenced task version not found")
	case errors.Is(err, workflowdefinition.ErrUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(writer, http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable")
	default:
		// Errors from mapping and schema operations may contain application data.
		slog.ErrorContext(request.Context(), "workflow definition operation failed", "tenant_id", httpauth.TenantFrom(request.Context()).TenantID)
		writeError(writer, http.StatusInternalServerError, "internal_error", "internal operation failed")
	}
}
