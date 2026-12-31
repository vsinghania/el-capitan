// Package taskdefinitions adapts the dynamic task registry to its HTTP API.
package taskdefinitions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const (
	definitionsPath      = "/v1/task-definitions"
	adminDefinitionsPath = "/v1/admin/task-definitions"
)

type IRegistrationObserver interface {
	ObserveTaskDefinitionRegistration(outcome string)
}

type Handler struct {
	service      taskdefinition.IService
	observer     IRegistrationObserver
	path         string
	authenticate func(http.Handler) http.Handler
}

func NewHandler(service taskdefinition.IService, observer IRegistrationObserver, middleware *httpauth.Middleware) (*Handler, error) {
	return newHandler(service, observer, middleware, definitionsPath)
}

func NewAdminHandler(service taskdefinition.IService, observer IRegistrationObserver, middleware *httpauth.Middleware) (*Handler, error) {
	return newHandler(service, observer, middleware, adminDefinitionsPath)
}

func newHandler(service taskdefinition.IService, observer IRegistrationObserver, middleware *httpauth.Middleware, path string) (*Handler, error) {
	if service == nil || observer == nil || middleware == nil {
		return nil, errors.New("task definition HTTP handler requires service, metrics and authentication")
	}
	handler := &Handler{service: service, observer: observer, path: path, authenticate: middleware.Tenant}
	if path == adminDefinitionsPath {
		handler.authenticate = middleware.Operator
	}
	return handler, nil
}

func (handler *Handler) actor(ctx context.Context) tenant.TenantContext {
	if handler.path == adminDefinitionsPath && httpauth.OperatorFrom(ctx).APIKeyID != "" {
		return tenant.TenantContext{TenantID: tenant.SystemID}
	}
	return httpauth.TenantFrom(ctx)
}

func (handler *Handler) discoveryScope(value string) (taskdefinition.Scope, error) {
	if handler.path == adminDefinitionsPath && value == string(taskdefinition.TenantScope) {
		return "", taskdefinition.ErrInvalidRequest
	}
	return taskdefinition.Scope(value), nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.authenticate)
	registerMethodFallback(router, handler.path, "GET, HEAD, POST")
	registerMethodFallback(router, handler.path+"/{name}", "PATCH")
	registerMethodFallback(router, handler.path+"/{name}/versions", "GET, HEAD")
	registerMethodFallback(router, handler.path+"/{name}/versions/{version}", "GET, HEAD")
	router.Post(handler.path, handler.register)
	router.Get(handler.path, handler.listDefinitions)
	router.Head(handler.path, handler.listDefinitions)
	router.Patch(handler.path+"/{name}", handler.updateDefinition)
	router.Get(handler.path+"/{name}/versions", handler.listVersions)
	router.Head(handler.path+"/{name}/versions", handler.listVersions)
	router.Get(handler.path+"/{name}/versions/{version}", handler.getVersion)
	router.Head(handler.path+"/{name}/versions/{version}", handler.getVersion)
}

func registerMethodFallback(router chi.Router, path, allow string) {
	router.HandleFunc(path, func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Allow", allow)
		writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	})
}

func (handler *Handler) register(writer http.ResponseWriter, request *http.Request) {
	registration, err := decodeRegistration(writer, request)
	if err != nil {
		handler.observer.ObserveTaskDefinitionRegistration(writeOperationError(writer, request, err))
		return
	}
	actor := handler.actor(request.Context())
	version, created, err := handler.service.Register(request.Context(), actor, registration)
	if err != nil {
		handler.observer.ObserveTaskDefinitionRegistration(writeOperationError(writer, request, err))
		return
	}

	status, outcome := http.StatusOK, "replayed"
	if created {
		status, outcome = http.StatusCreated, "created"
		slog.InfoContext(request.Context(), "task definition version registered",
			"tenant_id", actor.TenantID, "api_key_id", actor.APIKeyID,
			"operator_api_key_id", httpauth.OperatorFrom(request.Context()).APIKeyID,
			"task_definition_id", version.TaskDefinitionID, "version_id", version.ID, "version", version.Version)
	}
	if !created {
		logRegistryOutcome(request, slog.LevelDebug, "registration_replayed")
	}
	handler.observer.ObserveTaskDefinitionRegistration(outcome)
	writer.Header().Set("Location", fmt.Sprintf("%s/%s/versions/%d", handler.path, version.Name, version.Version))
	writeJSON(writer, status, toVersionSummary(version.VersionSummary))
}

func (handler *Handler) updateDefinition(writer http.ResponseWriter, request *http.Request) {
	name, err := pathValue(request, "name")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	displayName, err := decodeUpdate(writer, request)
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	ctx := request.Context()
	actor := handler.actor(ctx)
	definition, err := handler.service.UpdateDefinition(ctx, actor, taskdefinition.DefinitionUpdate{Name: name, DisplayName: displayName})
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	slog.InfoContext(ctx, "task definition updated",
		"tenant_id", actor.TenantID, "api_key_id", actor.APIKeyID,
		"operator_api_key_id", httpauth.OperatorFrom(ctx).APIKeyID, "task_definition_id", definition.ID)
	writeJSON(writer, http.StatusOK, toDefinition(definition))
}

func (handler *Handler) listDefinitions(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := readPageQuery(request, "after_name")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	scope, err := handler.discoveryScope(query.Get("scope"))
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	page, err := handler.service.ListDefinitions(request.Context(), handler.actor(request.Context()), taskdefinition.DefinitionQuery{
		Scope: scope, AfterName: query.Get("after_name"), Limit: limit,
	})
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	response := definitionPageResponse{
		Items: make([]definitionResponse, 0, len(page.Items)), NextAfterName: page.NextAfterName,
	}
	for _, item := range page.Items {
		response.Items = append(response.Items, toDefinition(item))
	}
	logRegistryOutcome(request, slog.LevelDebug, "read")
	writeJSON(writer, http.StatusOK, response)
}

func (handler *Handler) listVersions(writer http.ResponseWriter, request *http.Request) {
	name, err := pathValue(request, "name")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	query, limit, err := readPageQuery(request, "after_version")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	var after int64
	if query.Has("after_version") {
		after, err = parsePositiveInteger(query.Get("after_version"), 64)
		if err != nil {
			writeOperationError(writer, request, err)
			return
		}
	}
	scope, err := handler.discoveryScope(query.Get("scope"))
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	page, err := handler.service.ListVersions(request.Context(), handler.actor(request.Context()), taskdefinition.VersionQuery{
		Scope: scope, Name: name, AfterVersion: after, Limit: limit,
	})
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	response := versionPageResponse{
		Items: make([]versionSummaryResponse, 0, len(page.Items)), NextAfterVersion: page.NextAfterVersion,
	}
	for _, item := range page.Items {
		response.Items = append(response.Items, toVersionSummary(item))
	}
	logRegistryOutcome(request, slog.LevelDebug, "read")
	writeJSON(writer, http.StatusOK, response)
}

func (handler *Handler) getVersion(writer http.ResponseWriter, request *http.Request) {
	name, err := pathValue(request, "name")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	versionValue, err := pathValue(request, "version")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	number, err := parsePositiveInteger(versionValue, 64)
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	query, err := readQuery(request, "scope")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	scope, err := handler.discoveryScope(query.Get("scope"))
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	version, err := handler.service.GetVersion(request.Context(), handler.actor(request.Context()), taskdefinition.VersionReference{
		Scope: scope, Name: name, Version: number,
	})
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	logRegistryOutcome(request, slog.LevelDebug, "read")
	writeJSON(writer, http.StatusOK, versionResponse{
		versionSummaryResponse: toVersionSummary(version.VersionSummary),
		InputSchema:            version.InputSchema,
		OutputSchema:           version.OutputSchema,
		CheckpointSchema:       version.CheckpointSchema,
		Suspension:             suspensionSchemaFields{RequestSchema: version.SuspensionRequestSchema, ResumeInputSchema: version.ResumeInputSchema},
	})
}

func writeOperationError(writer http.ResponseWriter, request *http.Request, err error) string {
	switch {
	case errors.Is(err, errMediaType):
		writeError(writer, http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json")
		return "unsupported_media_type"
	case errors.Is(err, tenant.ErrSuspended):
		writeError(writer, http.StatusForbidden, httpauth.TenantSuspendedCode, httpauth.TenantSuspendedMessage)
		return httpauth.TenantSuspendedCode
	case errors.Is(err, errBodyTooLarge):
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeded its size limit")
		return "body_too_large"
	case errors.Is(err, taskdefinition.ErrSchemaTooLarge):
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "schema exceeded 64 KiB")
		return "schema_too_large"
	case errors.Is(err, taskdefinition.ErrInvalidRequest):
		writeError(writer, http.StatusBadRequest, "invalid_input", "task definition request is invalid")
		return "invalid_input"
	case errors.Is(err, taskdefinition.ErrInvalidSchema):
		writeError(writer, http.StatusBadRequest, "invalid_schema", "schema declarations must be valid Draft 2020-12 schemas")
		return "invalid_schema"
	case errors.Is(err, taskpolicy.ErrInvalidPolicy):
		writeError(writer, http.StatusBadRequest, "invalid_policy", "default execution policy is invalid")
		return "invalid_policy"
	case errors.Is(err, taskdefinition.ErrRegistrationConflict):
		writeError(writer, http.StatusConflict, "idempotency_conflict", "key already has different content")
		return "idempotency_conflict"
	case errors.Is(err, taskdefinition.ErrNotFound):
		logRegistryOutcome(request, slog.LevelDebug, "not_found")
		writeError(writer, http.StatusNotFound, "not_found", "task definition or version not found")
		return "not_found"
	case errors.Is(err, taskdefinition.ErrUnavailable), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		logRegistryOutcome(request, slog.LevelWarn, "unavailable")
		writeError(writer, http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable")
		return "unavailable"
	default:
		logRegistryOutcome(request, slog.LevelError, "internal_error")
		writeError(writer, http.StatusInternalServerError, "internal_error", "internal operation failed")
		return "internal_error"
	}
}

func logRegistryOutcome(request *http.Request, level slog.Level, outcome string) {
	ctx := request.Context()
	actor := httpauth.TenantFrom(ctx)
	slog.Log(ctx, level, "task definition request processed",
		"route", chi.RouteContext(ctx).RoutePattern(), "outcome", outcome,
		"tenant_id", actor.TenantID, "api_key_id", actor.APIKeyID,
		"operator_api_key_id", httpauth.OperatorFrom(ctx).APIKeyID)
}
