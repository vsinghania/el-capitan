// Package taskdefinitions adapts the dynamic task registry to its HTTP API.
package taskdefinitions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
)

const definitionsPath = "/v1/task-definitions"

type IRegistrationObserver interface {
	ObserveTaskDefinitionRegistration(outcome string)
}

type Handler struct {
	service  taskdefinition.IService
	observer IRegistrationObserver
}

func NewHandler(service taskdefinition.IService, observer IRegistrationObserver) (*Handler, error) {
	if service == nil || observer == nil {
		return nil, errors.New("task definition HTTP handler requires a service and a registration observer")
	}
	return &Handler{service: service, observer: observer}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	registerMethodFallback(router, definitionsPath, "GET, HEAD, POST")
	registerMethodFallback(router, definitionsPath+"/{name}/versions", "GET, HEAD")
	registerMethodFallback(router, definitionsPath+"/{name}/versions/{version}", "GET, HEAD")
	router.Post(definitionsPath, handler.register)
	router.Get(definitionsPath, handler.listDefinitions)
	router.Head(definitionsPath, handler.listDefinitions)
	router.Get(definitionsPath+"/{name}/versions", handler.listVersions)
	router.Head(definitionsPath+"/{name}/versions", handler.listVersions)
	router.Get(definitionsPath+"/{name}/versions/{version}", handler.getVersion)
	router.Head(definitionsPath+"/{name}/versions/{version}", handler.getVersion)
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
	version, created, err := handler.service.Register(request.Context(), registration)
	if err != nil {
		handler.observer.ObserveTaskDefinitionRegistration(writeOperationError(writer, request, err))
		return
	}

	status, outcome := http.StatusOK, "replayed"
	if created {
		status, outcome = http.StatusCreated, "created"
		slog.InfoContext(request.Context(), "task definition version registered",
			"task_definition_id", version.TaskDefinitionID, "version_id", version.ID, "version", version.Version)
	}
	handler.observer.ObserveTaskDefinitionRegistration(outcome)
	writer.Header().Set("Location", fmt.Sprintf("%s/%s/versions/%d", definitionsPath, version.Name, version.Version))
	writeJSON(writer, status, toVersionSummary(version.VersionSummary))
}

func (handler *Handler) listDefinitions(writer http.ResponseWriter, request *http.Request) {
	query, limit, err := readPageQuery(request, "after_name")
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	page, err := handler.service.ListDefinitions(request.Context(), taskdefinition.DefinitionQuery{
		AfterName: query.Get("after_name"), Limit: limit,
	})
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	response := definitionPageResponse{
		Items: make([]definitionResponse, 0, len(page.Items)), NextAfterName: page.NextAfterName,
	}
	for _, item := range page.Items {
		response.Items = append(response.Items, definitionResponse(item))
	}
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
	page, err := handler.service.ListVersions(request.Context(), taskdefinition.VersionQuery{Name: name, AfterVersion: after, Limit: limit})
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
	version, err := handler.service.GetVersion(request.Context(), name, number)
	if err != nil {
		writeOperationError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, versionResponse{
		versionSummaryResponse: toVersionSummary(version.VersionSummary),
		InputSchema:            version.InputSchema,
		OutputSchema:           version.OutputSchema,
	})
}

func writeOperationError(writer http.ResponseWriter, request *http.Request, err error) string {
	switch {
	case errors.Is(err, errMediaType):
		writeError(writer, http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json")
		return "unsupported_media_type"
	case errors.Is(err, errBodyTooLarge):
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeded 256 KiB")
		return "body_too_large"
	case errors.Is(err, taskdefinition.ErrSchemaTooLarge):
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "schema exceeded 64 KiB")
		return "schema_too_large"
	case errors.Is(err, taskdefinition.ErrInvalidRequest):
		writeError(writer, http.StatusBadRequest, "invalid_input", "task definition request is invalid")
		return "invalid_input"
	case errors.Is(err, taskdefinition.ErrInvalidSchema):
		writeError(writer, http.StatusBadRequest, "invalid_schema", "input and output must be valid Draft 2020-12 schemas")
		return "invalid_schema"
	case errors.Is(err, task.ErrInvalidPolicy):
		writeError(writer, http.StatusBadRequest, "invalid_policy", "default execution policy is invalid")
		return "invalid_policy"
	case errors.Is(err, taskdefinition.ErrRegistrationConflict):
		writeError(writer, http.StatusConflict, "idempotency_conflict", "key already has different content")
		return "idempotency_conflict"
	case errors.Is(err, taskdefinition.ErrNotFound):
		writeError(writer, http.StatusNotFound, "not_found", "task definition or version not found")
		return "not_found"
	case errors.Is(err, taskdefinition.ErrUnavailable), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		slog.WarnContext(request.Context(), "task definition operation interrupted", "error", "storage unavailable or request interrupted")
		writeError(writer, http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable")
		return "unavailable"
	default:
		slog.ErrorContext(request.Context(), "task definition operation failed", "error", "internal operation failure")
		writeError(writer, http.StatusInternalServerError, "internal_error", "internal operation failed")
		return "internal_error"
	}
}
