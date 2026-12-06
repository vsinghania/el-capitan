// Package httpserver composes capability routes and process-wide HTTP behavior.
package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"
)

// IRoutes registers endpoints without starting a listener or owning middleware.
// Capability controllers implement this contract; composition injects them.
type IRoutes interface {
	RegisterRoutes(chi.Router)
}

type IReadiness interface {
	Check(context.Context) error
}

type IMetrics interface {
	ObserveHTTP(string, int, time.Duration)
	Handler() http.Handler
}

type Options struct {
	RequestTimeout time.Duration
	Metrics        IMetrics
}

type handler struct {
	readiness IReadiness
	options   Options
}

// NewHandler registers capability routes on a router with shared middleware.
func NewHandler(readiness IReadiness, options Options, routes ...IRoutes) (http.Handler, error) {
	if len(routes) == 0 || slices.Contains(routes, nil) || readiness == nil || options.Metrics == nil {
		return nil, errors.New("HTTP server requires routes, readiness and metrics dependencies")
	}
	if options.RequestTimeout < time.Millisecond {
		return nil, errors.New("HTTP request timeout must be positive")
	}
	handler := &handler{
		readiness: readiness,
		options:   options,
	}
	router := chi.NewRouter()
	router.Use(handler.instrument)
	for _, registrar := range routes {
		registrar.RegisterRoutes(router)
	}
	handler.registerOperationalRoutes(router)
	router.NotFound(handler.notFound)
	// Operational method mismatches previously used the shared 404 fallback.
	// Job controllers register their own endpoint-specific method responses.
	router.MethodNotAllowed(handler.notFound)
	return router, nil
}

func (handler *handler) registerOperationalRoutes(router chi.Router) {
	router.Get("/healthz", handler.live)
	router.Head("/healthz", handler.live)
	router.Get("/readyz", handler.ready)
	router.Head("/readyz", handler.ready)
	router.Method(http.MethodGet, "/metrics", handler.options.Metrics.Handler())
	router.Method(http.MethodHead, "/metrics", handler.options.Metrics.Handler())
}

func (handler *handler) notFound(writer http.ResponseWriter, _ *http.Request) {
	writeError(writer, http.StatusNotFound, "not_found", "resource not found")
}

func (handler *handler) live(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (handler *handler) ready(writer http.ResponseWriter, request *http.Request) {
	if err := handler.readiness.Check(request.Context()); err != nil {
		writeError(writer, http.StatusServiceUnavailable, "not_ready", "database or broker is unavailable")
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ready"})
}

func writeError(writer http.ResponseWriter, status int, code, message string) {
	writeJSON(writer, status, errorBody{Error: errorDetail{Code: code, Message: message}})
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (handler *handler) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		startedAt := time.Now()
		ctx, cancel := context.WithTimeout(request.Context(), handler.options.RequestTimeout)
		defer cancel()
		request = request.WithContext(ctx)
		response := &responseStatus{ResponseWriter: writer}
		next.ServeHTTP(response, request)
		status := response.status
		if status == 0 {
			status = http.StatusOK
		}
		handler.options.Metrics.ObserveHTTP(requestRouteLabel(request), status, time.Since(startedAt))
	})
}

// Read the template after dispatch, when chi has completed routing. Never use
// URL.Path: unknown routes and identifiers must not create unique metric labels.
func requestRouteLabel(request *http.Request) string {
	route := chi.RouteContext(request.Context()).RoutePattern()
	if route == "" {
		return "/"
	}
	method := request.Method
	if method == http.MethodHead {
		method = http.MethodGet
	}
	return method + " " + route
}
