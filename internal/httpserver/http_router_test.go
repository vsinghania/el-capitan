package httpserver_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
)

type routesFunc func(chi.Router)

func (register routesFunc) RegisterRoutes(mux chi.Router) {
	register(mux)
}

type readinessFunc func(context.Context) error

func (check readinessFunc) Check(ctx context.Context) error {
	return check(ctx)
}

type metricsRecorder struct {
	route        string
	status       int
	observations int
}

func (metrics *metricsRecorder) ObserveHTTP(route string, status int, _ time.Duration) {
	metrics.route = route
	metrics.status = status
	metrics.observations++
}

func (*metricsRecorder) Handler() http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte("test_metric 1\n"))
	})
}

func TestCapabilityRoutesReceiveDeadlineAndBoundedMetricLabels(t *testing.T) {
	metrics := &metricsRecorder{}
	const requestTimeout = time.Second
	var operationContext context.Context
	routes := routesFunc(func(mux chi.Router) {
		mux.Get("/example/{id}", func(writer http.ResponseWriter, request *http.Request) {
			operationContext = request.Context()
			deadline, bounded := operationContext.Deadline()
			if !bounded || time.Until(deadline) > requestTimeout {
				t.Error("capability route did not receive the configured deadline")
			}
			if request.PathValue("id") != "private_identifier" {
				t.Error("route parameters were lost during composition")
			}
			writer.WriteHeader(http.StatusAccepted)
		})
	})
	additionalRoutes := routesFunc(func(mux chi.Router) {
		mux.Get("/other/{id}", func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusNoContent)
		})
	})
	readiness := readinessFunc(func(context.Context) error {
		return nil
	})
	options := httpserver.Options{RequestTimeout: requestTimeout, Metrics: metrics}
	handler, err := httpserver.NewHandler(readiness, options, routes, additionalRoutes)
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/example/private_identifier", nil))
	if response.Code != http.StatusAccepted || metrics.status != response.Code || metrics.observations != 1 {
		t.Fatal("capability response was changed or recorded more than once")
	}
	if metrics.route != "GET /example/{id}" {
		t.Fatalf("metric label exposed request-specific data: %q", metrics.route)
	}
	if operationContext == nil || !errors.Is(operationContext.Err(), context.Canceled) {
		t.Fatal("request context was not released after the response")
	}
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/other/another_id", nil))
	if response.Code != http.StatusNoContent || metrics.route != "GET /other/{id}" || metrics.observations != 2 {
		t.Fatal("additional capability routes were not registered with shared middleware")
	}
}

func TestOperationalEndpointsAndFallbackRemainAvailable(t *testing.T) {
	for _, dependencyError := range []error{nil, errors.New("private dependency diagnostic")} {
		metrics := &metricsRecorder{}
		readinessChecks := 0
		readiness := readinessFunc(func(ctx context.Context) error {
			readinessChecks++
			if _, bounded := ctx.Deadline(); !bounded {
				t.Error("readiness did not receive the request deadline")
			}
			return dependencyError
		})
		options := httpserver.Options{RequestTimeout: time.Second, Metrics: metrics}
		handler, err := httpserver.NewHandler(readiness, options, routesFunc(func(chi.Router) {}))
		if err != nil {
			t.Fatal(err)
		}
		readyStatus := http.StatusOK
		if dependencyError != nil {
			readyStatus = http.StatusServiceUnavailable
		}
		for _, endpoint := range []struct {
			path   string
			status int
			body   string
		}{
			{"/healthz", http.StatusOK, `"status":"ok"`},
			{"/readyz", readyStatus, `"status":"ready"`},
			{"/metrics", http.StatusOK, "test_metric 1"},
			{"/unknown", http.StatusNotFound, `"code":"not_found"`},
		} {
			if endpoint.path == "/readyz" && dependencyError != nil {
				endpoint.body = `"code":"not_ready"`
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, endpoint.path, nil))
			if response.Code != endpoint.status || !strings.Contains(response.Body.String(), endpoint.body) {
				t.Errorf("%s returned unexpected response: %d %s", endpoint.path, response.Code, response.Body.String())
			}
			if strings.Contains(response.Body.String(), "private dependency diagnostic") {
				t.Fatal("operational endpoint exposed an internal diagnostic")
			}
		}
		if readinessChecks != 1 || metrics.observations != 4 {
			t.Fatal("operational checks or request metrics were duplicated")
		}
	}
}

func TestHeadAndUnknownPathsKeepBoundedMetricLabels(t *testing.T) {
	metrics := &metricsRecorder{}
	routes := routesFunc(func(router chi.Router) {
		endpoint := func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusOK)
		}
		router.Get("/example/{id}", endpoint)
		router.Head("/example/{id}", endpoint)
	})
	readiness := readinessFunc(func(context.Context) error {
		return nil
	})
	options := httpserver.Options{RequestTimeout: time.Second, Metrics: metrics}
	handler, err := httpserver.NewHandler(readiness, options, routes)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []struct {
		method string
		path   string
		label  string
		status int
	}{
		{http.MethodGet, "/example/first_id", "GET /example/{id}", http.StatusOK},
		{http.MethodGet, "/example/second_id", "GET /example/{id}", http.StatusOK},
		{http.MethodHead, "/example/first_id", "GET /example/{id}", http.StatusOK},
		{http.MethodHead, "/healthz", "GET /healthz", http.StatusOK},
		{http.MethodGet, "/missing/first_id", "/", http.StatusNotFound},
		{http.MethodGet, "/missing/second_id", "/", http.StatusNotFound},
		{http.MethodPost, "/healthz", "/", http.StatusNotFound},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(request.method, request.path, nil))
		if response.Code != request.status || metrics.route != request.label {
			t.Errorf("%s %s returned status=%d label=%q", request.method, request.path, response.Code, metrics.route)
		}
		if response.Code >= 400 && !strings.Contains(response.Body.String(), `"code":"not_found"`) {
			t.Fatal("fallback routing did not preserve the JSON error response")
		}
	}
}
