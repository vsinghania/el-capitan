package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
	dispatchPublisherFactory "github.com/vsinghania/el-capitan/internal/dispatch/factory"
	executionServiceFactory "github.com/vsinghania/el-capitan/internal/execution/factory"
	orchestrationServiceFactory "github.com/vsinghania/el-capitan/internal/orchestration/factory"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	scheduleServiceFactory "github.com/vsinghania/el-capitan/internal/schedule/factory"
)

func serve(ctx context.Context, database *postgres.Database, options serverOptions) error {
	metrics := telemetry.New()
	processes, err := assembleBackgroundProcesses(database, options, metrics)
	if err != nil {
		return err
	}
	handler, err := buildHandler(database, options, metrics)
	if err != nil {
		return err
	}
	listener, err := openListener(options.Runtime)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := newHTTPServer(handler, options.Runtime)
	defer server.Close()

	backgroundCtx, stopBackground := context.WithCancel(ctx)
	var background sync.WaitGroup
	for _, process := range processes {
		background.Go(func() { process(backgroundCtx) })
	}
	defer func() {
		stopBackground()
		background.Wait()
	}()

	return serveHTTP(ctx, server, listener, options.Runtime.ShutdownTimeout)
}

func assembleBackgroundProcesses(database *postgres.Database, options serverOptions, metrics *telemetry.Metrics) ([]func(context.Context), error) {
	dispatchPublisher, err := dispatchPublisherFactory.NewRabbitMQPublisher(database, options.Runtime.BrokerURL)
	if err != nil {
		return nil, err
	}
	lifecycleService, err := executionServiceFactory.NewPostgresLifecycleService(database, options.Runtime.Lifecycle, metrics)
	if err != nil {
		return nil, err
	}
	orchestrationService, err := orchestrationServiceFactory.NewPostgresService(database, metrics, options.Runtime.Orchestration)
	if err != nil {
		return nil, err
	}
	workflows, err := buildWorkflowServices(database, options)
	if err != nil {
		return nil, err
	}
	scheduler, err := scheduleServiceFactory.NewPostgresScheduler(database, workflows.runs, metrics, options.Runtime.Scheduler)
	if err != nil {
		return nil, err
	}
	metrics.ObservePublisherReadiness(dispatchPublisher.Ready)
	return []func(context.Context){
		dispatchPublisher.Run,
		lifecycleService.Run,
		orchestrationService.Run,
		scheduler.Run,
	}, nil
}

func openListener(configuration config.Server) (net.Listener, error) {
	if configuration.TLSCertFile != "" {
		certificate, err := tls.LoadX509KeyPair(configuration.TLSCertFile, configuration.TLSKeyFile)
		if err != nil {
			return nil, &commandError{message: "HTTP TLS certificate or key could not be loaded", cause: err}
		}
		listener, err := tls.Listen("tcp", configuration.Address, &tls.Config{
			Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12,
		})
		if err != nil {
			return nil, &commandError{message: "HTTPS listener could not be opened", cause: err}
		}
		return listener, nil
	}
	listener, err := net.Listen("tcp", configuration.Address)
	if err != nil {
		return nil, &commandError{message: "HTTP listener could not be opened", cause: err}
	}
	return listener, nil
}

func newHTTPServer(handler http.Handler, configuration config.Server) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: configuration.RequestTimeout,
		ReadTimeout:       configuration.RequestTimeout,
		WriteTimeout:      configuration.RequestTimeout + time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}
}

// serveHTTP owns and joins the serving goroutine on every exit path.
func serveHTTP(ctx context.Context, server *http.Server, listener net.Listener, shutdownTimeout time.Duration) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	slog.InfoContext(ctx, "HTTP server started", "address", listener.Addr().String())
	select {
	case err := <-served:
		if !errors.Is(err, http.ErrServerClosed) {
			return &commandError{message: "HTTP server stopped unexpectedly", cause: err}
		}
		return nil
	case <-ctx.Done():
		return shutdownHTTPServer(ctx, server, served, shutdownTimeout)
	}
}

func shutdownHTTPServer(ctx context.Context, server *http.Server, served <-chan error, timeout time.Duration) error {
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		_ = server.Close()
		<-served
		return &commandError{message: "HTTP shutdown exceeded its deadline", cause: err}
	}
	<-served
	slog.InfoContext(shutdownCtx, "HTTP server stopped")
	return nil
}
