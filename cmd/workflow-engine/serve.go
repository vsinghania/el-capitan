package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
	dispatchPublisherFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
)

func serve(ctx context.Context, database *postgres.Database, options serverOptions) error {
	dispatchPublisher, err := dispatchPublisherFactory.NewRabbitMQPublisher(database, options.Runtime.BrokerURL)
	if err != nil {
		return err
	}
	metrics := telemetry.New()
	maintenance, err := executionServiceFactory.NewPostgresMaintenance(database, options.Runtime.Lifecycle, metrics)
	if err != nil {
		return err
	}
	handler, err := buildHandler(database, dispatchPublisher, options, metrics)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", options.Runtime.Address)
	if err != nil {
		return &commandError{message: "HTTP listener could not be opened", cause: err}
	}
	server := newHTTPServer(handler, options.Runtime)
	defer server.Close()

	backgroundCtx, stopBackground := context.WithCancel(ctx)
	var background sync.WaitGroup
	background.Go(func() { dispatchPublisher.Run(backgroundCtx) })
	background.Go(func() { maintenance.Run(backgroundCtx) })
	defer func() {
		stopBackground()
		background.Wait()
	}()

	return serveHTTP(ctx, server, listener, options.Runtime.ShutdownTimeout)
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
