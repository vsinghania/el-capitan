//go:build integration

package main

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
)

func TestHTTPShutdownDrainsActiveRequest(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(stop)
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseRequest := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseRequest()
	configuration := config.Server{
		RequestTimeout:  time.Second,
		ShutdownTimeout: 2 * time.Second,
	}
	server := newHTTPServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		writer.WriteHeader(http.StatusOK)
	}), configuration)
	shutdownStarted := make(chan struct{})
	server.RegisterOnShutdown(func() { close(shutdownStarted) })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveCtx, cancel := context.WithCancel(ctx)
	served := make(chan error, 1)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		served <- serveHTTP(serveCtx, server, listener, configuration.ShutdownTimeout)
	}()
	t.Cleanup(func() {
		cancel()
		releaseRequest()
		_ = server.Close()
		awaitCleanupSignal(t, serveDone)
	})
	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		client := &http.Client{Timeout: time.Second}
		response, err := client.Get("http://" + listener.Addr().String())
		if err != nil {
			t.Error(err)
			return
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Errorf("active request was interrupted: %d", response.StatusCode)
		}
	}()
	t.Cleanup(func() {
		releaseRequest()
		awaitCleanupSignal(t, requestDone)
	})
	awaitSignal(t, ctx, started)
	cancel()
	awaitSignal(t, ctx, shutdownStarted)
	select {
	case err := <-served:
		t.Fatalf("HTTP lifecycle returned before draining the request: %v", err)
	default:
	}
	releaseRequest()
	awaitSignal(t, ctx, requestDone)
	awaitSignal(t, ctx, serveDone)
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func awaitSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal("HTTP lifecycle synchronization exceeded its deadline")
	}
}

// Test contexts are cancelled before Cleanup; joining resources needs its own
// bounded context so cleanup still completes after assertion failures.
func awaitCleanupSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	awaitSignal(t, ctx, signal)
}
