//go:build integration

package rabbitmq_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/dispatch/internal/rabbitmq"
)

func TestTransportOpensAndClosesPublishingSession(t *testing.T) {
	connectionURL := os.Getenv("TEST_BROKER_URL")
	if connectionURL == "" {
		t.Fatal("TEST_BROKER_URL is required for integration tests")
	}
	transport, err := rabbitmq.NewTransport(connectionURL)
	if err != nil {
		t.Fatal(err)
	}
	openCtx, cancelOpen := context.WithTimeout(t.Context(), 10*time.Second)
	session, err := transport.OpenPublisher(openCtx, nil)
	cancelOpen()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)

	// The setup context is released immediately after opening a session.
	if !session.Ready() {
		t.Fatal("publisher was not ready after topology setup")
	}
	select {
	case <-session.Done():
		t.Fatal("setup cancellation stopped the publishing session")
	default:
	}

	session.Close()
	if session.Ready() {
		t.Fatal("closed publishing session remained ready")
	}
	select {
	case <-session.Done():
	default:
		t.Fatal("publishing session returned from Close before shutdown")
	}
}
