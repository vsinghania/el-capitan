//go:build integration

package rabbitmq_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
)

func TestBrokerConnectsAndShutsDown(t *testing.T) {
	connectionURL := os.Getenv("TEST_BROKER_URL")
	if connectionURL == "" {
		t.Fatal("TEST_BROKER_URL is required for integration tests")
	}
	broker, err := rabbitmq.NewBroker(connectionURL, emptyOutbox{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		broker.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(6 * time.Second):
			t.Error("AMQP connection owner did not shut down")
		}
	})

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !broker.Ready() {
		select {
		case <-ctx.Done():
			t.Fatal("broker did not become available within its startup budget")
		case <-ticker.C:
		}
	}
	cancel()
	<-done
	if broker.Ready() {
		t.Fatal("stopped monitor retained admission authority")
	}
}

type emptyOutbox struct{}

func (emptyOutbox) ListRegisteredTaskTypes(context.Context) ([]string, error) { return nil, nil }

func (emptyOutbox) ReserveNextPublication(context.Context) (*dispatch.Publication, error) {
	return nil, nil
}

func (emptyOutbox) MarkPublished(context.Context, dispatch.Publication) error { return nil }
