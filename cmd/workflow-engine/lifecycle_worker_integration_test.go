//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine"
	"github.com/vsinghania/workflow-engine/internal/execution"
)

func TestWorkerRenewsAndRetryQueuesWhileBrokerDisconnected(t *testing.T) {
	proxy := newBrokerPartition(t, os.Getenv("TEST_BROKER_URL"))
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 600 * time.Millisecond, Heartbeat: 150 * time.Millisecond}
	options.RecoveryInterval = 25 * time.Millisecond
	options.RetryInterval = 25 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 100 * time.Millisecond
	definition.Policy.RetryCap = 100 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, proxy.url)

	firstAttempt := make(chan workflow.Task, 1)
	finish := make(chan struct{})
	_, _ = startLifecycleWorker(t, fixture, proxy.url, "partition-worker", time.Second, func(ctx context.Context, assignment workflow.Task) (json.RawMessage, error) {
		if assignment.FencingToken != 1 {
			return json.RawMessage(`{"sum":6}`), nil
		}
		firstAttempt <- assignment
		select {
		case <-finish:
			return nil, errors.New("transient dependency failure")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	accepted := submitIntegrationJob(t, fixture.ctx, fixture.endpoint, definition.Type)
	assignment := receiveAssignment(t, fixture.ctx, firstAttempt)
	proxy.setOnline(false)

	awaitWorkerCondition(t, fixture.ctx, "admission readiness to reflect the network outage", func() bool {
		request, err := http.NewRequestWithContext(fixture.ctx, http.MethodGet, fixture.endpoint+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusServiceUnavailable
	})
	submitLifecycleJob(t, fixture, "new-key-during-outage", http.StatusServiceUnavailable)
	duplicate := submitLifecycleJob(t, fixture, definition.Type, http.StatusOK)
	if duplicate.ID != accepted.ID {
		t.Fatalf("duplicate during outage returned %+v, want %s", duplicate, accepted.ID)
	}

	awaitWorkerCondition(t, fixture.ctx, "renewal beyond the original lease during broker outage", func() bool {
		history := fixture.readHistory(t, accepted.ID)
		return len(history) == 1 && history[0].LastHeartbeatAt != nil && history[0].LastHeartbeatAt.After(assignment.LeaseExpiresAt)
	})
	close(finish)
	queued := fixture.awaitJobStatus(t, accepted.ID, "queued")
	var pending bool
	if err := fixture.database.ORM().Raw(`
		SELECT o.published_at IS NULL FROM tasks t JOIN outbox o ON o.id = t.current_dispatch_id WHERE t.id = ?
	`, queued.TaskID).Row().Scan(&pending); err != nil || !pending || queued.AttemptCount != 1 {
		t.Fatalf("retry was not durably queued during broker outage: %+v, %t, %v", queued, pending, err)
	}
	proxy.setOnline(true)
	finished := fixture.awaitJobStatus(t, accepted.ID, "succeeded")
	history := fixture.readHistory(t, accepted.ID)
	if finished.AttemptCount != 2 || len(history) != 2 || history[0].ErrorCode != execution.RetryableFailure || history[1].FencingToken != 2 {
		t.Fatalf("publication did not resume after broker reconnection: %+v, %+v", finished, history)
	}
}

func TestWorkerDrainsWithRenewalsAndJoinsBeforeIgnoringHandlerReturns(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 500 * time.Millisecond, Heartbeat: 100 * time.Millisecond}
	options.RecoveryInterval = 30 * time.Millisecond
	options.RetryInterval = 30 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 10 * time.Millisecond
	definition.Policy.RetryCap = 10 * time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))

	started := make(chan workflow.Task, 2)
	cancelled := make(chan struct{}, 2)
	releaseHandler := make(chan struct{})
	cleanupHandler := sync.OnceFunc(func() { close(releaseHandler) })
	defer cleanupHandler()
	const drain = 1100 * time.Millisecond
	stop, done := startLifecycleWorker(t, fixture, fixture.brokerURL, "draining-worker", drain, func(ctx context.Context, assignment workflow.Task) (json.RawMessage, error) {
		started <- assignment
		<-ctx.Done()
		cancelled <- struct{}{}
		<-releaseHandler
		return json.RawMessage(`{"sum":99}`), nil
	})

	firstJob := submitIntegrationJob(t, fixture.ctx, fixture.endpoint, definition.Type)
	assignment := receiveAssignment(t, fixture.ctx, started)
	waiting := submitLifecycleJob(t, fixture, "waiting-during-drain", http.StatusAccepted)
	stop()
	awaitWorkerCondition(t, fixture.ctx, "draining worker renewed past initial lease", func() bool {
		history := fixture.readHistory(t, firstJob.ID)
		return len(history) == 1 && history[0].LastHeartbeatAt != nil && history[0].LastHeartbeatAt.After(assignment.LeaseExpiresAt)
	})
	select {
	case <-done:
	case <-fixture.ctx.Done():
		t.Fatal("worker did not return after bounded drain")
	}
	select {
	case <-cancelled:
	case <-fixture.ctx.Done():
		t.Fatal("handler did not receive shutdown cancellation")
	}
	select {
	case second := <-started:
		t.Fatalf("worker started another handler during drain: %+v", second)
	default:
	}
	if history := fixture.readHistory(t, waiting.ID); len(history) != 0 {
		t.Fatalf("worker claimed more work after shutdown: %+v", history)
	}
	cleanupHandler()

	_, _ = startLifecycleWorker(t, fixture, fixture.brokerURL, "replacement-worker", time.Second, func(context.Context, workflow.Task) (json.RawMessage, error) {
		return json.RawMessage(`{"sum":6}`), nil
	})
	recovered := fixture.awaitJobStatus(t, firstJob.ID, "succeeded")
	fixture.awaitJobStatus(t, waiting.ID, "succeeded")
	if recovered.AttemptCount != 2 || string(recovered.Result) != `{"sum":6}` {
		t.Fatalf("abandoned handler output affected recovery: %+v", recovered)
	}
}

func submitLifecycleJob(t *testing.T, fixture lifecycleHTTPFixture, key string, status int) integrationJob {
	t.Helper()
	body := []byte(fmt.Sprintf(`{"type":%q,"input":{"numbers":[1,2,3]}}`, fixture.taskType))
	request, err := http.NewRequestWithContext(fixture.ctx, http.MethodPost, fixture.endpoint+"/v1/jobs", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	var job integrationJob
	integrationHTTP(t, request, status, &job)
	return job
}

func receiveAssignment(t *testing.T, ctx context.Context, assignments <-chan workflow.Task) workflow.Task {
	t.Helper()
	select {
	case assignment := <-assignments:
		return assignment
	case <-ctx.Done():
		t.Fatal("worker did not receive an assignment")
		return workflow.Task{}
	}
}

func startLifecycleWorker(t *testing.T, fixture lifecycleHTTPFixture, brokerURL, workerID string, drain time.Duration, handler workflow.Handler) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: fixture.endpoint, BrokerURL: brokerURL, WorkerID: workerID, ShutdownDrain: drain,
		Handlers: map[string]workflow.Handler{fixture.taskType: handler},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(fixture.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := worker.Run(ctx); err != nil {
			t.Errorf("worker exited: %v", err)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return cancel, done
}

// brokerPartition closes only the AMQP connections owned by this test. Real
// RabbitMQ stays live for unrelated users and for other integration scenarios.
type brokerPartition struct {
	url         string
	target      string
	listener    net.Listener
	mu          sync.Mutex
	online      bool
	connections map[net.Conn]struct{}
	bridges     sync.WaitGroup
}

func newBrokerPartition(t *testing.T, brokerURL string) *brokerPartition {
	t.Helper()
	parsed, err := url.Parse(brokerURL)
	if err != nil || parsed.Host == "" {
		t.Fatal("TEST_BROKER_URL must address the local AMQP broker")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	target := parsed.Host
	parsed.Host = listener.Addr().String()
	proxy := &brokerPartition{
		url: parsed.String(), target: target, listener: listener, online: true, connections: make(map[net.Conn]struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		proxy.serve(t.Context())
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		proxy.setOnline(false)
		<-done
		proxy.bridges.Wait()
	})
	return proxy
}

func (proxy *brokerPartition) setOnline(online bool) {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	proxy.online = online
	if !online {
		for connection := range proxy.connections {
			_ = connection.Close()
		}
	}
}

func (proxy *brokerPartition) serve(ctx context.Context) {
	for {
		inbound, err := proxy.listener.Accept()
		if err != nil {
			return
		}
		proxy.mu.Lock()
		if proxy.online {
			proxy.connections[inbound] = struct{}{}
			proxy.bridges.Go(func() { proxy.bridge(ctx, inbound) })
		} else {
			_ = inbound.Close()
		}
		proxy.mu.Unlock()
	}
}

func (proxy *brokerPartition) bridge(ctx context.Context, inbound net.Conn) {
	defer func() {
		_ = inbound.Close()
		proxy.mu.Lock()
		delete(proxy.connections, inbound)
		proxy.mu.Unlock()
	}()
	dialer := net.Dialer{Timeout: time.Second}
	outbound, err := dialer.DialContext(ctx, "tcp", proxy.target)
	if err != nil {
		return
	}
	defer outbound.Close()
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(inbound, outbound)
		_ = inbound.Close()
		close(done)
	}()
	_, _ = io.Copy(outbound, inbound)
	_ = outbound.Close()
	<-done
}
