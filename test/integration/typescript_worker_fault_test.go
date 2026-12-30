//go:build integration && reliability

package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/rabbitmq"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

type typeScriptWorkerFaultFixture struct {
	script     string
	endpoint   string
	restricted string
	broker     string
	queue      string
	versionID  string
	database   *postgres.Database
	actor      integrationtest.Actor
	ref        elcapitan.DefinitionReference
	client     *elcapitan.Client
}

func (fixture typeScriptWorkerFaultFixture) verifyFaults(t *testing.T, ctx context.Context) {
	t.Helper()
	proxy := newWorkerHTTPFaultProxy(t, fixture.endpoint, nil)
	brokerFault := &workerACKFault{dropped: make(chan struct{})}
	broker := integrationtest.NewTCPPartitionWithForwarders(t, fixture.restricted, "5672", func(dst io.Writer, src io.Reader) {
		_, _ = io.Copy(dst, src)
	}, brokerFault.forward)
	worker := startTypeScriptWorker(t, ctx, fixture.script, proxy.URL, fixture.actor.Key, broker.URL, "node-faults")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)
	taskID := fixture.submit(t, ctx, "fault-checkpoint-complete", `{"action":"checkpoint","payload":9223372036854775807}`)
	checkpointed := awaitReliabilityTask(t, ctx, fixture.client, taskID, elcapitan.TaskStatusSucceeded)
	if checkpointed.CheckpointRevision != 1 || checkpointed.AttemptCount != 1 || string(checkpointed.Result) != `{"echoed":9223372036854775807}` {
		t.Fatal("exact retries did not preserve the original execution identity, revision and output")
	}
	// The ACK follows the committed outcome. Losing it redelivers the notification.
	select {
	case <-brokerFault.dropped:
	case <-ctx.Done():
		t.Fatal("the wire proxy did not drop the settled assignment's broker ACK")
	}

	taskID = fixture.submit(t, ctx, "fault-suspend", `{"action":"suspend"}`)
	suspended := awaitReliabilityTask(t, ctx, fixture.client, taskID, elcapitan.TaskStatusSuspended)
	integrationtest.Await(t, ctx, "exact suspension and completion replays after stale heartbeats", proxy.completed)
	if suspended.CheckpointRevision != 1 || suspended.AttemptCount != 1 || suspended.SuspensionCount != 1 {
		t.Fatal("suspension retry changed the durable interaction")
	}
	proxy.verify(t)
	worker.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)

	conflict := newWorkerHTTPFaultProxy(t, fixture.endpoint, nil)
	conflict.conflictCheckpoint.Store(true)
	worker = startTypeScriptWorker(t, ctx, fixture.script, conflict.URL, fixture.actor.Key, fixture.restricted, "node-uncertain-checkpoint")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)
	taskID = fixture.submit(t, ctx, "fault-checkpoint-uncertain", `{"action":"checkpoint_uncertain"}`)
	result := awaitReliabilityTask(t, ctx, fixture.client, taskID, elcapitan.TaskStatusSucceeded)
	if result.CheckpointRevision != 1 || result.AttemptCount != 1 || string(result.Result) != `{"uncertainty":"confirmed"}` {
		t.Fatal("checkpoint uncertainty prevented an ordinary completion")
	}
	worker.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)

	worker = startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, fixture.restricted, "node-loop-delay")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)
	taskID = fixture.submit(t, ctx, "fault-event-loop", `{"action":"block","delay_ms":1600}`)
	result = awaitReliabilityTask(t, ctx, fixture.client, taskID, elcapitan.TaskStatusSucceeded)
	if result.AttemptCount != 2 || string(result.Result) != `{"recovered":true}` {
		t.Fatal("a late Node handler result was accepted after local ownership expired")
	}
	attempts, err := fixture.client.ListTaskAttempts(ctx, taskID, elcapitan.ListTaskAttemptsOptions{})
	if err != nil || len(attempts.Items) != 2 || attempts.Items[0].Status != "lease_expired" || attempts.Items[1].FencingToken != 2 {
		t.Fatalf("expected durable stale-attempt recovery: %+v %v", attempts, err)
	}
	worker.stop(t, syscall.SIGTERM)
}

func (fixture typeScriptWorkerFaultFixture) verifyLostClaimAcrossBrokerDisconnect(t *testing.T, ctx context.Context) {
	t.Helper()
	partition := integrationtest.NewTCPPartition(t, fixture.restricted, "5672")
	gate := &workerClaimGate{committed: make(chan struct{}), release: make(chan struct{}), redelivery: make(chan struct{})}
	defer gate.unblock()
	proxy := newWorkerHTTPFaultProxy(t, fixture.endpoint, gate)
	worker := startTypeScriptWorker(t, ctx, fixture.script, proxy.URL, fixture.actor.Key, partition.URL, "node-recover-claim", "SDK_CONCURRENCY=2")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)

	taskID := fixture.submit(t, ctx, "fault-claim-session-loss", `{"action":"delay","delay_ms":1500}`)
	select {
	case <-gate.committed:
	case <-ctx.Done():
		t.Fatal("claim did not commit")
	}
	partition.SetOnline(false)
	integrationtest.Await(t, ctx, "worker observed broker disconnection with claim response held", func() bool {
		events, err := os.ReadFile(worker.logPath)
		return err == nil && strings.Contains(string(events), "worker subscription interrupted")
	})
	gate.unblock()
	partition.SetOnline(true)

	result := awaitReliabilityTask(t, ctx, fixture.client, taskID, elcapitan.TaskStatusSucceeded)
	if result.AttemptCount != 1 || string(result.Result) != `{"delayed":true}` {
		t.Fatal("worker did not complete under the originally committed claim")
	}
	integrationtest.Await(t, ctx, "redelivery became obsolete after recovering the original attempt", func() bool {
		proxy.mu.Lock()
		defer proxy.mu.Unlock()
		return proxy.replayed["claim"] && proxy.obsoleteClaim
	})
	attempts, err := fixture.client.ListTaskAttempts(ctx, taskID, elcapitan.ListTaskAttemptsOptions{})
	if err != nil || len(attempts.Items) != 1 || attempts.Items[0].FencingToken != 1 || attempts.Items[0].WorkerID != "node-recover-claim" {
		t.Fatalf("broker redelivery changed ownership: %+v %v", attempts, err)
	}
	worker.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
}

func (fixture typeScriptWorkerFaultFixture) verifyRevocationAndShutdown(t *testing.T, ctx context.Context) {
	t.Helper()
	keyService, err := authenticationServiceFactory.NewPostgresService(fixture.database)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := keyService.CreateTenantKey(ctx, fixture.actor.Scope.TenantID, authentication.CreateKeyRequest{Name: "revocable-worker"})
	if err != nil {
		t.Fatal(err)
	}
	worker := startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, issued.Token, fixture.restricted, "node-revoked")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)
	deferred := fixture.submit(t, ctx, "revocation-active", `{"action":"uncooperative"}`)
	awaitReliabilityTask(t, ctx, fixture.client, deferred, elcapitan.TaskStatusRunning)
	waiting := fixture.submit(t, ctx, "revocation-waiting", `{"payload":false}`)
	fixture.awaitReady(t, ctx, waiting, 1)
	if err := keyService.RevokeTenantKey(ctx, fixture.actor.Scope.TenantID, tenant.APIKeyID(issued.Metadata.ID)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.done:
		output, _ := os.ReadFile(worker.logPath)
		if worker.err != nil || !strings.Contains(string(output), "\nauthentication rejected\n") {
			t.Fatal("the Node worker did not surface authentication rejection")
		}
	case <-ctx.Done():
		t.Fatal("worker did not stop on key revocation")
	}
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
	waitingTask, err := fixture.client.GetTask(ctx, waiting)
	if err != nil || waitingTask.AttemptCount != 0 {
		t.Fatal("revoked worker claimed work beyond its capacity")
	}

	worker = startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, fixture.restricted, "node-healthy")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 1)
	finished := awaitReliabilityTask(t, ctx, fixture.client, waiting, elcapitan.TaskStatusSucceeded)
	if finished.AttemptCount != 1 || string(finished.Result) != `{"echoed":false}` {
		t.Fatal("healthy worker did not run the waiting task")
	}
	integrationtest.ReplayDelivery(t, ctx, fixture.broker, workerwire.Notification{
		Version: 1, TenantID: string(fixture.actor.Scope.TenantID), DefinitionVersionID: fixture.versionID,
		TaskID: "invalid/task", DispatchID: "malformed-notification",
	})
	quarantine := workerwire.QuarantineQueue(string(fixture.actor.Scope.TenantID))
	integrationtest.Await(t, ctx, "invalid notification quarantined", func() bool {
		info, err := brokerQueue(t, ctx, fixture.broker, quarantine)
		return err == nil && info.Messages == 1
	})
	// The recovered first task is still uncooperative. A normal shutdown
	// must detach it once its drain window finishes.
	integrationtest.Await(t, ctx, "healthy worker owns the recovered uncooperative handler", func() bool {
		task, err := fixture.client.GetTask(ctx, deferred)
		return err == nil && task.Status == elcapitan.TaskStatusRunning && task.AttemptCount == 2
	})
	worker.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
}

func (fixture typeScriptWorkerFaultFixture) submit(t *testing.T, ctx context.Context, key, input string) string {
	t.Helper()
	return submitTypeScriptWorkerTask(t, ctx, fixture.client, fixture.ref, key, input)
}

// awaitReady waits until the task's dispatch is published and the queue holds
// count notifications that no worker has received.
func (fixture typeScriptWorkerFaultFixture) awaitReady(t *testing.T, ctx context.Context, taskID string, count int) {
	t.Helper()
	integrationtest.Await(t, ctx, "dispatch waiting in the broker", func() bool {
		var published bool
		err := fixture.database.ORM().WithContext(ctx).Raw(`
			SELECT EXISTS (SELECT 1 FROM outbox WHERE task_id = ? AND published_at IS NOT NULL)
		`, taskID).Row().Scan(&published)
		if err != nil || !published {
			return false
		}
		queue, err := brokerQueue(t, ctx, fixture.broker, fixture.queue)
		return err == nil && queue.Messages == count
	})
}

func brokerQueue(t *testing.T, ctx context.Context, endpoint, queue string) (amqp.Queue, error) {
	t.Helper()
	connection, err := rabbitmq.Open(ctx, endpoint)
	if err != nil {
		return amqp.Queue{}, err
	}
	defer connection.Close()
	channel, err := rabbitmq.OpenChannel(ctx, connection)
	if err != nil {
		return amqp.Queue{}, err
	}
	return channel.QueueInspect(queue)
}

type workerACKFault struct {
	once    sync.Once
	dropped chan struct{}
}

// forward handles AMQP 0-9-1 frames only for this test's worker connection.
// It drops one Basic.Ack after the SDK has sent it to its socket.
func (fault *workerACKFault) forward(dst io.Writer, src io.Reader) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(src, header); err != nil {
		return
	}
	if _, err := dst.Write(header); err != nil {
		return
	}
	frame := make([]byte, 7)
	for {
		if _, err := io.ReadFull(src, frame); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(frame[3:])
		if size > 1<<20 {
			return
		}
		body := make([]byte, size+1)
		if _, err := io.ReadFull(src, body); err != nil {
			return
		}
		if frame[0] == 1 && size >= 4 && binary.BigEndian.Uint16(body) == 60 && binary.BigEndian.Uint16(body[2:]) == 80 {
			drop := false
			fault.once.Do(func() { drop = true; close(fault.dropped) })
			if drop {
				return
			}
		}
		if _, err := dst.Write(append(frame, body...)); err != nil {
			return
		}
	}
}

type workerClaimGate struct {
	committed  chan struct{}
	release    chan struct{}
	redelivery chan struct{}
	once       sync.Once
}

func (gate *workerClaimGate) unblock() {
	gate.once.Do(func() { close(gate.release) })
}

type workerHTTPFaultProxy struct {
	*httptest.Server
	mu                 sync.Mutex
	bodies             map[string][]string
	waiting            map[string]chan struct{}
	stale              map[string]bool
	replayed           map[string]bool
	conflictCheckpoint atomic.Bool
	claimGate          *workerClaimGate
	obsoleteClaim      bool
}

func newWorkerHTTPFaultProxy(t *testing.T, endpoint string, claimGate *workerClaimGate) *workerHTTPFaultProxy {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(target)
	proxy := &workerHTTPFaultProxy{
		bodies: map[string][]string{}, waiting: map[string]chan struct{}{}, stale: map[string]bool{},
		replayed: map[string]bool{}, claimGate: claimGate,
	}
	proxy.Server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		proxy.forward(writer, request, forward)
	}))
	t.Cleanup(proxy.Close)
	return proxy
}

func (proxy *workerHTTPFaultProxy) forward(writer http.ResponseWriter, request *http.Request, backend http.Handler) {
	const prefix = "/v1/workers/"
	operation := strings.TrimPrefix(request.URL.Path, prefix)
	if proxy.claimGate != nil && operation == "complete" {
		// Keep the original attempt active until the broker redelivery has
		// tried to claim. The engine must refuse a different request ID.
		select {
		case <-proxy.claimGate.redelivery:
		case <-request.Context().Done():
			return
		}
	}
	if !strings.HasPrefix(request.URL.Path, prefix) || operation == "register" || proxy.claimGate != nil && operation != "claim" {
		backend.ServeHTTP(writer, request)
		return
	}
	body, err := io.ReadAll(request.Body)
	if err != nil {
		writer.WriteHeader(http.StatusBadRequest)
		return
	}
	var identity struct {
		AttemptID string `json:"attempt_id"`
	}
	_ = json.Unmarshal(body, &identity)
	request.Body = io.NopCloser(bytes.NewReader(body))
	if operation == "heartbeat" {
		response := httptest.NewRecorder()
		backend.ServeHTTP(response, request)
		if response.Code == http.StatusConflict {
			proxy.mu.Lock()
			proxy.stale[identity.AttemptID] = true
			if wait := proxy.waiting[identity.AttemptID]; wait != nil {
				close(wait)
				delete(proxy.waiting, identity.AttemptID)
			}
			proxy.mu.Unlock()
		}
		copyWorkerProxyResponse(writer, response)
		return
	}

	proxy.mu.Lock()
	first := len(proxy.bodies[operation]) == 0
	proxy.bodies[operation] = append(proxy.bodies[operation], string(body))
	proxy.mu.Unlock()
	if !first {
		if operation == "checkpoint" && proxy.conflictCheckpoint.Load() {
			writer.WriteHeader(http.StatusConflict)
			return
		}
		response := httptest.NewRecorder()
		backend.ServeHTTP(response, request)
		copyWorkerProxyResponse(writer, response)
		proxy.mu.Lock()
		if response.Code >= 200 && response.Code < 300 && string(body) == proxy.bodies[operation][0] {
			proxy.replayed[operation] = true
		}
		if operation == "claim" && proxy.claimGate != nil && !proxy.obsoleteClaim &&
			response.Code == http.StatusNoContent && string(body) != proxy.bodies[operation][0] {
			proxy.obsoleteClaim = true
			close(proxy.claimGate.redelivery)
		}
		proxy.mu.Unlock()
		return
	}
	response := httptest.NewRecorder()
	backend.ServeHTTP(response, request)
	if response.Code < 200 || response.Code >= 300 {
		copyWorkerProxyResponse(writer, response)
		return
	}
	if operation == "claim" && proxy.claimGate != nil {
		close(proxy.claimGate.committed)
		select {
		case <-proxy.claimGate.release:
		case <-request.Context().Done():
		}
	}
	if operation == "suspend" || operation == "complete" {
		proxy.awaitStaleHeartbeat(request.Context(), identity.AttemptID)
	}
	panic(http.ErrAbortHandler)
}

func (proxy *workerHTTPFaultProxy) awaitStaleHeartbeat(ctx context.Context, attemptID string) {
	proxy.mu.Lock()
	if proxy.stale[attemptID] {
		proxy.mu.Unlock()
		return
	}
	wait := make(chan struct{})
	proxy.waiting[attemptID] = wait
	proxy.mu.Unlock()
	timer := time.NewTimer(2500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-wait:
	case <-timer.C:
	case <-ctx.Done():
	}
}

func (proxy *workerHTTPFaultProxy) completed() bool {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	return proxy.replayed["suspend"] && proxy.replayed["complete"]
}

func (proxy *workerHTTPFaultProxy) verify(t *testing.T) {
	t.Helper()
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	for _, operation := range []string{"claim", "checkpoint", "complete", "suspend"} {
		bodies := proxy.bodies[operation]
		if len(bodies) < 2 || bodies[0] != bodies[1] || !proxy.replayed[operation] {
			t.Errorf("worker %s did not retry the identical operation after response loss", operation)
			continue
		}
		if operation == "complete" || operation == "suspend" {
			var identity struct {
				AttemptID string `json:"attempt_id"`
			}
			if json.Unmarshal([]byte(bodies[0]), &identity) != nil || !proxy.stale[identity.AttemptID] {
				t.Errorf("worker %s was not reconciled after a stale-owner heartbeat", operation)
			}
		}
	}
}

func copyWorkerProxyResponse(writer http.ResponseWriter, recorder *httptest.ResponseRecorder) {
	for field, values := range recorder.Header() {
		for _, value := range values {
			writer.Header().Add(field, value)
		}
	}
	writer.WriteHeader(recorder.Code)
	_, _ = writer.Write(recorder.Body.Bytes())
}

func (fixture typeScriptWorkerFaultFixture) verifyInterruptedBrokerSetup(t *testing.T, ctx context.Context) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	connected := make(chan struct{})
	clientClosed := make(chan error, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			clientClosed <- err
			return
		}
		defer connection.Close()
		_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
		header := make([]byte, 8)
		_, err = io.ReadFull(connection, header)
		if err != nil {
			clientClosed <- err
			return
		}
		close(connected)
		_, err = io.Copy(io.Discard, connection)
		clientClosed <- err
	}()
	broker := "amqp://" + listener.Addr().String()
	worker := startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, broker, "node-connecting")
	select {
	case <-connected:
	case err := <-clientClosed:
		t.Fatalf("expected a stalled AMQP handshake: %v", err)
	case <-ctx.Done():
		t.Fatal("Node worker never started the AMQP handshake")
	}
	worker.stop(t, syscall.SIGTERM)
	select {
	case err := <-clientClosed:
		if err != nil {
			t.Fatalf("AMQP handshake socket remained open: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("AMQP handshake did not release its socket")
	}
}
