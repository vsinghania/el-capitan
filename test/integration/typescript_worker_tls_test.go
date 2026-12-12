//go:build integration && reliability

package integration

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func verifySecureTypeScriptBroker(t *testing.T, ctx context.Context, fixture typeScriptWorkerFaultFixture) {
	t.Helper()
	endpoint, certificate := startTypeScriptBrokerTLSProxy(t, fixture.restricted)
	untrusted := startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, endpoint,
		"node-untrusted-tls", "NODE_EXTRA_CA_CERTS=")
	integrationtest.Await(t, ctx, "untrusted broker caused a subscription failure", func() bool {
		data, err := os.ReadFile(untrusted.logPath)
		return err == nil && strings.Contains(string(data), "worker subscription interrupted")
	})
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
	untrusted.stop(t, syscall.SIGTERM)

	worker := startTypeScriptWorker(t, ctx, fixture.script, fixture.endpoint, fixture.actor.Key, endpoint,
		"node-tls", "NODE_EXTRA_CA_CERTS="+certificate, "SDK_WORKER_COUNT=2")
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 2)
	tasks := make([]string, 0, 4)
	for index := range 4 {
		tasks = append(tasks, fixture.submit(t, ctx, fmt.Sprintf("tls-worker-%d", index), `{"action":"delay","delay_ms":250}`))
	}
	workerIDs := make(map[string]bool)
	for _, taskID := range tasks {
		awaitReliabilityTask(t, ctx, fixture.client, taskID, workflow.TaskStatusSucceeded)
		attempts, err := fixture.client.ListTaskAttempts(ctx, taskID, workflow.ListTaskAttemptsOptions{})
		if err != nil || len(attempts.Items) != 1 {
			t.Fatalf("missing execution history for the AMQPS task: %v", err)
		}
		workerIDs[attempts.Items[0].WorkerID] = true
	}
	if !workerIDs["node-tls-1"] || !workerIDs["node-tls-2"] {
		t.Fatalf("both Node worker instances must execute over verified TLS: %v", workerIDs)
	}
	worker.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, fixture.broker, fixture.queue, 0)
}

// Use an isolated TLS terminator in front of the same restricted AMQP
// account so both trusted and untrusted connections exercise the adapter.
func startTypeScriptBrokerTLSProxy(t *testing.T, broker string) (string, string) {
	t.Helper()
	fixture := httptest.NewTLSServer(nil)
	certificate := fixture.TLS.Certificates[0]
	fixture.Close()
	pemPath := filepath.Join(t.TempDir(), "broker-ca.pem")
	if err := os.WriteFile(pemPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]}), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatal(err)
	}
	target, err := url.Parse(broker)
	if err != nil {
		_ = listener.Close()
		t.Fatal("invalid TLS fixture broker URL")
	}
	upstreamAddress := target.Host
	ctx, cancel := context.WithCancel(t.Context())
	var connections sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			inbound, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Go(func() { bridgeTypeScriptBrokerTLS(ctx, inbound, upstreamAddress) })
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		<-acceptDone
		connections.Wait()
	})
	target.Scheme = "amqps"
	target.Host = listener.Addr().String()
	return target.String(), pemPath
}

func bridgeTypeScriptBrokerTLS(ctx context.Context, inbound net.Conn, target string) {
	defer inbound.Close()
	dial := net.Dialer{Timeout: time.Second}
	outbound, err := dial.DialContext(ctx, "tcp", target)
	if err != nil {
		return
	}
	defer outbound.Close()
	stop := context.AfterFunc(ctx, func() {
		_ = inbound.Close()
		_ = outbound.Close()
	})
	defer stop()
	downstreamDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(inbound, outbound)
		_ = inbound.Close()
		close(downstreamDone)
	}()
	_, _ = io.Copy(outbound, inbound)
	_ = outbound.Close()
	<-downstreamDone
}
