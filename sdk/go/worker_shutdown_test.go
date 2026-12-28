package workflow

import (
	"bytes"
	"context"
	"encoding/binary"
	json "encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

const shutdownTestDrain = 300 * time.Millisecond

func TestWorkerShutdownSettlesOnTheOriginalChannel(t *testing.T) {
	broker := newScriptedBroker(t, false)
	release := make(chan struct{})
	started, stop, done := startShutdownTestWorker(t, broker, 10*time.Second, release)
	receiveSignal(t, started, "assignment started")
	stop()
	receiveSignal(t, broker.cancelled, "consumer cancelled")
	select {
	case <-broker.settled:
		t.Fatal("notification was settled before its assignment ended")
	case <-done:
		t.Fatal("worker stopped before its assignment ended")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if settlement := receiveSignal(t, broker.settled, "settlement"); settlement != amqpBasicAck {
		t.Fatalf("settlement method = %v, want an acknowledgement", settlement)
	}
	if err := receiveSignal(t, done, "worker stopped"); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerShutdownIsBoundedWhenSettlementStalls(t *testing.T) {
	for _, test := range []struct {
		name string
		// claimed selects whether an ACK or the return of an unclaimed
		// notification meets the stalled connection.
		claimed bool
	}{
		{"acknowledgement", true},
		{"returned notification", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			broker := newScriptedBroker(t, true)
			broker.blockClaim = !test.claimed
			release := make(chan struct{})
			started, stop, done := startShutdownTestWorker(t, broker, shutdownTestDrain, release)
			if test.claimed {
				receiveSignal(t, started, "assignment started")
			} else {
				receiveSignal(t, broker.claimed, "claim sent")
			}
			stopped := time.Now()
			stop()
			receiveSignal(t, broker.cancelled, "consumer cancelled")
			close(release)

			limit := shutdownTestDrain + settlementTimeout
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(limit + 2*time.Second):
				t.Fatal("stalled settlement kept the worker running")
			}
			// Returning sooner would mean that settlement never met the stall.
			if elapsed := time.Since(stopped); elapsed < limit {
				t.Fatalf("worker stopped after %s, before the settlement limit of %s", elapsed, limit)
			}
		})
	}
}

// startShutdownTestWorker runs one real worker against the scripted broker and
// an engine that accepts every request.
func startShutdownTestWorker(t *testing.T, broker *scriptedBroker, drain time.Duration, release <-chan struct{}) (<-chan struct{}, context.CancelFunc, <-chan error) {
	t.Helper()
	engine := httptest.NewServer(http.HandlerFunc(broker.serveEngine))
	t.Cleanup(engine.Close)
	started := make(chan struct{}, 1)
	worker, err := NewWorker(WorkerOptions{
		ServiceURL:    engine.URL,
		APIKey:        "test-key",
		BrokerURL:     "amqp://127.0.0.1",
		WorkerID:      "worker",
		ShutdownDrain: drain,
		Handlers: map[DefinitionReference]HandlerRegistration{
			{Scope: TenantScope, Name: "test", Version: 1}: {Handler: func(context.Context, Task) (HandlerResult, error) {
				started <- struct{}{}
				<-release
				return Success([]byte(`null`)), nil
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	worker.dialBroker = broker.dial
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	return started, stop, done
}

func receiveSignal[T any](t *testing.T, signal <-chan T, event string) T {
	t.Helper()
	select {
	case value := <-signal:
		return value
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for: %s", event)
		panic("unreachable")
	}
}

type amqpMethod struct{ class, method uint16 }

var (
	amqpConnectionStart   = amqpMethod{10, 10}
	amqpConnectionStartOK = amqpMethod{10, 11}
	amqpConnectionTune    = amqpMethod{10, 30}
	amqpConnectionOpen    = amqpMethod{10, 40}
	amqpChannelOpen       = amqpMethod{20, 10}
	amqpChannelClose      = amqpMethod{20, 40}
	amqpExchangeDeclare   = amqpMethod{40, 10}
	amqpQueueDeclare      = amqpMethod{50, 10}
	amqpQueueBind         = amqpMethod{50, 20}
	amqpBasicQos          = amqpMethod{60, 10}
	amqpBasicConsume      = amqpMethod{60, 20}
	amqpBasicCancel       = amqpMethod{60, 30}
	amqpBasicDeliver      = amqpMethod{60, 60}
	amqpBasicAck          = amqpMethod{60, 80}
	amqpBasicNack         = amqpMethod{60, 120}
)

// scriptedBroker speaks enough AMQP 0-9-1 for one worker session and delivers
// one notification. Its unbuffered connection makes a stall deterministic: once
// it stops reading, the client's next write blocks until its socket is closed.
// Heartbeats continue, so the client cannot detect the stall itself.
type scriptedBroker struct {
	stallAfterCancel bool
	blockClaim       bool

	claimed   chan struct{}
	cancelled chan struct{}
	settled   chan amqpMethod
	stopped   chan struct{}
}

func newScriptedBroker(t *testing.T, stallAfterCancel bool) *scriptedBroker {
	broker := &scriptedBroker{
		stallAfterCancel: stallAfterCancel,
		claimed:          make(chan struct{}, 1),
		cancelled:        make(chan struct{}, 1),
		settled:          make(chan amqpMethod, 1),
		stopped:          make(chan struct{}),
	}
	t.Cleanup(func() { close(broker.stopped) })
	return broker
}

func (broker *scriptedBroker) serveEngine(response http.ResponseWriter, request *http.Request) {
	// Reading the body lets the server notice a cancelled request.
	_, _ = io.Copy(io.Discard, request.Body)
	switch request.URL.Path {
	case protocol.RegisterPath:
		response.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(response, protocol.RegistrationResult{
			TenantID: "tenant",
			Subscriptions: []protocol.Subscription{{
				Definition:          protocol.DefinitionReference{Scope: "tenant", Name: "test", Version: 1},
				DefinitionVersionID: "version",
				ContentHash:         strings.Repeat("a", 64),
				Queue:               protocol.ReadyQueue("tenant", "version"),
			}},
		})
	case protocol.ClaimPath:
		broker.claimed <- struct{}{}
		if broker.blockClaim {
			<-request.Context().Done()
			return
		}
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{
			"task_id":"task","attempt_id":"attempt","definition_version_id":"version","input":null,
			"fencing_token":1,"max_attempts":1,"lease_remaining_ms":60000,
			"deadline_remaining_ms":60000,"heartbeat_interval_ms":20000,
			"lease_expires_at":"2026-12-13T00:01:00Z","deadline_at":"2026-12-13T00:01:00Z"
		}`)
	default:
		response.WriteHeader(http.StatusNoContent)
	}
}

func (broker *scriptedBroker) dial(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	go func() {
		defer server.Close()
		_ = broker.serve(server)
	}()
	return client, nil
}

func (broker *scriptedBroker) serve(connection net.Conn) error {
	if _, err := io.ReadFull(connection, make([]byte, len("AMQP\x00\x00\x09\x01"))); err != nil {
		return err
	}
	start := slices.Concat([]byte{0, 9}, amqpLong(0), amqpLongString("PLAIN"), amqpLongString("en_US"))
	if err := writeAMQPMethod(connection, 0, amqpConnectionStart, start); err != nil {
		return err
	}
	for {
		frameType, channel, payload, err := readAMQPFrame(connection)
		if err != nil {
			return err
		}
		if frameType != 1 {
			continue
		}
		method := amqpMethod{binary.BigEndian.Uint16(payload), binary.BigEndian.Uint16(payload[2:])}
		if method == amqpBasicAck || method == amqpBasicNack {
			broker.settled <- method
			continue
		}
		if err := broker.reply(connection, channel, method); err != nil {
			return err
		}
		if method == amqpBasicCancel {
			broker.cancelled <- struct{}{}
			if broker.stallAfterCancel {
				return broker.stall(connection)
			}
		}
	}
}

func (broker *scriptedBroker) reply(connection net.Conn, channel uint16, method amqpMethod) error {
	queue := protocol.ReadyQueue("tenant", "version")
	accepted := amqpMethod{method.class, method.method + 1}
	switch method {
	case amqpConnectionStartOK:
		return writeAMQPMethod(connection, 0, amqpConnectionTune, make([]byte, 8))
	case amqpConnectionOpen:
		return writeAMQPMethod(connection, 0, accepted, amqpShortString(""))
	case amqpChannelOpen:
		return writeAMQPMethod(connection, channel, accepted, amqpLongString(""))
	case amqpQueueDeclare:
		return writeAMQPMethod(connection, channel, accepted, slices.Concat(amqpShortString(queue), amqpLong(0), amqpLong(0)))
	case amqpBasicQos, amqpExchangeDeclare, amqpQueueBind, amqpChannelClose:
		return writeAMQPMethod(connection, channel, accepted, nil)
	case amqpBasicCancel:
		return writeAMQPMethod(connection, channel, accepted, amqpShortString(queue))
	case amqpBasicConsume:
		if err := writeAMQPMethod(connection, channel, accepted, amqpShortString(queue)); err != nil {
			return err
		}
		return writeAMQPNotification(connection, channel, queue)
	}
	return nil
}

func (broker *scriptedBroker) stall(connection net.Conn) error {
	heartbeat := time.NewTicker(500 * time.Millisecond)
	defer heartbeat.Stop()
	for {
		select {
		case <-broker.stopped:
			return errors.New("test finished")
		case <-heartbeat.C:
			if err := writeAMQPFrame(connection, 8, 0, nil); err != nil {
				return err
			}
		}
	}
}

func writeAMQPNotification(connection net.Conn, channel uint16, queue string) error {
	body := []byte(`{"version":1,"tenant_id":"tenant","dispatch_id":"dispatch","task_id":"task","definition_version_id":"version"}`)
	const deliveryTag, contentTypeAndMessageID = 1, 0x8080
	delivery := slices.Concat(amqpShortString(queue), binary.BigEndian.AppendUint64(nil, deliveryTag), []byte{0},
		amqpShortString(""), amqpShortString(queue))
	if err := writeAMQPMethod(connection, channel, amqpBasicDeliver, delivery); err != nil {
		return err
	}
	header := binary.BigEndian.AppendUint16(nil, amqpBasicDeliver.class)
	header = binary.BigEndian.AppendUint16(header, 0)
	header = binary.BigEndian.AppendUint64(header, uint64(len(body)))
	header = binary.BigEndian.AppendUint16(header, contentTypeAndMessageID)
	header = slices.Concat(header, amqpShortString(protocol.NotificationContentType), amqpShortString("dispatch"))
	if err := writeAMQPFrame(connection, 2, channel, header); err != nil {
		return err
	}
	return writeAMQPFrame(connection, 3, channel, body)
}

func writeAMQPMethod(connection net.Conn, channel uint16, method amqpMethod, arguments []byte) error {
	payload := binary.BigEndian.AppendUint16(nil, method.class)
	payload = binary.BigEndian.AppendUint16(payload, method.method)
	return writeAMQPFrame(connection, 1, channel, append(payload, arguments...))
}

func writeAMQPFrame(connection net.Conn, frameType byte, channel uint16, payload []byte) error {
	frame := bytes.NewBuffer([]byte{frameType})
	frame.Write(binary.BigEndian.AppendUint16(nil, channel))
	frame.Write(amqpLong(uint32(len(payload))))
	frame.Write(payload)
	frame.WriteByte(0xCE)
	_, err := connection.Write(frame.Bytes())
	return err
}

func readAMQPFrame(connection net.Conn) (byte, uint16, []byte, error) {
	header := make([]byte, 7)
	if _, err := io.ReadFull(connection, header); err != nil {
		return 0, 0, nil, err
	}
	payload := make([]byte, binary.BigEndian.Uint32(header[3:])+1)
	if _, err := io.ReadFull(connection, payload); err != nil {
		return 0, 0, nil, err
	}
	return header[0], binary.BigEndian.Uint16(header[1:]), payload[:len(payload)-1], nil
}

func amqpLong(value uint32) []byte {
	return binary.BigEndian.AppendUint32(nil, value)
}

func amqpShortString(value string) []byte {
	return append([]byte{byte(len(value))}, value...)
}

func amqpLongString(value string) []byte {
	return append(amqpLong(uint32(len(value))), value...)
}
