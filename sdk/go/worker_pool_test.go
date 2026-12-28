package workflow

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

func TestExecutionPoolsKeepSubscriptionSlotsAcrossSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const slots = 4
		first := protocol.Subscription{DefinitionVersionID: "first"}
		second := protocol.Subscription{DefinitionVersionID: "second"}
		active := map[string]*atomic.Int32{"first": {}, "second": {}}
		release := make(chan struct{})
		pools := startExecutionPools([]protocol.Subscription{first, second}, slots, func(delivery workerDelivery) {
			if delivery.session.hasEndedIntake() {
				delivery.returnUnclaimed()
				return
			}
			running := active[delivery.subscription.DefinitionVersionID]
			running.Add(1)
			<-release
			running.Add(-1)
		})
		intakeCtx, stopIntake := context.WithCancel(t.Context())
		requireActive := func(wantFirst, wantSecond int32) {
			t.Helper()
			synctest.Wait()
			if active["first"].Load() != wantFirst || active["second"].Load() != wantSecond {
				t.Fatalf("active assignments = %d and %d, want %d and %d",
					active["first"].Load(), active["second"].Load(), wantFirst, wantSecond)
			}
		}

		// The first subscription cannot borrow slots that the second leaves idle.
		original := newForwardingProbe(slots)
		original.forward(intakeCtx, first, pools)
		original.deliver(slots)
		requireActive(slots, 0)

		// Each replacement session buffers at most its own prefetch, unclaimed.
		for range 3 {
			replacement := newForwardingProbe(slots)
			replacement.forward(intakeCtx, first, pools)
			replacement.deliver(slots)
			requireActive(slots, 0)
			close(replacement.session.intakeEnded)
			close(replacement.deliveries)
			<-replacement.ended
			if returned := replacement.returned.Load(); returned != slots {
				t.Fatalf("closed session discarded %d buffered deliveries, want %d", returned, slots)
			}
		}

		current := newForwardingProbe(slots)
		current.forward(intakeCtx, second, pools)
		current.deliver(slots)
		requireActive(slots, slots)

		stopIntake()
		close(original.session.intakeEnded)
		close(original.deliveries)
		close(current.session.intakeEnded)
		close(current.deliveries)
		<-original.ended
		<-current.ended
		close(release)
		original.session.inFlight.Wait()
		current.session.inFlight.Wait()
		pools.stop()
		requireActive(0, 0)
	})
}

// forwardingProbe stands in for one broker session and counts returned deliveries.
type forwardingProbe struct {
	session    *brokerSession
	deliveries chan amqp.Delivery
	ended      chan struct{}
	returned   atomic.Int32
}

func newForwardingProbe(prefetch int) *forwardingProbe {
	return &forwardingProbe{
		session:    &brokerSession{intakeEnded: make(chan struct{})},
		deliveries: make(chan amqp.Delivery, prefetch),
		ended:      make(chan struct{}),
	}
}

func (probe *forwardingProbe) forward(intakeCtx context.Context, subscription protocol.Subscription, pools *executionPools) {
	go func() {
		defer close(probe.ended)
		probe.session.forwardDeliveries(intakeCtx, "tenant", subscription, probe.deliveries, pools.pendingFor(subscription))
	}()
}

func (probe *forwardingProbe) deliver(count int) {
	for range count {
		probe.deliveries <- amqp.Delivery{Acknowledger: probe}
	}
}

func (probe *forwardingProbe) Ack(uint64, bool) error { return nil }

func (probe *forwardingProbe) Reject(uint64, bool) error { return nil }

func (probe *forwardingProbe) Nack(_ uint64, multiple, requeue bool) error {
	if requeue && !multiple {
		probe.returned.Add(1)
	}
	return nil
}

func TestWorkerValidatesTotalExecutionSlots(t *testing.T) {
	for _, test := range []struct {
		handlers    int
		concurrency int
		want        int
		wantError   string
	}{
		{handlers: 1, want: 1},
		{handlers: 1, concurrency: 64, want: 64},
		{handlers: 2, concurrency: 32, want: 32},
		{handlers: 32, concurrency: 2, want: 2},
		{handlers: 2, concurrency: 33, wantError: "must not exceed 64"},
		{handlers: 32, concurrency: 3, wantError: "must not exceed 64"},
		{handlers: 1, concurrency: 65, wantError: "between 1 and 64"},
		{handlers: 1, concurrency: -1, wantError: "between 1 and 64"},
	} {
		t.Run(fmt.Sprintf("%d handlers at %d", test.handlers, test.concurrency), func(t *testing.T) {
			registrations := make(map[DefinitionReference]HandlerRegistration, test.handlers)
			for index := range test.handlers {
				reference := DefinitionReference{Name: fmt.Sprintf("test.task%d", index), Version: 1}
				registrations[reference] = HandlerRegistration{Handler: handlerReturning(HandlerResult{}, nil)}
			}
			worker, err := NewWorker(WorkerOptions{
				ServiceURL:                 "http://127.0.0.1",
				APIKey:                     "test-key",
				BrokerURL:                  "amqp://127.0.0.1",
				WorkerID:                   "worker",
				ConcurrencyPerSubscription: test.concurrency,
				Handlers:                   registrations,
			})
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("got error %v, want %q", err, test.wantError)
				}
				return
			}
			if err != nil || worker.options.ConcurrencyPerSubscription != test.want {
				t.Fatalf("got concurrency %+v, %v, want %d", worker, err, test.want)
			}
		})
	}
}
