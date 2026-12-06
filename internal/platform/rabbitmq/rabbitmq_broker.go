// Package rabbitmq owns the engine's task-ready RabbitMQ topology and publisher.
package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/platform/amqptransport"
)

// Broker publishes committed dispatches and reports topology and flow readiness.
type Broker struct {
	url          string
	publications dispatch.IService
	ready        atomic.Bool
}

func NewBroker(connectionURL string, publications dispatch.IService) (*Broker, error) {
	if _, err := amqp.ParseURI(connectionURL); err != nil {
		return nil, errors.New("BROKER_URL must be a valid AMQP URL")
	}
	if publications == nil {
		return nil, errors.New("broker requires the dispatch service")
	}
	return &Broker{url: connectionURL, publications: publications}, nil
}

func (broker *Broker) Ready() bool {
	return broker.ready.Load()
}

// Run owns the reconnect and publication loop. Its caller cancels and joins it.
func (broker *Broker) Run(ctx context.Context) {
	defer broker.ready.Store(false)
	outageLogged := false
	for ctx.Err() == nil {
		started, err := broker.session(ctx)
		broker.ready.Store(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil && (started || !outageLogged) {
			slog.WarnContext(ctx, "dispatch publisher interrupted", "error", "dispatch publication unavailable")
			outageLogged = true
		}
		wait(ctx, time.Second)
	}
}

func (broker *Broker) session(ctx context.Context) (bool, error) {
	connection, err := amqptransport.Open(ctx, broker.url)
	if err != nil {
		return false, err
	}
	defer connection.Close()
	stopOnCancel := context.AfterFunc(ctx, connection.Close)
	defer stopOnCancel()

	closed := connection.AMQP.NotifyClose(make(chan *amqp.Error, 1))
	blocked := connection.AMQP.NotifyBlocked(make(chan amqp.Blocking, 8))
	setupCtx, cancelSetup := context.WithTimeout(ctx, 5*time.Second)
	publisher, err := newPublisher(setupCtx, connection, broker.publications)
	cancelSetup()
	if err != nil {
		return false, err
	}
	broker.ready.Store(true)
	slog.InfoContext(ctx, "dispatch publisher ready")

	sessionCtx, cancelSession := context.WithCancel(ctx)
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		broker.watchConnection(sessionCtx, closed, blocked)
		cancelSession()
		connection.Close()
	}()
	defer func() {
		cancelSession()
		<-watched
	}()

	return true, publisher.run(sessionCtx, broker.Ready)
}

func (broker *Broker) watchConnection(ctx context.Context, closed <-chan *amqp.Error, blocked <-chan amqp.Blocking) {
	defer broker.ready.Store(false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-closed:
			return
		case notification, open := <-blocked:
			if !open {
				return
			}
			broker.ready.Store(!notification.Active)
			if notification.Active {
				slog.WarnContext(ctx, "broker connection blocked", "error", "AMQP publishing blocked")
			}
		}
	}
}

func wait(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
