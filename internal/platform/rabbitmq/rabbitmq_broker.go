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
	connectionURL   string
	dispatchService dispatch.IService
	ready           atomic.Bool
}

func NewBroker(connectionURL string, dispatchService dispatch.IService) (*Broker, error) {
	if _, err := amqp.ParseURI(connectionURL); err != nil {
		return nil, errors.New("BROKER_URL must be a valid AMQP URL")
	}
	if dispatchService == nil {
		return nil, errors.New("broker requires the dispatch service")
	}
	return &Broker{connectionURL: connectionURL, dispatchService: dispatchService}, nil
}

func (broker *Broker) Ready() bool {
	return broker.ready.Load()
}

// Run owns the reconnect and publication loop. Its caller cancels and joins it.
func (broker *Broker) Run(ctx context.Context) {
	defer broker.ready.Store(false)
	outageLogged := false
	for ctx.Err() == nil {
		publisherStarted, err := broker.runPublisherSession(ctx)
		broker.ready.Store(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil && (publisherStarted || !outageLogged) {
			slog.WarnContext(ctx, "dispatch publisher interrupted", "error", "dispatch publication unavailable")
			outageLogged = true
		}
		wait(ctx, time.Second)
	}
}

func (broker *Broker) runPublisherSession(ctx context.Context) (bool, error) {
	connection, err := amqptransport.Open(ctx, broker.connectionURL)
	if err != nil {
		return false, err
	}
	defer connection.Close()
	stopOnCancel := context.AfterFunc(ctx, connection.Close)
	defer stopOnCancel()

	connectionClosed := connection.AMQP.NotifyClose(make(chan *amqp.Error, 1))
	flowNotifications := connection.AMQP.NotifyBlocked(make(chan amqp.Blocking, 8))
	setupCtx, cancelSetup := context.WithTimeout(ctx, 5*time.Second)
	publisher, err := newPublisher(setupCtx, connection, broker.dispatchService)
	cancelSetup()
	if err != nil {
		return false, err
	}
	broker.ready.Store(true)
	slog.InfoContext(ctx, "dispatch publisher ready")

	sessionCtx, cancelSession := context.WithCancel(ctx)
	connectionWatcherDone := make(chan struct{})
	go func() {
		defer close(connectionWatcherDone)
		broker.watchConnection(sessionCtx, connectionClosed, flowNotifications)
		cancelSession()
		connection.Close()
	}()
	defer func() {
		cancelSession()
		<-connectionWatcherDone
	}()

	return true, publisher.run(sessionCtx, broker.Ready)
}

func (broker *Broker) watchConnection(ctx context.Context, connectionClosed <-chan *amqp.Error, flowNotifications <-chan amqp.Blocking) {
	defer broker.ready.Store(false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-connectionClosed:
			return
		case flowNotification, notificationsOpen := <-flowNotifications:
			if !notificationsOpen {
				return
			}
			broker.ready.Store(!flowNotification.Active)
			if flowNotification.Active {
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
