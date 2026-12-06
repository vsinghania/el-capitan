// Package rabbitmq implements the dispatch publishing transport.
package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	platformRabbitMQ "github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

// Transport opens RabbitMQ publishing sessions with engine-owned topology.
type Transport struct {
	connectionURL string
}

var _ dispatch.IPublishingTransport = (*Transport)(nil)

func NewTransport(connectionURL string) (*Transport, error) {
	if _, err := amqp.ParseURI(connectionURL); err != nil {
		return nil, errors.New("BROKER_URL must be a valid AMQP URL")
	}
	return &Transport{connectionURL: connectionURL}, nil
}

func (transport *Transport) OpenPublisher(ctx context.Context, registeredTaskTypes []string) (dispatch.IPublishingSession, error) {
	connection, err := platformRabbitMQ.Open(ctx, transport.connectionURL)
	if err != nil {
		return nil, err
	}

	setupCtx, cancelSetup := context.WithTimeout(ctx, 5*time.Second)
	defer cancelSetup()
	session, err := newPublishingSession(setupCtx, connection, registeredTaskTypes)
	if err != nil {
		connection.Close()
		return nil, err
	}
	return session, nil
}

type publishingSession struct {
	connection           *platformRabbitMQ.Connection
	channel              *amqp.Channel
	returnedMessages     <-chan amqp.Return
	publishConfirmations <-chan amqp.Confirmation
	declaredTaskQueues   map[string]struct{}

	ready         atomic.Bool
	cancelWatcher context.CancelFunc
	watcherDone   chan struct{}
}

var _ dispatch.IPublishingSession = (*publishingSession)(nil)

func newPublishingSession(ctx context.Context, connection *platformRabbitMQ.Connection, taskTypes []string) (*publishingSession, error) {
	stopSetupTimeout := context.AfterFunc(ctx, connection.Close)
	defer stopSetupTimeout()
	connectionClosed := connection.NotifyClose()
	flowNotifications := connection.NotifyBlocked()

	channel, err := platformRabbitMQ.OpenChannel(ctx, connection)
	if err != nil {
		return nil, err
	}
	if _, err := channel.QueueDeclare(workerwire.QuarantineQueue, true, false, false, false,
		amqp.Table{"x-queue-type": "quorum"}); err != nil {
		return nil, err
	}
	if err := channel.Confirm(false); err != nil {
		return nil, err
	}
	channelClosed := channel.NotifyClose(make(chan *amqp.Error, 1))
	session := &publishingSession{
		connection:           connection,
		channel:              channel,
		returnedMessages:     channel.NotifyReturn(make(chan amqp.Return, 1)),
		publishConfirmations: channel.NotifyPublish(make(chan amqp.Confirmation, 1)),
		declaredTaskQueues:   make(map[string]struct{}, len(taskTypes)),
		watcherDone:          make(chan struct{}),
	}
	for _, taskType := range taskTypes {
		if err := session.declareReadyQueue(taskType); err != nil {
			return nil, err
		}
	}
	if !stopSetupTimeout() {
		return nil, ctx.Err()
	}

	// The setup deadline no longer owns the connection. Close joins this watcher.
	watcherCtx, cancelWatcher := context.WithCancel(context.WithoutCancel(ctx))
	session.cancelWatcher = cancelWatcher
	session.ready.Store(true)
	go session.watchConnection(watcherCtx, connectionClosed, channelClosed, flowNotifications)
	return session, nil
}

func (session *publishingSession) Ready() bool {
	return session.ready.Load()
}

func (session *publishingSession) Done() <-chan struct{} {
	return session.watcherDone
}

func (session *publishingSession) Close() {
	session.cancelWatcher()
	<-session.watcherDone
}

func (session *publishingSession) watchConnection(
	ctx context.Context,
	connectionClosed, channelClosed <-chan *amqp.Error,
	flowNotifications <-chan amqp.Blocking,
) {
	defer close(session.watcherDone)
	defer session.connection.Close()
	defer session.ready.Store(false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-connectionClosed:
			return
		case <-channelClosed:
			return
		case flowNotification, notificationsOpen := <-flowNotifications:
			if !notificationsOpen {
				return
			}
			session.ready.Store(!flowNotification.Active)
			if flowNotification.Active {
				slog.WarnContext(ctx, "broker connection blocked", "error", "AMQP publishing blocked")
			}
		}
	}
}

func (session *publishingSession) declareReadyQueue(taskType string) error {
	if _, exists := session.declaredTaskQueues[taskType]; exists {
		return nil
	}
	_, err := session.channel.QueueDeclare(workerwire.ReadyQueue(taskType), true, false, false, false, amqp.Table{
		"x-queue-type":              "quorum",
		"x-delivery-limit":          int32(20),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": workerwire.QuarantineQueue,
		"x-overflow":                "reject-publish",
		"x-dead-letter-strategy":    "at-least-once",
	})
	if err == nil {
		session.declaredTaskQueues[taskType] = struct{}{}
	}
	return err
}

func (session *publishingSession) Publish(ctx context.Context, notification dispatch.TaskReadyNotification) error {
	stopPublishTimeout := context.AfterFunc(ctx, session.connection.Close)
	defer stopPublishTimeout()
	// Another service instance can register a type after this connection starts.
	if err := session.declareReadyQueue(notification.TaskType); err != nil {
		return err
	}
	notificationBody, err := json.Marshal(workerwire.Notification{
		Version:    1,
		DispatchID: notification.DispatchID,
		TaskID:     notification.TaskID,
		Type:       notification.TaskType,
	})
	if err != nil {
		return err
	}
	err = session.channel.PublishWithContext(ctx, "", workerwire.ReadyQueue(notification.TaskType), true, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    notification.DispatchID,
		Body:         notificationBody,
	})
	if err != nil {
		return err
	}
	return session.awaitConfirmation(ctx)
}

func (session *publishingSession) awaitConfirmation(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-session.returnedMessages:
		return errors.New("dispatch was returned as unroutable")
	case confirmation, confirmationsOpen := <-session.publishConfirmations:
		if !confirmationsOpen || !confirmation.Ack {
			return errors.New("dispatch was not confirmed")
		}
		// RabbitMQ sends a mandatory return before its confirm. If both are
		// buffered, select can observe either first. Only one publish is in flight.
		select {
		case <-session.returnedMessages:
			return errors.New("dispatch was returned as unroutable")
		default:
			return nil
		}
	}
}
