package workflow

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/identity"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
	"github.com/vsinghania/el-capitan/sdk/go/internal/rabbitmq"
)

const (
	subscriptionSetupTimeout = 5 * time.Second
	consumerCancelTimeout    = 5 * time.Second
	sessionCloseTimeout      = time.Second
)

func consumeWithReconnect(intakeCtx context.Context, options WorkerOptions, tenantID string, subscriptions []protocol.Subscription, pools *executionPools) {
	for intakeCtx.Err() == nil {
		err := consumeSubscriptions(intakeCtx, options, tenantID, subscriptions, pools)
		if err != nil && intakeCtx.Err() == nil {
			slog.WarnContext(intakeCtx, "worker subscription interrupted", "worker_id", options.WorkerID,
				"error", "AMQP subscription unavailable")
			pause(intakeCtx, time.Second)
		}
	}
}

// consumeSubscriptions runs one broker session. Losing the session returns at
// once and leaves claimed assignments running. Stopping intake keeps the session
// open until those assignments have been settled on it.
func consumeSubscriptions(intakeCtx context.Context, options WorkerOptions, tenantID string, definitions []protocol.Subscription, pools *executionPools) error {
	connection, err := rabbitmq.Open(intakeCtx, options.BrokerURL)
	if err != nil {
		return err
	}
	defer connection.Close()

	session, err := openBrokerSession(intakeCtx, connection, tenantID, definitions, options.ConcurrencyPerSubscription)
	if err != nil {
		return err
	}
	var subscriptionReaders sync.WaitGroup
	for subscription, deliveries := range session.deliveries {
		subscriptionReaders.Go(func() {
			session.forwardDeliveries(intakeCtx, tenantID, subscription, deliveries, pools.pendingFor(subscription))
		})
	}

	select {
	case <-intakeCtx.Done():
	case <-session.channelClosed:
	case <-session.consumerCancelled:
	}
	if intakeCtx.Err() == nil {
		// Reconnect the whole set if any subscription ends.
		connection.Close()
		close(session.intakeEnded)
		subscriptionReaders.Wait()
		return errors.New("broker subscriptions closed")
	}

	if err := session.cancelConsumers(min(consumerCancelTimeout, options.ShutdownDrain)); err != nil {
		slog.WarnContext(intakeCtx, "worker delivery return interrupted", "worker_id", options.WorkerID,
			"error", "AMQP subscription shutdown interrupted")
		connection.Close()
	}
	close(session.intakeEnded)
	subscriptionReaders.Wait()
	// The worker's drain period bounds this wait by cancelling execution.
	session.inFlight.Wait()
	session.close()
	return nil
}

type workerDelivery struct {
	tenantID       string
	subscription   protocol.Subscription
	brokerDelivery amqp.Delivery
	session        *brokerSession
}

func (delivery workerDelivery) decodeNotification() (protocol.Notification, error) {
	var notification protocol.Notification
	if len(delivery.brokerDelivery.Body) > protocol.MaxNotificationBytes ||
		delivery.brokerDelivery.ContentType != protocol.NotificationContentType ||
		json.Unmarshal(delivery.brokerDelivery.Body, &notification, json.RejectUnknownMembers(true)) != nil ||
		!delivery.matchesNotification(notification) {
		return notification, errors.New("invalid task notification")
	}
	return notification, nil
}

func (delivery workerDelivery) matchesNotification(notification protocol.Notification) bool {
	return notification.Version == protocol.NotificationVersion &&
		notification.TenantID == delivery.tenantID &&
		notification.DefinitionVersionID == delivery.subscription.DefinitionVersionID &&
		identity.ValidDurableIdentifier(notification.DispatchID) &&
		identity.ValidDurableIdentifier(notification.TaskID) &&
		delivery.brokerDelivery.MessageId == notification.DispatchID &&
		delivery.brokerDelivery.RoutingKey == delivery.subscription.Queue
}

func (delivery workerDelivery) acknowledge() error {
	return delivery.brokerDelivery.Ack(false)
}

func (delivery workerDelivery) reject(requeue bool) error {
	return delivery.brokerDelivery.Reject(requeue)
}

// returnUnclaimed gives the notification to another worker. It waits until this
// session has no consumers, which could otherwise receive it again. RabbitMQ 4.3
// and later do not charge a requeued Nack to the delivery limit. If the session
// is gone, the broker has already requeued the notification.
func (delivery workerDelivery) returnUnclaimed() {
	<-delivery.session.intakeEnded
	_ = delivery.brokerDelivery.Nack(false, true)
}

// brokerSession owns one channel. Deliveries are settled only on the channel
// that received them.
type brokerSession struct {
	connection *rabbitmq.Connection
	channel    *amqp.Channel
	deliveries map[protocol.Subscription]<-chan amqp.Delivery

	channelClosed     <-chan *amqp.Error
	consumerCancelled <-chan string
	// intakeEnded is closed once every consumer is cancelled or the session is lost.
	intakeEnded chan struct{}
	// inFlight counts deliveries passed to an execution slot and not yet settled.
	inFlight sync.WaitGroup
}

func openBrokerSession(ctx context.Context, connection *rabbitmq.Connection, tenantID string, definitions []protocol.Subscription, prefetchPerConsumer int) (*brokerSession, error) {
	subscriptionCtx, cancelSubscription := context.WithTimeout(ctx, subscriptionSetupTimeout)
	defer cancelSubscription()
	// All of channel setup uses synchronous AMQP calls. Closing the socket
	// interrupts a blocked call when the setup deadline or intake expires.
	// Nothing is claimed before setup finishes, so no settlement is lost.
	stopClosingConnection := context.AfterFunc(subscriptionCtx, connection.Close)
	defer stopClosingConnection()
	channel, err := connection.Channel()
	if err := subscriptionCtx.Err(); err != nil {
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	// RabbitMQ applies this limit to each consumer. Claimed notifications stay
	// unacknowledged, so it matches the subscription's execution slots.
	if err := channel.Qos(prefetchPerConsumer, 0, false); err != nil {
		return nil, err
	}
	session := &brokerSession{
		connection:    connection,
		channel:       channel,
		deliveries:    make(map[protocol.Subscription]<-chan amqp.Delivery, len(definitions)),
		channelClosed: channel.NotifyClose(make(chan *amqp.Error, 1)),
		// The client blocks on this channel, so it holds one entry per consumer.
		consumerCancelled: channel.NotifyCancel(make(chan string, len(definitions))),
		intakeEnded:       make(chan struct{}),
	}
	topology := rabbitmq.NewTaskTopology(channel)
	for _, subscription := range definitions {
		if err := topology.Declare(tenantID, subscription.Queue); err != nil {
			return nil, err
		}
		// Use the queue name as the consumer tag so shutdown can cancel it.
		deliveries, err := channel.Consume(subscription.Queue, subscription.Queue, false, false, false, false, nil)
		if err != nil {
			return nil, err
		}
		session.deliveries[subscription] = deliveries
	}
	return session, nil
}

// forwardDeliveries passes notifications to the subscription's slots until its
// consumer ends. After a reconnect, assignments from an earlier session can still
// hold slots. Up to one prefetch then waits here unclaimed.
func (session *brokerSession) forwardDeliveries(intakeCtx context.Context, tenantID string, subscription protocol.Subscription, deliveries <-chan amqp.Delivery, pending chan<- workerDelivery) {
	for brokerDelivery := range deliveries {
		delivery := workerDelivery{
			tenantID:       tenantID,
			subscription:   subscription,
			brokerDelivery: brokerDelivery,
			session:        session,
		}
		session.inFlight.Add(1)
		select {
		case pending <- delivery:
			continue
		case <-intakeCtx.Done():
		case <-session.intakeEnded:
		}
		delivery.returnUnclaimed()
		session.inFlight.Done()
	}
}

func (session *brokerSession) hasEndedIntake() bool {
	select {
	case <-session.intakeEnded:
		return true
	default:
		return false
	}
}

// cancelConsumers stops new deliveries and leaves the channel open. The client
// then closes each consumer's delivery channel after flushing it.
func (session *brokerSession) cancelConsumers(timeout time.Duration) error {
	interrupt := time.AfterFunc(timeout, session.connection.Close)
	defer interrupt.Stop()
	for subscription := range session.deliveries {
		if err := session.channel.Cancel(subscription.Queue, false); err != nil {
			return err
		}
	}
	return nil
}

// close waits for the broker to process earlier settlements on the channel.
// The caller closes the connection, which requeues anything left unsettled.
func (session *brokerSession) close() {
	interrupt := time.AfterFunc(sessionCloseTimeout, session.connection.Close)
	defer interrupt.Stop()
	_ = session.channel.Close()
}
