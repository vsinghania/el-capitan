package workflow

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/identity"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/rabbitmq"
)

func consumeWithReconnect(intakeCtx context.Context, options WorkerOptions, tenantID string, subscriptions []protocol.Subscription, pendingDeliveries chan<- workerDelivery) {
	for intakeCtx.Err() == nil {
		err := consumeSubscriptions(intakeCtx, options, tenantID, subscriptions, pendingDeliveries)
		if err != nil && intakeCtx.Err() == nil {
			slog.WarnContext(intakeCtx, "worker subscription interrupted", "worker_id", options.WorkerID,
				"error", "AMQP subscription unavailable")
			pause(intakeCtx, time.Second)
		}
	}
}

func consumeSubscriptions(intakeCtx context.Context, options WorkerOptions, tenantID string, definitions []protocol.Subscription, pendingDeliveries chan<- workerDelivery) error {
	connection, err := rabbitmq.Open(intakeCtx, options.BrokerURL)
	if err != nil {
		return err
	}
	defer connection.Close()

	subscriptions, err := openSubscriptions(intakeCtx, connection, tenantID, definitions, options.Concurrency)
	if err != nil {
		return err
	}
	sessionCtx, cancelSession := context.WithCancel(intakeCtx)
	var subscriptionReaders sync.WaitGroup
	for subscription, deliveries := range subscriptions.deliveries {
		subscriptionReaders.Go(func() {
			subscriptions.forwardDeliveries(sessionCtx, tenantID, subscription, deliveries, pendingDeliveries)
			// Reconnect the whole set if any subscription ends.
			cancelSession()
		})
	}
	<-sessionCtx.Done()
	cancelSession()
	subscriptionReaders.Wait()
	if errors.Is(context.Cause(intakeCtx), ErrWorkerAuthentication) {
		releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(intakeCtx), options.ShutdownDrain)
		defer cancelRelease()
		if err := subscriptions.returnPending(releaseCtx, connection); err != nil {
			slog.WarnContext(intakeCtx, "worker delivery return interrupted", "worker_id", options.WorkerID,
				"error", "AMQP subscription shutdown interrupted")
		}
	}
	return errors.New("broker subscriptions closed")
}

type workerDelivery struct {
	tenantID       string
	subscription   protocol.Subscription
	brokerDelivery amqp.Delivery
	session        *workerSubscriptions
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
	return delivery.session.settle(func() error { return delivery.brokerDelivery.Ack(false) })
}

func (delivery workerDelivery) reject(requeue bool) error {
	return delivery.session.settle(func() error { return delivery.brokerDelivery.Reject(requeue) })
}

type workerSubscriptions struct {
	channel    *amqp.Channel
	deliveries map[protocol.Subscription]<-chan amqp.Delivery

	settlementMu      sync.RWMutex
	settlementStopped bool
}

func openSubscriptions(ctx context.Context, connection *rabbitmq.Connection, tenantID string, definitions []protocol.Subscription, prefetchPerConsumer int) (*workerSubscriptions, error) {
	subscriptionCtx, cancelSubscription := context.WithTimeout(ctx, 5*time.Second)
	defer cancelSubscription()
	// All of channel setup uses synchronous AMQP calls. Closing the socket
	// interrupts a blocked call when the setup deadline or intake expires.
	stopClosingConnection := context.AfterFunc(subscriptionCtx, connection.Close)
	defer stopClosingConnection()
	channel, err := connection.Channel()
	if err := subscriptionCtx.Err(); err != nil {
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	// RabbitMQ applies per-consumer prefetch. A shared pool separately bounds
	// active claims and handlers across all subscribed types.
	if err := channel.Qos(prefetchPerConsumer, 0, false); err != nil {
		return nil, err
	}
	subscriptions := &workerSubscriptions{
		channel:    channel,
		deliveries: make(map[protocol.Subscription]<-chan amqp.Delivery, len(definitions)),
	}
	topology := rabbitmq.NewTaskTopology(channel)
	for _, subscription := range definitions {
		if err := topology.Declare(tenantID, subscription.Queue); err != nil {
			return nil, err
		}
		// Use the queue name as the consumer tag so shutdown can cancel it
		// before returning all outstanding deliveries on the channel.
		deliveries, err := channel.Consume(subscription.Queue, subscription.Queue, false, false, false, false, nil)
		if err != nil {
			return nil, err
		}
		subscriptions.deliveries[subscription] = deliveries
	}
	return subscriptions, nil
}

func (subscriptions *workerSubscriptions) forwardDeliveries(sessionCtx context.Context, tenantID string, subscription protocol.Subscription, deliveries <-chan amqp.Delivery, pendingDeliveries chan<- workerDelivery) {
	for {
		select {
		case <-sessionCtx.Done():
			return
		case delivery, subscriptionOpen := <-deliveries:
			if !subscriptionOpen {
				return
			}
			select {
			case <-sessionCtx.Done():
				return
			case pendingDeliveries <- workerDelivery{
				tenantID:       tenantID,
				subscription:   subscription,
				brokerDelivery: delivery,
				session:        subscriptions,
			}:
			}
		}
	}
}

func (subscriptions *workerSubscriptions) settle(settlement func() error) error {
	subscriptions.settlementMu.RLock()
	defer subscriptions.settlementMu.RUnlock()
	if subscriptions.settlementStopped {
		return amqp.ErrClosed
	}
	return settlement()
}

func (subscriptions *workerSubscriptions) returnPending(ctx context.Context, connection *rabbitmq.Connection) error {
	stopOnTimeout := context.AfterFunc(ctx, connection.Close)
	defer stopOnTimeout()

	// Finish any acknowledgement already in flight before the bulk return.
	// Subsequent settlements must never refer to the returned delivery tags.
	subscriptions.settlementMu.Lock()
	subscriptions.settlementStopped = true
	subscriptions.settlementMu.Unlock()

	for subscription := range subscriptions.deliveries {
		if err := subscriptions.channel.Cancel(subscription.Queue, false); err != nil {
			return err
		}
	}
	// Zero with multiple=true returns every outstanding delivery on the
	// channel, including prefetched deliveries still buffered by the client.
	// RabbitMQ 4.4 does not charge a requeued Nack to the delivery limit.
	if err := subscriptions.channel.Nack(0, true, true); err != nil {
		return err
	}
	return subscriptions.channel.Close()
}
