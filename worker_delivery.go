package workflow

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type workerDelivery struct {
	tenantID       string
	subscription   workerwire.Subscription
	brokerDelivery amqp.Delivery
}

func (delivery workerDelivery) decodeNotification() (workerwire.Notification, error) {
	var notification workerwire.Notification
	if len(delivery.brokerDelivery.Body) > workerwire.MaxNotificationBytes ||
		delivery.brokerDelivery.ContentType != "application/json" ||
		json.Unmarshal(delivery.brokerDelivery.Body, &notification, json.RejectUnknownMembers(true)) != nil ||
		notification.Version != 1 || notification.TenantID != delivery.tenantID || notification.DefinitionVersionID != delivery.subscription.DefinitionVersionID ||
		!identity.ValidDurableIdentifier(notification.DispatchID) || !identity.ValidDurableIdentifier(notification.TaskID) ||
		delivery.brokerDelivery.MessageId != notification.DispatchID ||
		delivery.brokerDelivery.RoutingKey != delivery.subscription.Queue {
		return notification, errors.New("invalid task notification")
	}
	return notification, nil
}

func openSubscriptions(ctx context.Context, connection *rabbitmq.Connection, tenantID string, definitions []workerwire.Subscription, prefetchPerConsumer int) (map[workerwire.Subscription]<-chan amqp.Delivery, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stopTimeout := context.AfterFunc(ctx, connection.Close)
	defer stopTimeout()
	channel, err := rabbitmq.OpenChannel(ctx, connection)
	if err != nil {
		return nil, err
	}
	// RabbitMQ applies per-consumer prefetch. A shared pool separately bounds
	// active claims and handlers across all subscribed types.
	if err := channel.Qos(prefetchPerConsumer, 0, false); err != nil {
		return nil, err
	}
	subscriptions := make(map[workerwire.Subscription]<-chan amqp.Delivery, len(definitions))
	topology := rabbitmq.NewTaskTopology(channel)
	for _, subscription := range definitions {
		if err := topology.Declare(tenantID, subscription.Queue); err != nil {
			return nil, err
		}
		deliveries, err := channel.Consume(subscription.Queue, "", false, false, false, false, nil)
		if err != nil {
			return nil, err
		}
		subscriptions[subscription] = deliveries
	}
	return subscriptions, nil
}

func forwardDeliveries(ctx context.Context, tenantID string, subscription workerwire.Subscription, deliveries <-chan amqp.Delivery, pendingDeliveries chan<- workerDelivery) {
	for {
		select {
		case <-ctx.Done():
			return
		case delivery, subscriptionOpen := <-deliveries:
			if !subscriptionOpen {
				return
			}
			select {
			case <-ctx.Done():
				return
			case pendingDeliveries <- workerDelivery{tenantID: tenantID, subscription: subscription, brokerDelivery: delivery}:
			}
		}
	}
}
