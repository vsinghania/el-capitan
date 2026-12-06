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
	taskType       string
	brokerDelivery amqp.Delivery
}

func (delivery workerDelivery) decodeNotification() (workerwire.Notification, error) {
	var notification workerwire.Notification
	if len(delivery.brokerDelivery.Body) > workerwire.MaxNotificationBytes ||
		delivery.brokerDelivery.ContentType != "application/json" ||
		json.Unmarshal(delivery.brokerDelivery.Body, &notification, json.RejectUnknownMembers(true)) != nil ||
		notification.Version != 1 || notification.Type != delivery.taskType ||
		!identity.ValidDurableIdentifier(notification.DispatchID) || !identity.ValidDurableIdentifier(notification.TaskID) ||
		delivery.brokerDelivery.MessageId != notification.DispatchID ||
		delivery.brokerDelivery.RoutingKey != workerwire.ReadyQueue(delivery.taskType) {
		return notification, errors.New("invalid task notification")
	}
	return notification, nil
}

func openSubscriptions(ctx context.Context, connection *rabbitmq.Connection, taskTypes []string, prefetchPerConsumer int) (map[string]<-chan amqp.Delivery, error) {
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
	subscriptions := make(map[string]<-chan amqp.Delivery, len(taskTypes))
	for _, taskType := range taskTypes {
		deliveries, err := channel.Consume(workerwire.ReadyQueue(taskType), "", false, false, false, false, nil)
		if err != nil {
			return nil, err
		}
		subscriptions[taskType] = deliveries
	}
	return subscriptions, nil
}

func forwardDeliveries(ctx context.Context, taskType string, deliveries <-chan amqp.Delivery, pendingDeliveries chan<- workerDelivery) {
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
			case pendingDeliveries <- workerDelivery{taskType: taskType, brokerDelivery: delivery}:
			}
		}
	}
}
