package workflow

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/platform/amqptransport"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type workerDelivery struct {
	taskType string
	delivery amqp.Delivery
}

func (delivery workerDelivery) notification() (workerwire.Notification, error) {
	var message workerwire.Notification
	if len(delivery.delivery.Body) > workerwire.MaxNotificationBytes ||
		delivery.delivery.ContentType != "application/json" ||
		json.Unmarshal(delivery.delivery.Body, &message, json.RejectUnknownMembers(true)) != nil ||
		message.Version != 1 || message.Type != delivery.taskType ||
		!identity.ValidDurableIdentifier(message.DispatchID) || !identity.ValidDurableIdentifier(message.TaskID) ||
		delivery.delivery.MessageId != message.DispatchID ||
		delivery.delivery.RoutingKey != workerwire.ReadyQueue(delivery.taskType) {
		return message, errors.New("invalid task notification")
	}
	return message, nil
}

func openSubscriptions(ctx context.Context, connection *amqptransport.Connection, types []string, prefetch int) (map[string]<-chan amqp.Delivery, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stopTimeout := context.AfterFunc(ctx, connection.Close)
	defer stopTimeout()
	channel, err := connection.AMQP.Channel()
	if err != nil {
		return nil, err
	}
	// RabbitMQ applies per-consumer prefetch. A shared pool separately bounds
	// active claims and handlers across all subscribed types.
	if err := channel.Qos(prefetch, 0, false); err != nil {
		return nil, err
	}
	subscriptions := make(map[string]<-chan amqp.Delivery, len(types))
	for _, taskType := range types {
		messages, err := channel.Consume(workerwire.ReadyQueue(taskType), "", false, false, false, false, nil)
		if err != nil {
			return nil, err
		}
		subscriptions[taskType] = messages
	}
	return subscriptions, nil
}

func forwardDeliveries(ctx context.Context, taskType string, messages <-chan amqp.Delivery, pending chan<- workerDelivery) {
	for {
		select {
		case <-ctx.Done():
			return
		case message, open := <-messages:
			if !open {
				return
			}
			select {
			case <-ctx.Done():
				return
			case pending <- workerDelivery{taskType: taskType, delivery: message}:
			}
		}
	}
}
