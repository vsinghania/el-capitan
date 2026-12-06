package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/platform/amqptransport"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

const publicationTimeout = 5 * time.Second

type publisher struct {
	connection           *amqptransport.Connection
	channel              *amqp.Channel
	dispatchService      dispatch.IService
	returnedMessages     <-chan amqp.Return
	publishConfirmations <-chan amqp.Confirmation
	channelClosed        <-chan *amqp.Error
	declaredTaskQueues   map[string]struct{}
}

func newPublisher(ctx context.Context, connection *amqptransport.Connection, dispatchService dispatch.IService) (*publisher, error) {
	taskTypes, err := dispatchService.ListRegisteredTaskTypes(ctx)
	if err != nil {
		return nil, err
	}
	stopTimeout := context.AfterFunc(ctx, connection.Close)
	defer stopTimeout()
	channel, err := connection.AMQP.Channel()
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
	publisher := &publisher{
		connection: connection, channel: channel, dispatchService: dispatchService,
		returnedMessages:     channel.NotifyReturn(make(chan amqp.Return, 1)),
		publishConfirmations: channel.NotifyPublish(make(chan amqp.Confirmation, 1)),
		channelClosed:        channel.NotifyClose(make(chan *amqp.Error, 1)),
		declaredTaskQueues:   make(map[string]struct{}, len(taskTypes)),
	}
	for _, taskType := range taskTypes {
		if err := publisher.declareReadyQueue(taskType); err != nil {
			return nil, err
		}
	}
	return publisher, nil
}

func (publisher *publisher) declareReadyQueue(taskType string) error {
	if _, exists := publisher.declaredTaskQueues[taskType]; exists {
		return nil
	}
	_, err := publisher.channel.QueueDeclare(workerwire.ReadyQueue(taskType), true, false, false, false, amqp.Table{
		"x-queue-type":              "quorum",
		"x-delivery-limit":          int32(20),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": workerwire.QuarantineQueue,
		"x-overflow":                "reject-publish",
		"x-dead-letter-strategy":    "at-least-once",
	})
	if err == nil {
		publisher.declaredTaskQueues[taskType] = struct{}{}
	}
	return err
}

func (publisher *publisher) run(ctx context.Context, brokerReady func() bool) error {
	for ctx.Err() == nil {
		select {
		case <-publisher.channelClosed:
			return errors.New("publisher channel closed")
		default:
		}
		if !brokerReady() {
			wait(ctx, 100*time.Millisecond)
			continue
		}
		reservedPublication, err := publisher.reserveNextPublication(ctx)
		if err != nil {
			return err
		}
		if reservedPublication == nil {
			wait(ctx, 100*time.Millisecond)
			continue
		}
		if err := publisher.publishDispatch(ctx, *reservedPublication); err != nil {
			slog.WarnContext(ctx, "dispatch publication deferred", "dispatch_id", reservedPublication.DispatchID,
				"task_id", reservedPublication.TaskID, "error", "AMQP delivery not confirmed")
			return err
		}
		if err := publisher.markPublished(ctx, *reservedPublication); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (publisher *publisher) reserveNextPublication(ctx context.Context) (*dispatch.Publication, error) {
	ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
	defer cancel()
	return publisher.dispatchService.ReserveNextPublication(ctx)
}

func (publisher *publisher) markPublished(ctx context.Context, reservedPublication dispatch.Publication) error {
	ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
	defer cancel()
	return publisher.dispatchService.MarkPublished(ctx, reservedPublication)
}

func (publisher *publisher) publishDispatch(ctx context.Context, reservedPublication dispatch.Publication) error {
	ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
	defer cancel()
	stopTimeout := context.AfterFunc(ctx, publisher.connection.Close)
	defer stopTimeout()
	// Another service instance can register a type after this connection starts.
	if err := publisher.declareReadyQueue(reservedPublication.TaskType); err != nil {
		return err
	}
	notificationBody, err := json.Marshal(workerwire.Notification{
		Version: 1, DispatchID: reservedPublication.DispatchID, TaskID: reservedPublication.TaskID, Type: reservedPublication.TaskType,
	})
	if err != nil {
		return err
	}
	err = publisher.channel.PublishWithContext(ctx, "", workerwire.ReadyQueue(reservedPublication.TaskType), true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: reservedPublication.DispatchID, Body: notificationBody,
	})
	if err != nil {
		return err
	}
	return publisher.awaitConfirmation(ctx)
}

func (publisher *publisher) awaitConfirmation(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-publisher.returnedMessages:
		return errors.New("dispatch was returned as unroutable")
	case confirmation, confirmationsOpen := <-publisher.publishConfirmations:
		if !confirmationsOpen || !confirmation.Ack {
			return errors.New("dispatch was not confirmed")
		}
		// RabbitMQ sends a mandatory return before its confirm. If both are
		// buffered, select can observe either first. Only one publish is in flight.
		select {
		case <-publisher.returnedMessages:
			return errors.New("dispatch was returned as unroutable")
		default:
			return nil
		}
	}
}
