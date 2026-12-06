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
	connection   *amqptransport.Connection
	channel      *amqp.Channel
	publications dispatch.IService
	returns      <-chan amqp.Return
	confirmed    <-chan amqp.Confirmation
	closed       <-chan *amqp.Error
	queues       map[string]struct{}
}

func newPublisher(ctx context.Context, connection *amqptransport.Connection, publications dispatch.IService) (*publisher, error) {
	types, err := publications.Types(ctx)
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
		connection: connection, channel: channel, publications: publications,
		returns:   channel.NotifyReturn(make(chan amqp.Return, 1)),
		confirmed: channel.NotifyPublish(make(chan amqp.Confirmation, 1)),
		closed:    channel.NotifyClose(make(chan *amqp.Error, 1)),
		queues:    make(map[string]struct{}, len(types)),
	}
	for _, taskType := range types {
		if err := publisher.declareReadyQueue(taskType); err != nil {
			return nil, err
		}
	}
	return publisher, nil
}

func (publisher *publisher) declareReadyQueue(taskType string) error {
	if _, exists := publisher.queues[taskType]; exists {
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
		publisher.queues[taskType] = struct{}{}
	}
	return err
}

func (publisher *publisher) run(ctx context.Context, ready func() bool) error {
	for ctx.Err() == nil {
		select {
		case <-publisher.closed:
			return errors.New("publisher channel closed")
		default:
		}
		if !ready() {
			wait(ctx, 100*time.Millisecond)
			continue
		}
		pending, err := publisher.reserve(ctx)
		if err != nil {
			return err
		}
		if pending == nil {
			wait(ctx, 100*time.Millisecond)
			continue
		}
		if err := publisher.publish(ctx, *pending); err != nil {
			slog.WarnContext(ctx, "dispatch publication deferred", "dispatch_id", pending.ID,
				"task_id", pending.TaskID, "error", "AMQP delivery not confirmed")
			return err
		}
		if err := publisher.confirm(ctx, *pending); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (publisher *publisher) reserve(ctx context.Context) (*dispatch.Publication, error) {
	ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
	defer cancel()
	return publisher.publications.Reserve(ctx)
}

func (publisher *publisher) confirm(ctx context.Context, pending dispatch.Publication) error {
	ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
	defer cancel()
	return publisher.publications.Confirm(ctx, pending)
}

func (publisher *publisher) publish(ctx context.Context, pending dispatch.Publication) error {
	ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
	defer cancel()
	stopTimeout := context.AfterFunc(ctx, publisher.connection.Close)
	defer stopTimeout()
	// Another service instance can register a type after this connection starts.
	if err := publisher.declareReadyQueue(pending.Type); err != nil {
		return err
	}
	body, err := json.Marshal(workerwire.Notification{
		Version: 1, DispatchID: pending.ID, TaskID: pending.TaskID, Type: pending.Type,
	})
	if err != nil {
		return err
	}
	err = publisher.channel.PublishWithContext(ctx, "", workerwire.ReadyQueue(pending.Type), true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: pending.ID, Body: body,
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
	case <-publisher.returns:
		return errors.New("dispatch was returned as unroutable")
	case confirm, open := <-publisher.confirmed:
		if !open || !confirm.Ack {
			return errors.New("dispatch was not confirmed")
		}
		// RabbitMQ sends a mandatory return before its confirm. If both are
		// buffered, select can observe either first. Only one publish is in flight.
		select {
		case <-publisher.returns:
			return errors.New("dispatch was returned as unroutable")
		default:
			return nil
		}
	}
}
