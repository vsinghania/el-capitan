package rabbitmq

import (
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

// TaskTopology caches successful declarations for one channel. The caller
// serializes declarations and creates a new cache when replacing the channel.
type TaskTopology struct {
	channel *amqp.Channel
	ready   map[string]struct{}
	tenants map[string]struct{}
}

func NewTaskTopology(channel *amqp.Channel) *TaskTopology {
	return &TaskTopology{channel: channel, ready: make(map[string]struct{}), tenants: make(map[string]struct{})}
}

func (topology *TaskTopology) Declare(tenantID, queue string) error {
	if _, ok := topology.ready[queue]; ok {
		return nil
	}
	// A long-lived publisher can encounter many tenant/definition pairs.
	if len(topology.ready) >= 4096 {
		clear(topology.ready)
		clear(topology.tenants)
	}
	exchange, quarantine := workerwire.DeadLetterExchange(tenantID), workerwire.QuarantineQueue(tenantID)
	if err := topology.declareQuarantine(tenantID, exchange, quarantine); err != nil {
		return err
	}
	_, err := topology.channel.QueueDeclare(queue, true, false, false, false, amqp.Table{
		"x-queue-type": workerwire.QuorumQueueType, "x-delivery-limit": int32(workerwire.DeliveryLimit),
		"x-dead-letter-exchange": exchange, "x-dead-letter-routing-key": quarantine,
		"x-overflow": workerwire.QueueOverflow, "x-dead-letter-strategy": workerwire.DeadLetterStrategy,
	})
	if err == nil {
		topology.ready[queue] = struct{}{}
	}
	return err
}

func (topology *TaskTopology) declareQuarantine(tenantID, exchange, queue string) error {
	if _, ok := topology.tenants[tenantID]; ok {
		return nil
	}
	if err := topology.channel.ExchangeDeclare(exchange, workerwire.DeadLetterExchangeType, true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := topology.channel.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": workerwire.QuorumQueueType}); err != nil {
		return err
	}
	if err := topology.channel.QueueBind(queue, queue, exchange, false, nil); err != nil {
		return err
	}
	topology.tenants[tenantID] = struct{}{}
	return nil
}
