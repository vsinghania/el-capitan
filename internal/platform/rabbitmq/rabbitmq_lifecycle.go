// Package rabbitmq adapts RabbitMQ to the dispatch publishing transport.
package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/platform/amqptransport"
)

// Broker opens RabbitMQ publishing sessions with engine-owned topology.
type Broker struct {
	connectionURL string
}

var _ dispatch.IPublishingTransport = (*Broker)(nil)

func NewBroker(connectionURL string) (*Broker, error) {
	if _, err := amqp.ParseURI(connectionURL); err != nil {
		return nil, errors.New("BROKER_URL must be a valid AMQP URL")
	}
	return &Broker{connectionURL: connectionURL}, nil
}

func (broker *Broker) OpenPublisher(ctx context.Context, registeredTaskTypes []string) (dispatch.IPublishingSession, error) {
	connection, err := amqptransport.Open(ctx, broker.connectionURL)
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
