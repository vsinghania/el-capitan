package factory

import (
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"github.com/vsinghania/workflow-engine/internal/dispatch/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/dispatch/internal/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	platformPostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func NewPostgresService(database *platformPostgres.Database) (dispatch.IService, error) {
	return dispatch.NewService(postgres.NewRepository(database.ORM()), identity.NewID)
}

// NewRabbitMQPublisher assembles the publisher with its PostgreSQL outbox
// and the dispatch-owned RabbitMQ transport. Run opens publishing sessions.
func NewRabbitMQPublisher(database *platformPostgres.Database, brokerURL string) (*dispatch.Publisher, error) {
	publishingTransport, err := rabbitmq.NewTransport(brokerURL)
	if err != nil {
		return nil, err
	}
	dispatchService, err := NewPostgresService(database)
	if err != nil {
		return nil, err
	}
	return dispatch.NewPublisher(dispatchService, publishingTransport)
}
