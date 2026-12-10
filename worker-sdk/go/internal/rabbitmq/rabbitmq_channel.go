package rabbitmq

import (
	"context"

	amqp "github.com/rabbitmq/amqp091-go"
)

// OpenChannel opens an AMQP channel. Cancelling an in-flight open closes the
// connection to interrupt the client's synchronous negotiation.
func OpenChannel(ctx context.Context, connection *Connection) (*amqp.Channel, error) {
	stopClosingConnection := context.AfterFunc(ctx, connection.Close)
	defer stopClosingConnection()

	channel, err := connection.amqpConnection.Channel()
	if contextErr := ctx.Err(); contextErr != nil {
		connection.Close()
		return nil, contextErr
	}
	return channel, err
}
