// Package rabbitmq owns SDK connections to the worker broker.
package rabbitmq

import (
	"context"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Connection struct {
	amqpConnection *amqp.Connection
	socket         net.Conn
}

// Open owns the socket through AMQP negotiation. Close interrupts a blocked
// channel operation and causes the broker to requeue unacknowledged deliveries.
func Open(ctx context.Context, brokerURL string, dial func(ctx context.Context, network, address string) (net.Conn, error)) (*Connection, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var socket net.Conn
	var stopClosingSocketOnCancellation func() bool
	amqpConnection, err := amqp.DialConfig(brokerURL, amqp.Config{
		Heartbeat: 2 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			var err error
			socket, err = dial(ctx, network, address)
			if err != nil {
				return nil, err
			}
			stopClosingSocketOnCancellation = context.AfterFunc(ctx, func() { _ = socket.Close() })
			return socket, nil
		},
	})
	if stopClosingSocketOnCancellation != nil {
		stopClosingSocketOnCancellation()
	}
	if err != nil {
		if socket != nil {
			_ = socket.Close()
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = socket.Close()
		return nil, err
	}
	// The AMQP client may set deadlines during negotiation.
	if err := socket.SetDeadline(time.Time{}); err != nil {
		_ = socket.Close()
		return nil, err
	}
	return &Connection{amqpConnection: amqpConnection, socket: socket}, nil
}

func (connection *Connection) Close() {
	_ = connection.socket.Close()
}

// Channel opens an AMQP channel. The caller owns the negotiation deadline
// and can close the underlying socket to interrupt synchronous AMQP calls.
func (connection *Connection) Channel() (*amqp.Channel, error) {
	return connection.amqpConnection.Channel()
}
