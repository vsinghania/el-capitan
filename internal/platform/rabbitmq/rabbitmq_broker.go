// Package rabbitmq manages the engine's AMQP connection.
package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Broker maintains the AMQP connection and reports readiness for job admission.
type Broker struct {
	url   string
	ready atomic.Bool
}

// NewBroker validates the connection URL for use by Run.
func NewBroker(connectionURL string) (*Broker, error) {
	if _, err := amqp.ParseURI(connectionURL); err != nil {
		return nil, errors.New("BROKER_URL must be a valid AMQP URL")
	}
	return &Broker{url: connectionURL}, nil
}

func (broker *Broker) Ready() bool {
	return broker.ready.Load()
}

// Run owns connection/reconnect lifecycle until cancellation. It must be joined
// by its caller. Phase 3 replaces connection readiness with publisher readiness.
func (broker *Broker) Run(ctx context.Context) {
	defer broker.ready.Store(false)
	outageLogged := false
	for ctx.Err() == nil {
		connected, err := broker.session(ctx)
		broker.ready.Store(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil && (connected || !outageLogged) {
			// AMQP errors may include connection credentials. Log a safe category.
			slog.WarnContext(ctx, "broker connection interrupted",
				"error", "AMQP connection unavailable",
			)
			outageLogged = true
		}

		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (broker *Broker) openConnection(ctx context.Context) (*amqp.Connection, error) {
	var socket net.Conn
	connection, err := amqp.DialConfig(broker.url, amqp.Config{
		Heartbeat: 2 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			var err error
			socket, err = dialHandshakeSocket(ctx, network, address)
			return socket, err
		},
	})
	if err != nil {
		if socket != nil {
			_ = socket.Close()
		}
		return nil, err
	}
	if err := socket.SetDeadline(time.Time{}); err != nil {
		_ = connection.CloseDeadline(time.Now().Add(time.Second))
		return nil, err
	}
	return connection, nil
}

func (broker *Broker) session(ctx context.Context) (bool, error) {
	connection, err := broker.openConnection(ctx)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = connection.CloseDeadline(time.Now().Add(time.Second))
	}()
	closed := connection.NotifyClose(make(chan *amqp.Error, 1))
	blocked := connection.NotifyBlocked(make(chan amqp.Blocking, 1))
	broker.ready.Store(true)
	slog.InfoContext(ctx, "broker connection established")
	return true, broker.watchConnection(ctx, closed, blocked)
}

func (broker *Broker) watchConnection(ctx context.Context, closed <-chan *amqp.Error, blocked <-chan amqp.Blocking) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return errors.New("broker connection closed")
		case notification, open := <-blocked:
			if !open {
				return errors.New("broker notification channel closed")
			}
			broker.ready.Store(!notification.Active)
			if notification.Active {
				slog.WarnContext(ctx, "broker connection blocked", "error", "AMQP publishing blocked")
			}
		}
	}
}

func dialHandshakeSocket(ctx context.Context, network, address string) (net.Conn, error) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	socket, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	if err := socket.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		_ = socket.Close()
		return nil, err
	}
	return socket, nil
}
