// Package health determines admission readiness independently of HTTP or AMQP.
package health

import (
	"context"
	"errors"
)

var ErrNotReady = errors.New("database or broker is not ready")

// Service reports admission readiness through database and broker abstractions.
type Service struct {
	database IDatabaseAvailability
	broker   IBrokerAvailability
}

func NewService(database IDatabaseAvailability, broker IBrokerAvailability) (*Service, error) {
	if database == nil || broker == nil {
		return nil, errors.New("readiness requires database and broker dependencies")
	}
	return &Service{database: database, broker: broker}, nil
}

func (checker *Service) Check(ctx context.Context) error {
	if !checker.broker.Ready() {
		return ErrNotReady
	}
	if err := checker.database.Ping(ctx); err != nil {
		return errors.Join(ErrNotReady, err)
	}
	return nil
}
