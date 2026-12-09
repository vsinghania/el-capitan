// Package health determines admission readiness independently of HTTP or AMQP.
package health

import (
	"context"
	"errors"
)

var ErrNotReady = errors.New("database is not ready")

// Service reports admission readiness through the database.
type Service struct {
	database IDatabaseAvailability
}

func NewService(database IDatabaseAvailability) (*Service, error) {
	if database == nil {
		return nil, errors.New("readiness requires a database dependency")
	}
	return &Service{database: database}, nil
}

func (checker *Service) Check(ctx context.Context) error {
	if err := checker.database.Ping(ctx); err != nil {
		return errors.Join(ErrNotReady, err)
	}
	return nil
}
