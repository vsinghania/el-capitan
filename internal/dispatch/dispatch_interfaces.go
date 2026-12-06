package dispatch

import (
	"context"
	"time"
)

type IService interface {
	ListRegisteredTaskTypes(ctx context.Context) ([]string, error)
	ReserveNextPublication(ctx context.Context) (*Publication, error)
	MarkPublished(ctx context.Context, publication Publication) error
}

// IPublicationRepository atomically reserves one oldest pending dispatch. An
// expired reservation is available to another publisher. MarkPublished is fenced by
// reservation ID and leaves a newer reservation untouched.
type IPublicationRepository interface {
	ListRegisteredTaskTypes(ctx context.Context) ([]string, error)
	ReserveNextPublication(ctx context.Context, reservationID string, reservationDuration time.Duration) (*Publication, error)
	MarkPublished(ctx context.Context, publication Publication) error
}

// IPublishingTransport opens a session ready to publish to the registered task
// types. The context bounds opening. The caller owns the returned session.
type IPublishingTransport interface {
	OpenPublisher(ctx context.Context, registeredTaskTypes []string) (IPublishingSession, error)
}

// IPublishingSession is one connection to a publishing transport. Ready is a
// nonblocking snapshot and can change during the session. Done closes when the
// session can no longer publish. Close releases resources and joins any
// background work.
type IPublishingSession interface {
	Ready() bool
	Done() <-chan struct{}
	// Publish returns nil only after the transport confirms routed delivery.
	// Calls are sequential within a session. An error leaves delivery uncertain.
	Publish(ctx context.Context, notification TaskReadyNotification) error
	Close()
}
