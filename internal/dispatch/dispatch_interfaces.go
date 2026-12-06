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
