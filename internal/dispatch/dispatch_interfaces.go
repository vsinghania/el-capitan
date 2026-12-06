package dispatch

import (
	"context"
	"time"
)

type IService interface {
	Types(context.Context) ([]string, error)
	Reserve(context.Context) (*Publication, error)
	Confirm(context.Context, Publication) error
}

// IPublicationRepository atomically reserves one oldest pending dispatch. An
// expired reservation is available to another publisher. Confirm is fenced by
// reservation ID and leaves a newer reservation untouched.
type IPublicationRepository interface {
	Types(context.Context) ([]string, error)
	Reserve(context.Context, string, time.Duration) (*Publication, error)
	Confirm(context.Context, Publication) error
}
