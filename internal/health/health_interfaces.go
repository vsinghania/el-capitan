package health

import "context"

type IDatabaseAvailability interface {
	Ping(context.Context) error
}
