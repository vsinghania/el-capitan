package workflow

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/el-capitan/sdk/go/internal/identity"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

const (
	maxWorkerExecutionSlots = 64
	defaultShutdownDrain    = 5 * time.Second
	maxShutdownDrain        = 5 * time.Minute
)

// Task describes a claimed task. TaskID is stable across attempts and may be
// used as an idempotency key by a consumer's external side effects.
type Task struct {
	TaskID              string
	AttemptID           string
	Definition          DefinitionReference
	DefinitionVersionID string
	Input               json.RawMessage
	CorrelationID       string
	FencingToken        int64
	DeadlineAt          time.Time
	LeaseExpiresAt      time.Time // Initial lease expiry as reported by the engine.
	CheckpointState     json.RawMessage
	CheckpointRevision  int64
	PendingResume       *PendingResume
	SuspensionCount     int
	MaxSuspensions      int
	FailureCount        int
	MaxAttempts         int

	checkpoints *checkpointManager
}

// Handler executes consumer code. The context signals loss of ownership or shutdown.
// Return Success, Suspend, or a zero HandlerResult with an error.
// Ordinary errors are retryable. Use Permanent for an error that cannot succeed on retry.
type Handler func(context.Context, Task) (HandlerResult, error)

// Checkpoint persists a new application snapshot with the current revision.
// Copies of Task share the same manager. CheckpointState and PendingResume
// describe the assignment as received by the handler.
func (task Task) Checkpoint(ctx context.Context, request CheckpointRequest) error {
	if task.checkpoints == nil {
		return ErrCheckpointClosed
	}
	return task.checkpoints.checkpoint(ctx, request)
}

// WorkerOptions configures one tenant worker. WorkerID must be unique
// among live workers in the same tenant.
type WorkerOptions struct {
	ServiceURL string
	APIKey     string
	// InsecureHTTPOrigin is the one origin outside loopback, such as
	// http://engine:8080, that may receive the API key over plain HTTP. For a
	// private network on one machine only. When it is empty, every endpoint
	// outside loopback requires HTTPS.
	InsecureHTTPOrigin string
	BrokerURL          string
	WorkerID           string
	// ConcurrencyPerSubscription is the number of execution slots dedicated to
	// each registered definition version. Subscriptions never share slots. It
	// defaults to one, and slots across all handlers are limited to 64.
	ConcurrencyPerSubscription int
	ShutdownDrain              time.Duration // Defaults to five seconds when zero.
	Handlers                   map[DefinitionReference]HandlerRegistration
}

// HandlerRegistration can pin a handler to the full immutable contract hash.
type HandlerRegistration struct {
	Handler             Handler
	ExpectedContentHash string
}

func (options WorkerOptions) validate() (WorkerOptions, []DefinitionReference, error) {
	if !validWorkerBrokerURL(options.BrokerURL) {
		return options, nil, errors.New("worker broker URL must be a valid AMQP URL")
	}
	if !identity.ValidDurableIdentifier(options.WorkerID) {
		return options, nil, errors.New("worker ID must contain 1 to 128 ASCII letters, digits, underscores or hyphens")
	}
	if err := options.resolveExecutionLimits(); err != nil {
		return options, nil, err
	}
	handlers, references, err := normalizeHandlerRegistrations(options.Handlers)
	if err != nil {
		return options, nil, err
	}
	if len(references)*options.ConcurrencyPerSubscription > maxWorkerExecutionSlots {
		return options, nil, errors.New("worker handlers multiplied by concurrency per subscription must not exceed 64")
	}
	options.Handlers = handlers
	return options, references, nil
}

func (options *WorkerOptions) resolveExecutionLimits() error {
	if options.ConcurrencyPerSubscription == 0 {
		options.ConcurrencyPerSubscription = 1
	}
	if options.ConcurrencyPerSubscription < 1 || options.ConcurrencyPerSubscription > maxWorkerExecutionSlots {
		return errors.New("worker concurrency per subscription must be between 1 and 64")
	}
	if options.ShutdownDrain == 0 {
		options.ShutdownDrain = defaultShutdownDrain
	}
	if options.ShutdownDrain < time.Millisecond || options.ShutdownDrain > maxShutdownDrain {
		return errors.New("worker shutdown drain must be between 1ms and 5m")
	}
	return nil
}

func validWorkerBrokerURL(rawURL string) bool {
	brokerURL, err := url.Parse(rawURL)
	if err != nil || brokerURL.Hostname() == "" {
		return false
	}
	_, err = amqp.ParseURI(rawURL)
	return err == nil
}

func normalizeHandlerRegistrations(registrations map[DefinitionReference]HandlerRegistration) (map[DefinitionReference]HandlerRegistration, []DefinitionReference, error) {
	if len(registrations) == 0 || len(registrations) > protocol.MaxWorkerTaskTypes {
		return nil, nil, errors.New("worker requires between 1 and 32 task handlers")
	}

	references := make([]DefinitionReference, 0, len(registrations))
	handlers := make(map[DefinitionReference]HandlerRegistration, len(registrations))
	for reference, registration := range registrations {
		if reference.Scope == "" {
			reference.Scope = TenantScope
		}
		if !validHandlerRegistration(reference, registration) {
			return nil, nil, errors.New("worker requires a non-nil handler and valid exact definition reference")
		}
		if _, duplicate := handlers[reference]; duplicate {
			return nil, nil, errors.New("worker handlers contain a duplicate definition reference")
		}
		references = append(references, reference)
		handlers[reference] = registration
	}
	slices.SortFunc(references, func(a, b DefinitionReference) int {
		return cmp.Or(cmp.Compare(a.Scope, b.Scope), cmp.Compare(a.Name, b.Name), cmp.Compare(a.Version, b.Version))
	})
	return handlers, references, nil
}

func validHandlerRegistration(reference DefinitionReference, registration HandlerRegistration) bool {
	return protocol.ValidDefinitionReference(string(reference.Scope), reference.Name, reference.Version) &&
		registration.Handler != nil &&
		(registration.ExpectedContentHash == "" || validContentHash(registration.ExpectedContentHash))
}

func validContentHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}
