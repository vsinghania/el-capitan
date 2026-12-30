package elcapitan

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"reflect"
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

// TaskHandler executes tasks of one exact definition version.
type TaskHandler interface {
	// Metadata identifies the contract that the handler implements. NewWorker
	// reads it once.
	Metadata() HandlerMetadata
	// Execute runs consumer code for one attempt. The context signals loss of
	// ownership or shutdown. Return Success, Suspend, or a zero HandlerResult with
	// an error. Ordinary errors are retryable. Use Permanent for an error that
	// cannot succeed on retry.
	//
	// The worker calls Execute on the registered instance, and calls can overlap.
	// Keep state of a single task out of the handler.
	Execute(context.Context, Task) (HandlerResult, error)
}

// HandlerMetadata names an exact definition version and can pin its contract.
type HandlerMetadata struct {
	Definition DefinitionReference // An empty scope means TenantScope.
	// ExpectedContentHash stops the worker from starting unless the registered
	// contract has this hash. When it is empty, the hash is not checked.
	ExpectedContentHash string
}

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
	// Handlers holds one handler for each exact definition version, at most 32.
	Handlers []TaskHandler
}

// handlerRegistry holds the handlers by normalized reference. The references are
// in the order that the engine uses for subscriptions.
type handlerRegistry struct {
	references []DefinitionReference
	handlers   map[DefinitionReference]registeredHandler
}

type registeredHandler struct {
	handler             TaskHandler
	expectedContentHash string
}

func (options WorkerOptions) validate() (WorkerOptions, handlerRegistry, error) {
	if !validWorkerBrokerURL(options.BrokerURL) {
		return options, handlerRegistry{}, errors.New("worker broker URL must be a valid AMQP URL")
	}
	if !identity.ValidDurableIdentifier(options.WorkerID) {
		return options, handlerRegistry{}, errors.New("worker ID must contain 1 to 128 ASCII letters, digits, underscores or hyphens")
	}
	if err := options.resolveExecutionLimits(); err != nil {
		return options, handlerRegistry{}, err
	}
	registry, err := newHandlerRegistry(options.Handlers)
	if err != nil {
		return options, handlerRegistry{}, err
	}
	if len(registry.references)*options.ConcurrencyPerSubscription > maxWorkerExecutionSlots {
		return options, handlerRegistry{}, errors.New("worker handlers multiplied by concurrency per subscription must not exceed 64")
	}
	return options, registry, nil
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

func newHandlerRegistry(taskHandlers []TaskHandler) (handlerRegistry, error) {
	if len(taskHandlers) == 0 || len(taskHandlers) > protocol.MaxWorkerTaskTypes {
		return handlerRegistry{}, errors.New("worker requires between 1 and 32 task handlers")
	}

	registry := handlerRegistry{
		references: make([]DefinitionReference, 0, len(taskHandlers)),
		handlers:   make(map[DefinitionReference]registeredHandler, len(taskHandlers)),
	}
	for _, handler := range taskHandlers {
		if isNilHandler(handler) {
			return handlerRegistry{}, errors.New("worker requires non-nil task handlers")
		}
		metadata := handler.Metadata()
		reference := metadata.Definition
		if reference.Scope == "" {
			reference.Scope = TenantScope
		}
		if !validHandlerMetadata(reference, metadata.ExpectedContentHash) {
			return handlerRegistry{}, errors.New("worker handlers require a valid exact definition reference and content hash")
		}
		if _, duplicate := registry.handlers[reference]; duplicate {
			return handlerRegistry{}, errors.New("worker handlers contain a duplicate definition reference")
		}
		registry.references = append(registry.references, reference)
		registry.handlers[reference] = registeredHandler{handler: handler, expectedContentHash: metadata.ExpectedContentHash}
	}
	slices.SortFunc(registry.references, func(a, b DefinitionReference) int {
		return cmp.Or(cmp.Compare(a.Scope, b.Scope), cmp.Compare(a.Name, b.Name), cmp.Compare(a.Version, b.Version))
	})
	return registry, nil
}

// isNilHandler also finds a nil value inside a non-nil interface, such as a nil
// pointer or function, which would otherwise fail on every task. The kinds are all
// those that can be nil and have methods.
func isNilHandler(handler TaskHandler) bool {
	if handler == nil {
		return true
	}
	value := reflect.ValueOf(handler)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func validHandlerMetadata(reference DefinitionReference, expectedContentHash string) bool {
	return protocol.ValidDefinitionReference(string(reference.Scope), reference.Name, reference.Version) &&
		(expectedContentHash == "" || validContentHash(expectedContentHash))
}

func validContentHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}
