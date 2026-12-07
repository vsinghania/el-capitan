package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"sort"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

// Task describes a claimed task. TaskID is stable across attempts and may be
// used as an idempotency key by a consumer's external side effects.
type Task struct {
	JobID          string
	TaskID         string
	AttemptID      string
	Type           string
	Input          json.RawMessage
	CorrelationID  string
	FencingToken   int64
	DeadlineAt     time.Time
	LeaseExpiresAt time.Time // Initial lease expiry as reported by the engine.
}

// Handler executes consumer code. The context signals loss of ownership or shutdown.
// Return a JSON value conforming to the configured output schema or an error.
// Ordinary errors are retryable. Use Permanent for an error that cannot succeed on retry.
type Handler func(context.Context, Task) (json.RawMessage, error)

// WorkerOptions configures a single worker process. WorkerID must be unique
// among live workers. Concurrency defaults to one and is limited to 64.
type WorkerOptions struct {
	ServiceURL    string
	BrokerURL     string
	WorkerID      string
	Concurrency   int
	ShutdownDrain time.Duration // Defaults to five seconds when zero.
	Handlers      map[string]Handler
}

func (options WorkerOptions) validate() (WorkerOptions, []string, error) {
	serviceURL, err := url.Parse(options.ServiceURL)
	if err != nil || serviceURL.Hostname() == "" || serviceURL.User != nil ||
		serviceURL.RawQuery != "" || serviceURL.ForceQuery || serviceURL.Fragment != "" ||
		(serviceURL.Scheme != "http" && serviceURL.Scheme != "https") {
		return options, nil, errors.New("worker service URL must be an HTTP or HTTPS base URL")
	}
	brokerURL, err := url.Parse(options.BrokerURL)
	if err != nil || brokerURL.Hostname() == "" {
		return options, nil, errors.New("worker broker URL must be a valid AMQP URL")
	}
	if _, err := amqp.ParseURI(options.BrokerURL); err != nil {
		return options, nil, errors.New("worker broker URL must be a valid AMQP URL")
	}
	if !identity.ValidDurableIdentifier(options.WorkerID) {
		return options, nil, errors.New("worker ID must contain 1 to 128 ASCII letters, digits, underscores or hyphens")
	}
	if options.Concurrency == 0 {
		options.Concurrency = 1
	}
	if options.Concurrency < 1 || options.Concurrency > 64 {
		return options, nil, errors.New("worker concurrency must be between 1 and 64")
	}
	if options.ShutdownDrain == 0 {
		options.ShutdownDrain = 5 * time.Second
	}
	if options.ShutdownDrain < time.Millisecond || options.ShutdownDrain > 5*time.Minute {
		return options, nil, errors.New("worker shutdown drain must be between 1ms and 5m")
	}
	if len(options.Handlers) == 0 || len(options.Handlers) > workerwire.MaxWorkerTaskTypes {
		return options, nil, errors.New("worker requires between 1 and 32 task handlers")
	}

	supportedTaskTypes := make([]string, 0, len(options.Handlers))
	handlersByTaskType := make(map[string]Handler, len(options.Handlers))
	for taskType, handler := range options.Handlers {
		if task.ValidateType(taskType) != nil || handler == nil {
			return options, nil, errors.New("worker requires a non-nil handler per valid versioned task type")
		}
		supportedTaskTypes = append(supportedTaskTypes, taskType)
		handlersByTaskType[taskType] = handler
	}
	sort.Strings(supportedTaskTypes)
	options.Handlers = handlersByTaskType
	options.ServiceURL = strings.TrimRight(options.ServiceURL, "/")
	return options, supportedTaskTypes, nil
}
