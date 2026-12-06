package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/amqptransport"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

const handlerDrainTimeout = 5 * time.Second

// Worker subscribes to registered task types and runs handlers in a fixed pool.
type Worker struct {
	options            WorkerOptions
	supportedTaskTypes []string
	apiClient          workerAPIClient
	runStarted         atomic.Bool
}

// NewWorker validates options and copies the handler registry without opening a
// connection. Configure handlers before constructing the worker.
func NewWorker(options WorkerOptions) (*Worker, error) {
	validatedOptions, supportedTaskTypes, err := options.validate()
	if err != nil {
		return nil, err
	}
	return &Worker{
		options:            validatedOptions,
		supportedTaskTypes: supportedTaskTypes,
		apiClient:          newWorkerAPIClient(validatedOptions.ServiceURL),
	}, nil
}

// Run registers and consumes until ctx is cancelled. It may be called once per
// Worker. Cancellation stops new claims and allows up to five seconds before
// cancelling the remaining handler contexts. A handler that ignores cancellation
// may keep running, so consumers must make external effects safe to repeat.
func (worker *Worker) Run(ctx context.Context) error {
	if !worker.runStarted.CompareAndSwap(false, true) {
		return errors.New("worker has already been started")
	}
	err := worker.apiClient.registerWorker(ctx, workerwire.Registration{WorkerID: worker.options.WorkerID, Types: worker.supportedTaskTypes})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	handlerLifecycleCtx, cancelHandlerLifecycle := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlerLifecycle()
	pendingDeliveries := make(chan workerDelivery)
	var handlerSlots sync.WaitGroup
	for range worker.options.Concurrency {
		handlerSlots.Go(func() { worker.runSlot(ctx, handlerLifecycleCtx, pendingDeliveries) })
	}
	for ctx.Err() == nil {
		err := worker.consumeSubscriptions(ctx, pendingDeliveries)
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "worker subscription interrupted", "worker_id", worker.options.WorkerID,
				"error", "AMQP subscription unavailable")
			pause(ctx, time.Second)
		}
	}
	close(pendingDeliveries)
	handlersDrained := make(chan struct{})
	go func() {
		handlerSlots.Wait()
		close(handlersDrained)
	}()
	drainTimer := time.NewTimer(handlerDrainTimeout)
	defer drainTimer.Stop()
	select {
	case <-handlersDrained:
	case <-drainTimer.C:
	}
	return nil
}

func (worker *Worker) consumeSubscriptions(ctx context.Context, pendingDeliveries chan<- workerDelivery) error {
	connection, err := amqptransport.Open(ctx, worker.options.BrokerURL)
	if err != nil {
		return err
	}
	defer connection.Close()
	stopOnCancel := context.AfterFunc(ctx, connection.Close)
	defer stopOnCancel()

	subscriptions, err := openSubscriptions(ctx, connection, worker.supportedTaskTypes, worker.options.Concurrency)
	if err != nil {
		return err
	}
	sessionCtx, cancelSession := context.WithCancel(ctx)
	var subscriptionReaders sync.WaitGroup
	for taskType, deliveries := range subscriptions {
		subscriptionReaders.Go(func() {
			forwardDeliveries(sessionCtx, taskType, deliveries, pendingDeliveries)
			// Reconnect the whole set if any subscription ends.
			cancelSession()
		})
	}
	<-sessionCtx.Done()
	cancelSession()
	subscriptionReaders.Wait()
	return errors.New("broker subscriptions closed")
}

func (worker *Worker) runSlot(claimCtx, handlerLifecycleCtx context.Context, pendingDeliveries <-chan workerDelivery) {
	for delivery := range pendingDeliveries {
		if claimCtx.Err() != nil {
			return
		}
		worker.handleDelivery(claimCtx, handlerLifecycleCtx, delivery)
	}
}

func (worker *Worker) handleDelivery(claimCtx, handlerLifecycleCtx context.Context, delivery workerDelivery) {
	notification, err := delivery.decodeNotification()
	if err != nil {
		slog.WarnContext(claimCtx, "worker delivery quarantined", "worker_id", worker.options.WorkerID,
			"error", "invalid dispatch notification")
		_ = delivery.brokerDelivery.Reject(false)
		return
	}
	assignment, invalidClaim, err := worker.apiClient.claimDispatch(claimCtx, workerwire.Claim{
		WorkerID: worker.options.WorkerID, RequestID: identity.NewID(), DispatchID: notification.DispatchID,
		TaskID: notification.TaskID, Type: notification.Type,
	})
	if err != nil {
		if claimCtx.Err() == nil {
			slog.WarnContext(claimCtx, "worker claim deferred", "worker_id", worker.options.WorkerID,
				"dispatch_id", notification.DispatchID, "error", err.Error())
			_ = delivery.brokerDelivery.Reject(!invalidClaim)
		}
		return
	}
	// A failed acknowledgement can redeliver the notification. The committed
	// attempt still owns execution, and a different claim ID receives obsolete.
	if err := delivery.brokerDelivery.Ack(false); err != nil {
		slog.WarnContext(claimCtx, "worker acknowledgement interrupted", "worker_id", worker.options.WorkerID,
			"dispatch_id", notification.DispatchID, "error", "AMQP acknowledgement failed")
	}
	if assignment != nil {
		worker.executeAssignment(handlerLifecycleCtx, *assignment)
	}
}

func (worker *Worker) executeAssignment(ctx context.Context, assignment workerwire.Assignment) {
	attemptCtx, cancelAttempt := context.WithDeadline(ctx, assignment.DeadlineAt)
	defer cancelAttempt()
	if attemptCtx.Err() != nil {
		return
	}
	handlerResult, handlerErr := invokeHandler(attemptCtx, worker.options.Handlers[assignment.Type], Task(assignment))
	if attemptCtx.Err() != nil {
		return
	}
	completionRequest := workerwire.Completion{
		WorkerID: worker.options.WorkerID, TaskID: assignment.TaskID,
		AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken,
	}
	if handlerErr != nil || len(handlerResult) > workerwire.MaxResultBytes || !json.Valid(handlerResult) {
		completionRequest.ErrorCode = workerwire.HandlerFailed
	} else {
		completionRequest.Result = handlerResult
	}

	completionStatus, err := worker.apiClient.postWithRetry(attemptCtx, workerwire.CompletePath, completionRequest, nil)
	if err == nil && (completionStatus == http.StatusUnprocessableEntity || completionStatus == http.StatusBadRequest) && completionRequest.ErrorCode == "" {
		completionRequest.Result = nil
		completionRequest.ErrorCode = workerwire.HandlerFailed
		completionStatus, err = worker.apiClient.postWithRetry(attemptCtx, workerwire.CompletePath, completionRequest, nil)
	}
	if err != nil || completionStatus != http.StatusNoContent {
		slog.WarnContext(attemptCtx, "worker completion unresolved", "worker_id", worker.options.WorkerID,
			"task_id", assignment.TaskID, "attempt_id", assignment.AttemptID,
			"status", completionStatus, "error", "completion was not accepted")
	}
}

func invokeHandler(ctx context.Context, handler Handler, task Task) (result json.RawMessage, err error) {
	defer func() {
		if recover() != nil {
			slog.WarnContext(ctx, "task handler panicked", "task_id", task.TaskID, "attempt_id", task.AttemptID)
			err = errors.New("task handler panicked")
		}
	}()
	return handler(ctx, task)
}
