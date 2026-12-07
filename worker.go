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

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

const claimWindow = 15 * time.Second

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
// Worker. Cancellation stops new claims and allows the configured drain period before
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
	drainTimer := time.NewTimer(worker.options.ShutdownDrain)
	defer drainTimer.Stop()
	select {
	case <-handlersDrained:
	case <-drainTimer.C:
		cancelHandlerLifecycle()
		<-handlersDrained
	}
	return nil
}

func (worker *Worker) consumeSubscriptions(ctx context.Context, pendingDeliveries chan<- workerDelivery) error {
	connection, err := rabbitmq.Open(ctx, worker.options.BrokerURL)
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
	deliveryCtx, cancelClaim := context.WithTimeout(claimCtx, claimWindow)
	assignment, invalidClaim, err := worker.apiClient.claimDispatch(deliveryCtx, workerwire.Claim{
		WorkerID: worker.options.WorkerID, RequestID: identity.NewID(), DispatchID: notification.DispatchID,
		TaskID: notification.TaskID, Type: notification.Type,
	})
	cancelClaim()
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

func (worker *Worker) executeAssignment(ctx context.Context, assignment claimedAssignment) {
	attemptCtx, cancelAttempt := context.WithDeadline(ctx, assignment.window.deadline)
	if attemptCtx.Err() != nil || !time.Now().Before(assignment.window.leaseUntil) {
		cancelAttempt()
		return
	}
	owner := workerwire.Heartbeat{
		WorkerID: worker.options.WorkerID, TaskID: assignment.wire.TaskID,
		AttemptID: assignment.wire.AttemptID, FencingToken: assignment.wire.FencingToken,
	}
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		defer cancelAttempt()
		worker.renewOwnership(attemptCtx, owner, assignment)
	}()
	defer func() {
		cancelAttempt()
		<-heartbeatDone
	}()

	// A slot keeps waiting for a handler after lease loss, so a handler that
	// ignores cancellation cannot cause overbooking. At final shutdown a slot
	// can leave the consumer goroutine, which has no SDK resources to release.
	type handlerOutcome struct {
		result json.RawMessage
		err    error
	}
	handled := make(chan handlerOutcome, 1)
	go func() {
		if err := attemptCtx.Err(); err != nil {
			handled <- handlerOutcome{err: err}
			return
		}
		result, err := invokeHandler(attemptCtx, worker.options.Handlers[assignment.wire.Type], assignment.task())
		handled <- handlerOutcome{result: result, err: err}
	}()

	select {
	case outcome := <-handled:
		if attemptCtx.Err() == nil {
			worker.completeAssignment(attemptCtx, owner, outcome.result, outcome.err)
		}
	case <-ctx.Done():
	}
}

func (worker *Worker) renewOwnership(ctx context.Context, owner workerwire.Heartbeat, assignment claimedAssignment) {
	window := assignment.window
	for ctx.Err() == nil {
		remaining := time.Until(window.leaseUntil)
		if remaining <= 0 {
			return
		}
		// An attempt with a short deadline or a slow claim response may have
		// less time left than the normal cadence.
		renewCtx, cancelRenewal := context.WithDeadline(ctx, window.leaseUntil)
		pause(renewCtx, max(time.Millisecond, min(assignment.heartbeatInterval, remaining/3)))
		renewed, err := worker.apiClient.renewLease(renewCtx, owner)
		now := time.Now()
		cancelRenewal()
		if err != nil || !now.Before(window.leaseUntil) || !now.Before(renewed.leaseUntil) {
			return
		}
		window = window.afterRenewal(renewed)
	}
}

func (worker *Worker) completeAssignment(ctx context.Context, owner workerwire.Heartbeat, result json.RawMessage, handlerErr error) {
	completion := workerwire.Completion{
		WorkerID: owner.WorkerID, TaskID: owner.TaskID, AttemptID: owner.AttemptID, FencingToken: owner.FencingToken,
	}
	switch {
	case handlerErr != nil:
		completion.ErrorCode = handlerFailureCode(handlerErr)
	case !validHandlerResult(result):
		completion.ErrorCode = workerwire.InvalidResult
	default:
		completion.Result = result
	}
	status, err := worker.apiClient.postWithRetry(ctx, workerwire.CompletePath, completion, nil)
	if err == nil && (status == http.StatusUnprocessableEntity || status == http.StatusBadRequest) && completion.ErrorCode == "" {
		// A definitive validation response means this result was not committed.
		completion.Result = nil
		completion.ErrorCode = workerwire.InvalidResult
		status, err = worker.apiClient.postWithRetry(ctx, workerwire.CompletePath, completion, nil)
	}
	if err != nil || status != http.StatusNoContent {
		slog.WarnContext(ctx, "worker completion unresolved", "worker_id", owner.WorkerID,
			"task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"status", status, "error", "completion was not accepted")
	}
}

func validHandlerResult(result json.RawMessage) bool {
	if len(result) > workerwire.MaxResultBytes {
		return false
	}
	_, err := jsondocument.Decode(result)
	return err == nil
}

func invokeHandler(ctx context.Context, handler Handler, task Task) (result json.RawMessage, err error) {
	defer func() {
		if recover() != nil {
			slog.WarnContext(ctx, "task handler panicked", "task_id", task.TaskID, "attempt_id", task.AttemptID)
			err = handlerPanic{}
		}
	}()
	return handler(ctx, task)
}
