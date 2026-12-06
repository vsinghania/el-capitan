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

const workerDrain = 5 * time.Second

// Worker subscribes to registered task types and runs handlers in a fixed pool.
type Worker struct {
	options WorkerOptions
	types   []string
	client  workerClient
	started atomic.Bool
}

// NewWorker validates options and copies the handler registry without opening a
// connection. Configure handlers before constructing the worker.
func NewWorker(options WorkerOptions) (*Worker, error) {
	options, types, err := options.validate()
	if err != nil {
		return nil, err
	}
	return &Worker{options: options, types: types, client: newWorkerClient(options.ServiceURL)}, nil
}

// Run registers and consumes until ctx is cancelled. It may be called once per
// Worker. Cancellation stops new claims and allows up to five seconds before
// cancelling the remaining handler contexts. A handler that ignores cancellation
// may keep running, so consumers must make external effects safe to repeat.
func (worker *Worker) Run(ctx context.Context) error {
	if !worker.started.CompareAndSwap(false, true) {
		return errors.New("worker has already been started")
	}
	err := worker.client.register(ctx, workerwire.Registration{WorkerID: worker.options.WorkerID, Types: worker.types})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	handlersCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()
	pending := make(chan workerDelivery)
	var slots sync.WaitGroup
	for range worker.options.Concurrency {
		slots.Go(func() { worker.runSlot(ctx, handlersCtx, pending) })
	}
	for ctx.Err() == nil {
		err := worker.consume(ctx, pending)
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "worker subscription interrupted", "worker_id", worker.options.WorkerID,
				"error", "AMQP subscription unavailable")
			pause(ctx, time.Second)
		}
	}
	close(pending)
	drained := make(chan struct{})
	go func() {
		slots.Wait()
		close(drained)
	}()
	timer := time.NewTimer(workerDrain)
	defer timer.Stop()
	select {
	case <-drained:
	case <-timer.C:
	}
	return nil
}

func (worker *Worker) consume(ctx context.Context, pending chan<- workerDelivery) error {
	connection, err := amqptransport.Open(ctx, worker.options.BrokerURL)
	if err != nil {
		return err
	}
	defer connection.Close()
	stopOnCancel := context.AfterFunc(ctx, connection.Close)
	defer stopOnCancel()

	subscriptions, err := openSubscriptions(ctx, connection, worker.types, worker.options.Concurrency)
	if err != nil {
		return err
	}
	session, cancel := context.WithCancel(ctx)
	var pumps sync.WaitGroup
	for taskType, messages := range subscriptions {
		pumps.Go(func() {
			forwardDeliveries(session, taskType, messages, pending)
			// Reconnect the whole set if any subscription ends.
			cancel()
		})
	}
	<-session.Done()
	cancel()
	pumps.Wait()
	return errors.New("broker subscriptions closed")
}

func (worker *Worker) runSlot(claimCtx, handlersCtx context.Context, pending <-chan workerDelivery) {
	for message := range pending {
		if claimCtx.Err() != nil {
			return
		}
		worker.handleDelivery(claimCtx, handlersCtx, message)
	}
}

func (worker *Worker) handleDelivery(claimCtx, handlersCtx context.Context, message workerDelivery) {
	notification, err := message.notification()
	if err != nil {
		slog.WarnContext(claimCtx, "worker delivery quarantined", "worker_id", worker.options.WorkerID,
			"error", "invalid dispatch notification")
		_ = message.delivery.Reject(false)
		return
	}
	assignment, invalid, err := worker.client.claim(claimCtx, workerwire.Claim{
		WorkerID: worker.options.WorkerID, RequestID: identity.NewID(), DispatchID: notification.DispatchID,
		TaskID: notification.TaskID, Type: notification.Type,
	})
	if err != nil {
		if claimCtx.Err() == nil {
			slog.WarnContext(claimCtx, "worker claim deferred", "worker_id", worker.options.WorkerID,
				"dispatch_id", notification.DispatchID, "error", err.Error())
			_ = message.delivery.Reject(!invalid)
		}
		return
	}
	// A failed acknowledgement can redeliver the notification. The committed
	// attempt still owns execution, and a different claim ID receives obsolete.
	if err := message.delivery.Ack(false); err != nil {
		slog.WarnContext(claimCtx, "worker acknowledgement interrupted", "worker_id", worker.options.WorkerID,
			"dispatch_id", notification.DispatchID, "error", "AMQP acknowledgement failed")
	}
	if assignment != nil {
		worker.execute(handlersCtx, *assignment)
	}
}

func (worker *Worker) execute(ctx context.Context, assignment workerwire.Assignment) {
	ctx, cancel := context.WithDeadline(ctx, assignment.DeadlineAt)
	defer cancel()
	if ctx.Err() != nil {
		return
	}
	result, err := invokeHandler(ctx, worker.options.Handlers[assignment.Type], Task(assignment))
	if ctx.Err() != nil {
		return
	}
	report := workerwire.Completion{
		WorkerID: worker.options.WorkerID, TaskID: assignment.TaskID,
		AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken,
	}
	if err != nil || len(result) > workerwire.MaxPayload || !json.Valid(result) {
		report.ErrorCode = workerwire.HandlerFailed
	} else {
		report.Result = result
	}

	status, err := worker.client.post(ctx, workerwire.CompletePath, report, nil)
	if err == nil && (status == http.StatusUnprocessableEntity || status == http.StatusBadRequest) && report.ErrorCode == "" {
		report.Result = nil
		report.ErrorCode = workerwire.HandlerFailed
		status, err = worker.client.post(ctx, workerwire.CompletePath, report, nil)
	}
	if err != nil || status != http.StatusNoContent {
		slog.WarnContext(ctx, "worker completion unresolved", "worker_id", worker.options.WorkerID,
			"task_id", assignment.TaskID, "attempt_id", assignment.AttemptID,
			"status", status, "error", "completion was not accepted")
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
