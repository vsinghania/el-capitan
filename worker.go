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

const (
	claimWindow      = 15 * time.Second
	completionWindow = 15 * time.Second
)

// Worker subscribes to exact definition versions and runs handlers in a fixed pool.
type Worker struct {
	options    WorkerOptions
	references []DefinitionReference
	apiClient  workerAPIClient
	runStarted atomic.Bool
}

// NewWorker validates options and copies the handler registry without opening a
// connection. Configure handlers before constructing the worker.
func NewWorker(options WorkerOptions) (*Worker, error) {
	client, err := NewClient(ClientOptions{Endpoint: options.ServiceURL, APIKey: options.APIKey})
	if err != nil {
		return nil, err
	}
	validatedOptions, references, err := options.validate()
	if err != nil {
		return nil, err
	}
	return &Worker{
		options:    validatedOptions,
		references: references,
		apiClient:  workerAPIClient{baseURL: client.baseURL, apiKey: client.apiKey, httpClient: client.httpClient},
	}, nil
}

// Run registers and consumes until ctx is cancelled. It may be called once per
// Worker. Cancellation stops new claims and allows the configured drain period before
// cancelling remaining handler contexts. An authentication rejection stops
// claims and cancels handlers immediately, and Run returns ErrWorkerAuthentication.
// A handler that ignores cancellation may keep running, so consumers must make
// external effects safe to repeat.
func (worker *Worker) Run(ctx context.Context) error {
	if !worker.runStarted.CompareAndSwap(false, true) {
		return errors.New("worker has already been started")
	}
	tenantID, subscriptions, err := worker.register(ctx)
	if err != nil {
		if ctx.Err() != nil && !errors.Is(err, ErrWorkerAuthentication) {
			return nil
		}
		return err
	}

	claimCtx, stopClaims := context.WithCancelCause(ctx)
	defer stopClaims(nil)
	handlerLifecycleCtx, cancelHandlerLifecycle := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlerLifecycle()
	var authenticationRejected atomic.Bool
	stopForAuthenticationFailure := func() {
		// Authentication can also fail during the normal shutdown drain, after
		// the caller's cancellation has already ended the claim context.
		authenticationRejected.Store(true)
		stopClaims(ErrWorkerAuthentication)
		cancelHandlerLifecycle()
	}
	pendingDeliveries := make(chan workerDelivery)
	var handlerSlots sync.WaitGroup
	for range worker.options.Concurrency {
		handlerSlots.Go(func() { worker.runSlot(claimCtx, handlerLifecycleCtx, pendingDeliveries, stopForAuthenticationFailure) })
	}
	for claimCtx.Err() == nil {
		err := worker.consumeSubscriptions(claimCtx, tenantID, subscriptions, pendingDeliveries)
		if err != nil && claimCtx.Err() == nil {
			slog.WarnContext(claimCtx, "worker subscription interrupted", "worker_id", worker.options.WorkerID,
				"error", "AMQP subscription unavailable")
			pause(claimCtx, time.Second)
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
	if authenticationRejected.Load() {
		return ErrWorkerAuthentication
	}
	return nil
}

func (worker *Worker) register(ctx context.Context) (string, []workerwire.Subscription, error) {
	capabilities := make([]workerwire.DefinitionReference, 0, len(worker.references))
	for _, reference := range worker.references {
		capabilities = append(capabilities, workerwire.DefinitionReference{
			Scope: string(reference.Scope), Name: reference.Name, Version: reference.Version,
		})
	}
	result, err := worker.apiClient.registerWorker(ctx, workerwire.Registration{
		WorkerID: worker.options.WorkerID, Capabilities: capabilities,
	})
	if err != nil {
		return "", nil, err
	}
	if !identity.ValidDurableIdentifier(result.TenantID) || result.TenantID == "system" ||
		len(result.Subscriptions) != len(capabilities) {
		return "", nil, errors.New("invalid worker subscription response")
	}
	seen := make(map[string]struct{}, len(result.Subscriptions))
	for index, subscription := range result.Subscriptions {
		reference := fromWireReference(subscription.Definition)
		expected := worker.options.Handlers[reference].ExpectedContentHash
		if reference != worker.references[index] ||
			!identity.ValidDurableIdentifier(subscription.DefinitionVersionID) || len(subscription.DefinitionVersionID) > 100 ||
			subscription.Queue != workerwire.ReadyQueue(result.TenantID, subscription.DefinitionVersionID) ||
			!validContentHash(subscription.ContentHash) {
			return "", nil, errors.New("invalid worker subscription response")
		}
		if expected != "" && expected != subscription.ContentHash {
			return "", nil, errors.New("registered definition content does not match the worker handler")
		}
		if _, duplicate := seen[subscription.DefinitionVersionID]; duplicate {
			return "", nil, errors.New("duplicate worker subscription")
		}
		seen[subscription.DefinitionVersionID] = struct{}{}
	}
	return result.TenantID, result.Subscriptions, nil
}

func fromWireReference(reference workerwire.DefinitionReference) DefinitionReference {
	return DefinitionReference{Scope: DefinitionScope(reference.Scope), Name: reference.Name, Version: reference.Version}
}

func (worker *Worker) consumeSubscriptions(ctx context.Context, tenantID string, definitions []workerwire.Subscription, pendingDeliveries chan<- workerDelivery) error {
	connection, err := rabbitmq.Open(ctx, worker.options.BrokerURL)
	if err != nil {
		return err
	}
	defer connection.Close()

	subscriptions, err := openSubscriptions(ctx, connection, tenantID, definitions, worker.options.Concurrency)
	if err != nil {
		return err
	}
	sessionCtx, cancelSession := context.WithCancel(ctx)
	var subscriptionReaders sync.WaitGroup
	for subscription, deliveries := range subscriptions.deliveries {
		subscriptionReaders.Go(func() {
			subscriptions.forwardDeliveries(sessionCtx, tenantID, subscription, deliveries, pendingDeliveries)
			// Reconnect the whole set if any subscription ends.
			cancelSession()
		})
	}
	<-sessionCtx.Done()
	cancelSession()
	subscriptionReaders.Wait()
	if errors.Is(context.Cause(ctx), ErrWorkerAuthentication) {
		releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(ctx), worker.options.ShutdownDrain)
		defer cancelRelease()
		if err := subscriptions.returnPending(releaseCtx, connection); err != nil {
			slog.WarnContext(ctx, "worker delivery return interrupted", "worker_id", worker.options.WorkerID,
				"error", "AMQP subscription shutdown interrupted")
		}
	}
	return errors.New("broker subscriptions closed")
}

func (worker *Worker) runSlot(claimCtx, handlerLifecycleCtx context.Context, pendingDeliveries <-chan workerDelivery, stopForAuthenticationFailure func()) {
	for delivery := range pendingDeliveries {
		if claimCtx.Err() != nil {
			return
		}
		worker.handleDelivery(claimCtx, handlerLifecycleCtx, delivery, stopForAuthenticationFailure)
	}
}

func (worker *Worker) handleDelivery(claimCtx, handlerLifecycleCtx context.Context, delivery workerDelivery, stopForAuthenticationFailure func()) {
	notification, err := delivery.decodeNotification()
	if err != nil {
		slog.WarnContext(claimCtx, "worker delivery quarantined", "worker_id", worker.options.WorkerID,
			"error", "invalid dispatch notification")
		_ = delivery.reject(false)
		return
	}
	deliveryCtx, cancelClaim := context.WithTimeout(claimCtx, claimWindow)
	assignment, invalidClaim, err := worker.apiClient.claimDispatch(deliveryCtx, workerwire.Claim{
		WorkerID: worker.options.WorkerID, RequestID: identity.NewID(), DispatchID: notification.DispatchID,
		TaskID: notification.TaskID, DefinitionVersionID: notification.DefinitionVersionID,
	})
	cancelClaim()
	if errors.Is(err, ErrWorkerAuthentication) {
		// Keep the delivery unacknowledged for the subscription shutdown to return.
		stopForAuthenticationFailure()
		return
	}
	if err != nil {
		if claimCtx.Err() == nil {
			slog.WarnContext(claimCtx, "worker claim deferred", "worker_id", worker.options.WorkerID,
				"dispatch_id", notification.DispatchID, "error", err.Error())
			_ = delivery.reject(!invalidClaim)
		}
		return
	}
	// A failed acknowledgement can redeliver the notification. The committed
	// attempt still owns execution, and a different claim ID receives obsolete.
	if err := delivery.acknowledge(); err != nil {
		slog.WarnContext(claimCtx, "worker acknowledgement interrupted", "worker_id", worker.options.WorkerID,
			"dispatch_id", notification.DispatchID, "error", "AMQP acknowledgement failed")
	}
	if assignment != nil {
		assignment.definition = fromWireReference(delivery.subscription.Definition)
		worker.executeAssignment(handlerLifecycleCtx, *assignment, stopForAuthenticationFailure)
	}
}

func (worker *Worker) executeAssignment(ctx context.Context, assignment claimedAssignment, stopForAuthenticationFailure func()) {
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
		if err := worker.renewOwnership(attemptCtx, owner, assignment); errors.Is(err, ErrWorkerAuthentication) {
			stopForAuthenticationFailure()
		}
	}()
	defer func() {
		cancelAttempt()
		<-heartbeatDone
	}()

	// A slot keeps waiting for a handler after lease loss, so a handler that
	// ignores cancellation cannot cause overbooking. At final shutdown a slot
	// can leave the consumer goroutine, which has no SDK resources to release.
	type handlerOutcome struct {
		result HandlerResult
		err    error
	}
	checkpoints := newCheckpointManager(attemptCtx, worker.apiClient, owner, assignment.wire.CheckpointRevision, stopForAuthenticationFailure)
	defer checkpoints.closed.Store(true)
	handled := make(chan handlerOutcome, 1)
	go func() {
		if err := attemptCtx.Err(); err != nil {
			handled <- handlerOutcome{err: err}
			return
		}
		result, err := invokeHandler(attemptCtx, worker.options.Handlers[assignment.definition].Handler, assignment.task(checkpoints))
		checkpoints.closed.Store(true)
		handled <- handlerOutcome{result: result, err: err}
	}()

	select {
	case outcome := <-handled:
		revision, checkpointKnown, err := checkpoints.finish(attemptCtx)
		if err != nil || attemptCtx.Err() != nil {
			return
		}
		if outcome.result.Suspension != nil {
			if !checkpointKnown {
				return
			}
			invalid := len(outcome.result.Output) != 0 || outcome.err != nil
			err = worker.suspendAssignment(ctx, owner, revision, *outcome.result.Suspension, invalid)
		} else {
			if len(outcome.result.Output) != 0 && outcome.err != nil {
				outcome.err = nil
				outcome.result.Output = nil
			}
			err = worker.completeAssignment(ctx, attemptCtx, owner, outcome.result.Output, outcome.err)
		}
		if errors.Is(err, ErrWorkerAuthentication) {
			stopForAuthenticationFailure()
		}
	case <-ctx.Done():
	}
}

func (worker *Worker) renewOwnership(ctx context.Context, owner workerwire.Heartbeat, assignment claimedAssignment) error {
	window := assignment.window
	for ctx.Err() == nil {
		remaining := time.Until(window.leaseUntil)
		if remaining <= 0 {
			return nil
		}
		// An attempt with a short deadline or a slow claim response may have
		// less time left than the normal cadence.
		renewCtx, cancelRenewal := context.WithDeadline(ctx, window.leaseUntil)
		pause(renewCtx, max(time.Millisecond, min(assignment.heartbeatInterval, remaining/3)))
		renewed, err := worker.apiClient.renewLease(renewCtx, owner)
		now := time.Now()
		cancelRenewal()
		if err != nil || !now.Before(window.leaseUntil) || !now.Before(renewed.leaseUntil) {
			return err
		}
		window = window.afterRenewal(renewed)
	}
	return ctx.Err()
}

func (worker *Worker) completeAssignment(ctx, attemptCtx context.Context, owner workerwire.Heartbeat, result json.RawMessage, handlerErr error) error {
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
	// Execution cancellation must not interrupt replay of a potentially
	// committed response. The worker lifecycle still bounds reconciliation.
	if attemptCtx.Err() != nil {
		return nil
	}
	reconcileCtx, cancel := context.WithTimeout(ctx, completionWindow)
	defer cancel()
	status, err := worker.apiClient.postWithRetry(reconcileCtx, workerwire.CompletePath, completion, nil)
	if err == nil && status == http.StatusUnprocessableEntity && completion.ErrorCode == "" && attemptCtx.Err() == nil {
		// A definitive validation response means this result was not committed.
		completion.Result = nil
		completion.ErrorCode = workerwire.InvalidResult
		status, err = worker.apiClient.postWithRetry(reconcileCtx, workerwire.CompletePath, completion, nil)
	}
	if errors.Is(err, ErrWorkerAuthentication) {
		return err
	}
	if err != nil || status != http.StatusNoContent {
		slog.WarnContext(ctx, "worker completion unresolved", "worker_id", owner.WorkerID,
			"task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"status", status, "error", "completion was not accepted")
	}
	return nil
}

func validHandlerResult(result json.RawMessage) bool {
	if len(result) > workerwire.MaxResultBytes {
		return false
	}
	_, err := jsondocument.Decode(result)
	return err == nil
}

func invokeHandler(ctx context.Context, handler Handler, task Task) (result HandlerResult, err error) {
	defer func() {
		if recover() != nil {
			slog.WarnContext(ctx, "task handler panicked", "task_id", task.TaskID, "attempt_id", task.AttemptID)
			err = handlerPanic{}
		}
	}()
	return handler(ctx, task)
}

func (worker *Worker) suspendAssignment(ctx context.Context, owner workerwire.Heartbeat, revision int64, outcome Suspension, invalid bool) error {
	operation := suspensionOperation(owner, revision, outcome, invalid)
	// An accepted suspension ends the lease, so a heartbeat rejection must
	// not cancel reconciliation of the exact same operation.
	reconcileCtx, cancel := context.WithTimeout(ctx, completionWindow)
	defer cancel()
	status, err := worker.apiClient.postWithRetry(reconcileCtx, workerwire.SuspendPath, operation, decodeSuspensionOutcome)
	if errors.Is(err, ErrWorkerAuthentication) {
		return err
	}
	if err != nil || status != http.StatusOK {
		slog.WarnContext(ctx, "worker suspension unresolved", "worker_id", owner.WorkerID, "task_id", owner.TaskID,
			"attempt_id", owner.AttemptID, "status", status, "error", "suspension outcome was not acknowledged")
	}
	return nil
}
