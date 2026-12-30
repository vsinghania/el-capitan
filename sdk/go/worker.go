package elcapitan

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vsinghania/el-capitan/sdk/go/internal/identity"
	"github.com/vsinghania/el-capitan/sdk/go/internal/jsondocument"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
	"github.com/vsinghania/el-capitan/sdk/go/internal/rabbitmq"
)

const (
	claimWindow      = 15 * time.Second
	completionWindow = 15 * time.Second
)

// Worker subscribes to exact definition versions and runs handlers in a fixed
// pool of execution slots per subscription.
type Worker struct {
	options    WorkerOptions
	registry   handlerRegistry
	apiClient  workerAPIClient
	dialBroker func(ctx context.Context, network, address string) (net.Conn, error)
	runStarted atomic.Bool
}

// NewWorker validates options and reads each handler's metadata without opening a
// connection. It keeps the handler instances that it receives.
func NewWorker(options WorkerOptions) (*Worker, error) {
	transport, err := newEngineHTTP(engineConnection{
		endpoint:           options.ServiceURL,
		apiKey:             options.APIKey,
		insecureHTTPOrigin: options.InsecureHTTPOrigin,
	})
	if err != nil {
		return nil, err
	}
	validatedOptions, registry, err := options.validate()
	if err != nil {
		return nil, err
	}
	return &Worker{
		options:    validatedOptions,
		registry:   registry,
		apiClient:  workerAPIClient{engineHTTP: transport},
		dialBroker: (&net.Dialer{}).DialContext,
	}, nil
}

// Run registers and consumes until ctx is cancelled. It may be called once per
// Worker. Cancellation stops new claims, returns unclaimed notifications and
// allows the configured drain period before cancelling remaining handler contexts.
// An authentication rejection stops claims and cancels handlers immediately, and
// Run returns ErrWorkerAuthentication.
// A handler that ignores cancellation may keep running, so consumers must make
// external effects safe to repeat.
func (worker *Worker) Run(ctx context.Context) error {
	if !worker.runStarted.CompareAndSwap(false, true) {
		return errors.New("worker has already been started")
	}
	tenantID, subscriptions, err := worker.registerCapabilities(ctx)
	if err != nil {
		if ctx.Err() != nil && !errors.Is(err, ErrWorkerAuthentication) {
			return nil
		}
		return err
	}

	intakeCtx, cancelIntake := context.WithCancelCause(ctx)
	defer cancelIntake(nil)
	executionCtx, cancelExecution := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelExecution()
	var authenticationRejected atomic.Bool
	worker.apiClient.onAuthenticationRejected = func() {
		// Authentication can also fail during the normal shutdown drain, after
		// the caller's cancellation has already ended the claim context.
		authenticationRejected.Store(true)
		cancelIntake(ErrWorkerAuthentication)
		cancelExecution()
	}
	pools := startExecutionPools(subscriptions, worker.options.ConcurrencyPerSubscription, func(delivery workerDelivery) {
		worker.processDelivery(intakeCtx, executionCtx, delivery)
	})
	drained := make(chan struct{})
	var drainLimit sync.WaitGroup
	drainLimit.Go(func() {
		cancelExecutionAfterDrain(intakeCtx, worker.options.ShutdownDrain, drained, cancelExecution)
	})

	// The last session stays open until its claimed deliveries are settled.
	worker.consumeWithReconnect(intakeCtx, tenantID, subscriptions, pools)
	pools.stop()
	close(drained)
	drainLimit.Wait()
	if authenticationRejected.Load() {
		return ErrWorkerAuthentication
	}
	return nil
}

// cancelExecutionAfterDrain starts the drain period when intake stops, while
// the broker session is still open for settlement.
func cancelExecutionAfterDrain(intakeCtx context.Context, shutdownDrain time.Duration, drained <-chan struct{}, cancelExecution context.CancelFunc) {
	<-intakeCtx.Done()
	drainTimer := time.NewTimer(shutdownDrain)
	defer drainTimer.Stop()
	select {
	case <-drained:
	case <-drainTimer.C:
		cancelExecution()
	}
}

func (worker *Worker) consumeWithReconnect(intakeCtx context.Context, tenantID string, subscriptions []protocol.Subscription, pools *executionPools) {
	for intakeCtx.Err() == nil {
		err := worker.consumeSubscriptions(intakeCtx, tenantID, subscriptions, pools)
		if err != nil && intakeCtx.Err() == nil {
			slog.WarnContext(intakeCtx, "worker subscription interrupted", "worker_id", worker.options.WorkerID,
				"error", "AMQP subscription unavailable")
			pause(intakeCtx, time.Second)
		}
	}
}

// consumeSubscriptions runs one broker session. Losing the session returns at
// once and leaves claimed assignments running. Stopping intake keeps the session
// open until those assignments have been settled on it.
func (worker *Worker) consumeSubscriptions(intakeCtx context.Context, tenantID string, definitions []protocol.Subscription, pools *executionPools) error {
	connection, err := rabbitmq.Open(intakeCtx, worker.options.BrokerURL, worker.dialBroker)
	if err != nil {
		return err
	}
	defer connection.Close()

	session, err := openBrokerSession(intakeCtx, connection, tenantID, definitions, worker.options.ConcurrencyPerSubscription)
	if err != nil {
		return err
	}
	var subscriptionReaders sync.WaitGroup
	for subscription, deliveries := range session.deliveries {
		subscriptionReaders.Go(func() {
			session.forwardDeliveries(intakeCtx, tenantID, subscription, deliveries, pools.pendingFor(subscription))
		})
	}

	select {
	case <-intakeCtx.Done():
	case <-session.channelClosed:
	case <-session.consumerCancelled:
	}
	if intakeCtx.Err() == nil {
		// Reconnect the whole set if any subscription ends.
		connection.Close()
		close(session.intakeEnded)
		subscriptionReaders.Wait()
		return errors.New("broker subscriptions closed")
	}

	// An ACK or Nack is a socket write without a deadline, so a stalled broker can
	// block one after its consumer was cancelled. Closing the socket fails the
	// write, and lease recovery then owns any attempt that is still open.
	settlementLimit := time.AfterFunc(worker.options.ShutdownDrain+settlementTimeout, connection.Close)
	defer settlementLimit.Stop()
	if err := session.cancelConsumers(min(consumerCancelTimeout, worker.options.ShutdownDrain)); err != nil {
		slog.WarnContext(intakeCtx, "worker delivery return interrupted", "worker_id", worker.options.WorkerID,
			"error", "AMQP subscription shutdown interrupted")
		connection.Close()
	}
	close(session.intakeEnded)
	subscriptionReaders.Wait()
	// The drain period ends execution and settlementLimit ends blocked settlement.
	session.inFlight.Wait()
	session.close()
	return nil
}

func (worker *Worker) registerCapabilities(ctx context.Context) (string, []protocol.Subscription, error) {
	capabilities := make([]protocol.DefinitionReference, 0, len(worker.registry.references))
	for _, reference := range worker.registry.references {
		capabilities = append(capabilities, protocol.DefinitionReference{
			Scope:   string(reference.Scope),
			Name:    reference.Name,
			Version: reference.Version,
		})
	}
	result, err := worker.apiClient.registerWorker(ctx, protocol.Registration{
		WorkerID: worker.options.WorkerID, Capabilities: capabilities,
	})
	if err != nil {
		return "", nil, err
	}
	if err := worker.validateRegistration(result); err != nil {
		return "", nil, err
	}
	return result.TenantID, result.Subscriptions, nil
}

// validateRegistration requires one distinct subscription per configured handler,
// which also keeps the registered capacity within the validated slot limit.
func (worker *Worker) validateRegistration(result protocol.RegistrationResult) error {
	if !identity.ValidDurableIdentifier(result.TenantID) || result.TenantID == "system" ||
		len(result.Subscriptions) != len(worker.registry.references) {
		return errors.New("invalid worker subscription response")
	}
	seen := make(map[string]struct{}, len(result.Subscriptions))
	for index, subscription := range result.Subscriptions {
		if !validRegisteredSubscription(result.TenantID, worker.registry.references[index], subscription) {
			return errors.New("invalid worker subscription response")
		}
		expected := worker.registry.handlers[worker.registry.references[index]].expectedContentHash
		if expected != "" && expected != subscription.ContentHash {
			return errors.New("registered definition content does not match the worker handler")
		}
		if _, duplicate := seen[subscription.DefinitionVersionID]; duplicate {
			return errors.New("duplicate worker subscription")
		}
		seen[subscription.DefinitionVersionID] = struct{}{}
	}
	return nil
}

func validRegisteredSubscription(tenantID string, expectedReference DefinitionReference, subscription protocol.Subscription) bool {
	return definitionFromWorker(subscription.Definition) == expectedReference &&
		identity.ValidDurableIdentifier(subscription.DefinitionVersionID) &&
		len(subscription.DefinitionVersionID) <= 100 &&
		subscription.Queue == protocol.ReadyQueue(tenantID, subscription.DefinitionVersionID) &&
		validContentHash(subscription.ContentHash)
}

func definitionFromWorker(reference protocol.DefinitionReference) DefinitionReference {
	return DefinitionReference{Scope: DefinitionScope(reference.Scope), Name: reference.Name, Version: reference.Version}
}

// processDelivery owns one execution slot from claim through settlement.
func (worker *Worker) processDelivery(intakeCtx, executionCtx context.Context, delivery workerDelivery) {
	if intakeCtx.Err() != nil || delivery.session.hasEndedIntake() {
		delivery.returnUnclaimed()
		return
	}
	worker.handleDelivery(intakeCtx, executionCtx, delivery)
}

func (worker *Worker) handleDelivery(intakeCtx, executionCtx context.Context, delivery workerDelivery) {
	notification, err := delivery.decodeNotification()
	if err != nil {
		slog.WarnContext(intakeCtx, "worker delivery quarantined", "worker_id", worker.options.WorkerID,
			"error", "invalid dispatch notification")
		_ = delivery.reject(false)
		return
	}
	assignment, invalidClaim, err := worker.claimNotification(intakeCtx, notification)
	if errors.Is(err, ErrWorkerAuthentication) || (err != nil && intakeCtx.Err() != nil) {
		// Shutdown interrupted the claim. If it was committed anyway, the engine
		// recovers that attempt and answers the redelivery as obsolete.
		delivery.returnUnclaimed()
		return
	}
	if err != nil {
		slog.WarnContext(intakeCtx, "worker claim deferred", "worker_id", worker.options.WorkerID,
			"dispatch_id", notification.DispatchID, "error", err.Error())
		_ = delivery.reject(!invalidClaim)
		return
	}
	if assignment != nil {
		assignment.definition = definitionFromWorker(delivery.subscription.Definition)
		worker.executeAssignment(executionCtx, *assignment)
	}
	// The unacknowledged notification held this slot's delivery credit during
	// execution. The committed claim owns the attempt whatever its outcome, so
	// retries come from the engine and never from broker redelivery.
	if err := delivery.acknowledge(); err != nil {
		slog.WarnContext(intakeCtx, "worker acknowledgement interrupted", "worker_id", worker.options.WorkerID,
			"dispatch_id", notification.DispatchID, "error", "AMQP acknowledgement failed")
	}
}

func (worker *Worker) claimNotification(intakeCtx context.Context, notification protocol.Notification) (*claimedAssignment, bool, error) {
	claimCtx, cancelClaim := context.WithTimeout(intakeCtx, claimWindow)
	defer cancelClaim()
	return worker.apiClient.claimDispatch(claimCtx, protocol.Claim{
		WorkerID:            worker.options.WorkerID,
		RequestID:           identity.NewID(),
		DispatchID:          notification.DispatchID,
		TaskID:              notification.TaskID,
		DefinitionVersionID: notification.DefinitionVersionID,
	})
}

func (worker *Worker) executeAssignment(executionCtx context.Context, assignment claimedAssignment) {
	attemptCtx, cancelAttempt := context.WithDeadline(executionCtx, assignment.window.deadline)
	if attemptCtx.Err() != nil || !time.Now().Before(assignment.window.leaseUntil) {
		cancelAttempt()
		return
	}
	owner := protocol.Heartbeat{
		WorkerID:     worker.options.WorkerID,
		TaskID:       assignment.wire.TaskID,
		AttemptID:    assignment.wire.AttemptID,
		FencingToken: assignment.wire.FencingToken,
	}
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		defer cancelAttempt()
		renewOwnership(attemptCtx, worker.apiClient, owner, assignment)
	}()
	defer func() {
		cancelAttempt()
		<-heartbeatDone
	}()

	// A slot keeps waiting for a handler after lease loss, so a handler that
	// ignores cancellation cannot cause overbooking. At final shutdown a slot
	// can leave the consumer goroutine, which has no SDK resources to release.
	checkpoints := newCheckpointManager(attemptCtx, worker.apiClient, owner, assignment.wire.CheckpointRevision)
	defer checkpoints.closed.Store(true)
	handled := make(chan handlerOutcome, 1)
	go worker.runAssignmentHandler(attemptCtx, assignment, checkpoints, handled)

	select {
	case outcome := <-handled:
		worker.reportHandlerOutcome(executionCtx, attemptCtx, owner, checkpoints, outcome)
	case <-executionCtx.Done():
	}
}

type handlerOutcome struct {
	result HandlerResult
	err    error
}

func (worker *Worker) runAssignmentHandler(attemptCtx context.Context, assignment claimedAssignment, checkpoints *checkpointManager, handled chan<- handlerOutcome) {
	if err := attemptCtx.Err(); err != nil {
		handled <- handlerOutcome{err: err}
		return
	}
	result, err := invokeHandler(attemptCtx, worker.registry.handlers[assignment.definition].handler, assignment.task(checkpoints))
	checkpoints.closed.Store(true)
	handled <- handlerOutcome{result: result, err: err}
}

func (worker *Worker) reportHandlerOutcome(executionCtx, attemptCtx context.Context, owner protocol.Heartbeat, checkpoints *checkpointManager, outcome handlerOutcome) {
	revision, checkpointKnown, err := checkpoints.finish(attemptCtx)
	if err != nil || attemptCtx.Err() != nil {
		return
	}
	if outcome.result.Suspension != nil {
		if !checkpointKnown {
			return
		}
		invalid := len(outcome.result.Output) != 0 || outcome.err != nil
		worker.suspendAssignment(executionCtx, owner, revision, *outcome.result.Suspension, invalid)
		return
	}
	if len(outcome.result.Output) != 0 && outcome.err != nil {
		outcome.err = nil
		outcome.result.Output = nil
	}
	worker.completeAssignment(executionCtx, attemptCtx, owner, outcome.result.Output, outcome.err)
}

func (worker *Worker) completeAssignment(executionCtx, attemptCtx context.Context, owner protocol.Heartbeat, result json.RawMessage, handlerErr error) {
	completion := completionForHandlerOutcome(owner, result, handlerErr)
	// Attempt cancellation must not interrupt replay of a potentially
	// committed response. The worker lifecycle still bounds reconciliation.
	if attemptCtx.Err() != nil {
		return
	}
	reconcileCtx, cancelReconcile := context.WithTimeout(executionCtx, completionWindow)
	defer cancelReconcile()
	status, err := worker.apiClient.postWithRetry(reconcileCtx, protocol.CompletePath, completion, nil)
	if err == nil && status == http.StatusUnprocessableEntity && completion.ErrorCode == "" && attemptCtx.Err() == nil {
		// A definitive validation response means this result was not committed.
		completion.Result = nil
		completion.ErrorCode = protocol.InvalidResult
		status, err = worker.apiClient.postWithRetry(reconcileCtx, protocol.CompletePath, completion, nil)
	}
	if errors.Is(err, ErrWorkerAuthentication) {
		return
	}
	if err != nil || status != http.StatusNoContent {
		slog.WarnContext(executionCtx, "worker completion unresolved", "worker_id", owner.WorkerID,
			"task_id", owner.TaskID, "attempt_id", owner.AttemptID,
			"status", status, "error", "completion was not accepted")
	}
}

func completionForHandlerOutcome(owner protocol.Heartbeat, result json.RawMessage, handlerErr error) protocol.Completion {
	completion := protocol.Completion{
		WorkerID:     owner.WorkerID,
		TaskID:       owner.TaskID,
		AttemptID:    owner.AttemptID,
		FencingToken: owner.FencingToken,
	}
	switch {
	case handlerErr != nil:
		completion.ErrorCode = handlerFailureCode(handlerErr)
	case !validHandlerResult(result):
		completion.ErrorCode = protocol.InvalidResult
	default:
		completion.Result = result
	}
	return completion
}

func validHandlerResult(result json.RawMessage) bool {
	if len(result) > protocol.MaxResultBytes {
		return false
	}
	_, err := jsondocument.Decode(result)
	return err == nil
}

func invokeHandler(ctx context.Context, handler TaskHandler, task Task) (result HandlerResult, err error) {
	defer func() {
		if recover() != nil {
			slog.WarnContext(ctx, "task handler panicked", "task_id", task.TaskID, "attempt_id", task.AttemptID)
			err = handlerPanic{}
		}
	}()
	return handler.Execute(ctx, task)
}

func (worker *Worker) suspendAssignment(executionCtx context.Context, owner protocol.Heartbeat, revision int64, outcome Suspension, invalid bool) {
	operation := suspensionOperation(owner, revision, outcome, invalid)
	// An accepted suspension ends the lease, so a heartbeat rejection must
	// not cancel reconciliation of the exact same operation.
	reconcileCtx, cancelReconcile := context.WithTimeout(executionCtx, completionWindow)
	defer cancelReconcile()
	status, err := worker.apiClient.postWithRetry(reconcileCtx, protocol.SuspendPath, operation, decodeSuspensionOutcome)
	if errors.Is(err, ErrWorkerAuthentication) {
		return
	}
	if err != nil || status != http.StatusOK {
		slog.WarnContext(executionCtx, "worker suspension unresolved", "worker_id", owner.WorkerID, "task_id", owner.TaskID,
			"attempt_id", owner.AttemptID, "status", status, "error", "suspension outcome was not acknowledged")
	}
}
