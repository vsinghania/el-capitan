import { OperationId } from '../common/operation_id.js';
import { ConfigurationError, WorkflowSdkError } from '../common/errors.js';
import { AssignmentExecutor } from './assignment_executor.js';
import type { BrokerInterface, BrokerSession, WorkerDelivery, WorkerSubscription } from './broker/broker_interface.js';
import { RabbitBroker } from './broker/rabbit_broker.js';
import { ExecutionPool } from './execution_pool.js';
import { SubscriptionPools } from './subscription_pools.js';
import type { WorkerOptions } from './types/worker.types.js';
import { WorkerApiClient } from './worker_api_client.js';
import type { Assignment, ClaimRequest, WorkerApiInterface, WorkerReply } from './worker_api_interface.js';
import { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import { WorkerConfig } from './worker_config.js';
import type { WorkerSettings } from './worker_config.js';
import { WorkerDiagnostics } from './worker_diagnostics.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';
import { WorkerNotification } from './worker_notification.js';
import { WorkerRegistry } from './worker_registry.js';
import type { TaskDispatch } from './worker_notification.js';

const BROKER_RECONNECT_DELAY_MS = 1000;
const CLAIM_TIMEOUT_MS = 15_000;
const CONSUMER_CANCEL_TIMEOUT_MS = 5000;
const SESSION_CLOSE_TIMEOUT_MS = 1000;

interface RegisteredWorker {
  readonly tenant_id: string;
  readonly subscriptions: readonly WorkerSubscription[];
}

interface DeliveryContext {
  readonly tenant_id: string;
  readonly intake_signal: AbortSignal;
  readonly executor: AssignmentExecutor;
}

class WorkerRun {
  private readonly intake_controller = new AbortController();
  private readonly execution_controller = new AbortController();
  private terminal: WorkflowSdkError | undefined;
  private drain_timer: ReturnType<typeof setTimeout> | undefined;
  readonly intake_signal: AbortSignal;
  readonly execution_signal = this.execution_controller.signal;

  constructor(
    shutdown_signal: AbortSignal,
    private readonly shutdown_drain_ms: number,
    private readonly diagnostics: WorkerDiagnostics
  ) {
    this.intake_signal = AbortSignal.any([shutdown_signal, this.intake_controller.signal]);
    if (this.intake_signal.aborted) {
      this.beginDrain();
    } else {
      this.intake_signal.addEventListener('abort', () => this.beginDrain(), { once: true });
    }
  }

  fail(cause: unknown): void {
    if (cause instanceof WorkerAuthenticationError) {
      if (!(this.terminal instanceof WorkerAuthenticationError)) {
        this.diagnostics.warn('worker authentication rejected', 'the engine rejected the worker API key');
      }
      this.terminal = cause;
    } else {
      this.terminal ??= new WorkflowSdkError('The worker assignment lifecycle failed');
    }
    this.intake_controller.abort();
    this.execution_controller.abort();
  }

  async finish(pools: SubscriptionPools): Promise<void> {
    this.intake_controller.abort();
    try {
      await pools.drain();
    } finally {
      clearTimeout(this.drain_timer);
      this.execution_controller.abort();
    }
  }

  /** The drain period starts with intake shutdown, while the broker session can still settle work. */
  private beginDrain(): void {
    this.diagnostics.event('worker intake stopped');
    this.drain_timer = setTimeout(() => this.execution_controller.abort(), this.shutdown_drain_ms);
  }

  requireSuccessfulRun(): void {
    if (this.terminal !== undefined) {
      throw this.terminal;
    }
  }
}

/** One tenant's exact capabilities and worker lifecycle. A worker runs once. */
export class WorkflowWorker {
  #started = false;

  private constructor(
    private readonly settings: WorkerSettings,
    private readonly registry: WorkerRegistry,
    private readonly api: WorkerApiInterface,
    private readonly broker: BrokerInterface,
    private readonly clock: Clock,
    private readonly diagnostics: WorkerDiagnostics
  ) {}

  static create(options: WorkerOptions): WorkflowWorker {
    const settings = WorkerConfig.fromOptions(options);
    const clock = new Clock();
    const { endpoint, api_key, broker_url } = options;
    const registry = WorkerRegistry.create(settings.worker_id, options.handlers);
    WorkerConfig.validateExecutionSlots(settings, registry.capabilities().length);
    const api = WorkerApiClient.create(endpoint, api_key, clock);
    const broker = RabbitBroker.create(broker_url);
    const diagnostics = new WorkerDiagnostics(settings.worker_id, options.logger);
    return new WorkflowWorker(settings, registry, api, broker, clock, diagnostics);
  }

  /** Stop intake on cancellation and drain already claimed assignments. */
  async run(shutdown_signal: AbortSignal = new AbortController().signal): Promise<void> {
    this.beginRun(shutdown_signal);
    if (shutdown_signal.aborted) {
      return;
    }

    this.diagnostics.event('worker started');
    const registration = await this.registerWorkerCapabilities(shutdown_signal);
    if (registration === undefined) {
      return;
    }
    this.diagnostics.event('worker registered');

    const run = new WorkerRun(shutdown_signal, this.settings.shutdown_drain_ms, this.diagnostics);
    const pools = this.createSubscriptionPools(registration, run);
    try {
      await this.consumeTaskNotifications(registration, run.intake_signal, pools);
    } finally {
      await run.finish(pools);
    }
    run.requireSuccessfulRun();
    this.diagnostics.event('worker stopped');
  }

  private beginRun(shutdown_signal: AbortSignal): void {
    if (!(shutdown_signal instanceof AbortSignal)) {
      throw new ConfigurationError('A worker shutdown signal must be an AbortSignal');
    }
    if (this.#started) {
      throw new WorkflowSdkError('The worker has already started');
    }
    this.#started = true;
  }

  private createSubscriptionPools(registration: RegisteredWorker, run: WorkerRun): SubscriptionPools {
    const fail = (error: unknown) => run.fail(error);
    const executor = new AssignmentExecutor(
      this.api,
      this.clock,
      this.diagnostics,
      {
        execution_signal: run.execution_signal,
        on_authentication: fail
      }
    );
    const context = { tenant_id: registration.tenant_id, intake_signal: run.intake_signal, executor };
    return SubscriptionPools.create(
      registration.subscriptions,
      () => new ExecutionPool(
        this.settings.concurrency_per_subscription,
        run.intake_signal,
        delivery => this.processTaskDelivery(delivery, context),
        fail
      )
    );
  }

  private async registerWorkerCapabilities(shutdown_signal: AbortSignal): Promise<RegisteredWorker | undefined> {
    const budget = new OperationBudget(this.clock, shutdown_signal);
    const reply = await this.api.registerWorker(
      {
        worker_id: this.settings.worker_id,
        capabilities: this.registry.capabilities()
      },
      budget
    );
    if (shutdown_signal.aborted) {
      return undefined;
    }
    if (reply.status !== 200 || reply.value === undefined) {
      throw new WorkerProtocolError('Worker registration returned HTTP ' + reply.status);
    }
    const subscriptions = this.registry.resolveWorkerSubscriptions(reply.value);
    WorkerConfig.validateExecutionSlots(this.settings, subscriptions.length);
    return { tenant_id: reply.value.tenant_id, subscriptions };
  }

  private async consumeTaskNotifications(
    registration: RegisteredWorker,
    intake_signal: AbortSignal,
    pools: SubscriptionPools
  ): Promise<void> {
    while (!intake_signal.aborted) {
      await this.monitorBrokerSession(registration, intake_signal, pools);
      if (!intake_signal.aborted) {
        this.diagnostics.warn('worker subscription interrupted', 'AMQP subscriptions unavailable');
        await this.clock.pause(BROKER_RECONNECT_DELAY_MS, intake_signal);
      }
    }
  }

  private async monitorBrokerSession(
    registration: RegisteredWorker,
    intake_signal: AbortSignal,
    pools: SubscriptionPools
  ): Promise<void> {
    let session: BrokerSession | undefined;
    try {
      session = await this.broker.open({
        ...registration,
        intake_signal,
        // Claimed deliveries stay unacknowledged, so credit matches the subscription's slots.
        prefetch: this.settings.concurrency_per_subscription,
        shutdown_drain_ms: this.settings.shutdown_drain_ms,
        on_delivery: delivery => pools.offer(delivery)
      });
      this.diagnostics.event('worker subscriptions opened');
      await WorkflowWorker.awaitSessionEnd(AbortSignal.any([intake_signal, session.session_signal]));
    } catch {
      // All subscriptions are rebuilt together after bounded broker failures.
    } finally {
      if (session !== undefined) {
        await this.endBrokerSession(session, intake_signal, pools);
      }
      // A failed open closes its own session and can leave deliveries in the pools.
      pools.discardClosed();
    }
  }

  private async endBrokerSession(
    session: BrokerSession,
    intake_signal: AbortSignal,
    pools: SubscriptionPools
  ): Promise<void> {
    if (intake_signal.aborted) {
      await session.stopConsumers(Math.min(CONSUMER_CANCEL_TIMEOUT_MS, this.settings.shutdown_drain_ms));
      // Claimed assignments settle on this session. The drain period bounds the wait.
      await pools.drain();
    }
    await session.close(SESSION_CLOSE_TIMEOUT_MS);
  }

  private async processTaskDelivery(delivery: WorkerDelivery, context: DeliveryContext): Promise<void> {
    const notification = this.decodeTaskDelivery(delivery, context.tenant_id);
    if (notification === undefined) {
      return;
    }
    if (!this.isDeliveryActive(delivery, context.intake_signal)) {
      delivery.returnUnclaimed();
      return;
    }

    const claim = this.prepareDeliveryClaim(notification);
    // A sent claim can outlive its broker session. Settlement stays on its delivery.
    const budget = new OperationBudget(this.clock, context.intake_signal, CLAIM_TIMEOUT_MS);
    let reply: WorkerReply<Assignment>;
    try {
      reply = await this.api.claimAssignment(claim, budget);
    } catch (error) {
      delivery.returnUnclaimed();
      throw error;
    } finally {
      budget.close();
    }
    await this.handleClaimOutcome(delivery, notification, reply, context);
  }

  private decodeTaskDelivery(delivery: WorkerDelivery, tenant_id: string): TaskDispatch | undefined {
    try {
      return WorkerNotification.decode(delivery, tenant_id);
    } catch {
      this.diagnostics.warn('worker delivery quarantined', 'invalid dispatch notification');
      this.settleBrokerDelivery(() => delivery.reject(false));
      return undefined;
    }
  }

  private isDeliveryActive(delivery: WorkerDelivery, intake_signal: AbortSignal): boolean {
    return !intake_signal.aborted && !delivery.session_signal.aborted;
  }

  private prepareDeliveryClaim(notification: TaskDispatch): ClaimRequest {
    return {
      worker_id: this.settings.worker_id,
      request_id: OperationId.generate(),
      task_id: notification.task_id,
      definition_version_id: notification.definition_version_id,
      dispatch_id: notification.dispatch_id
    };
  }

  private async handleClaimOutcome(
    delivery: WorkerDelivery,
    notification: TaskDispatch,
    reply: WorkerReply<Assignment>,
    context: DeliveryContext
  ): Promise<void> {
    if (reply.status === 200 && reply.value !== undefined) {
      await this.executeAssignment(delivery, notification, reply.value, reply.sent_at_ms, context.executor);
      return;
    }
    if (reply.status === 204) {
      this.settleBrokerDelivery(() => delivery.acknowledge(), notification.dispatch_id);
      return;
    }
    if (!this.isDeliveryActive(delivery, context.intake_signal)) {
      // Shutdown or session loss interrupted the claim. If it was committed
      // anyway, the engine recovers it and answers the redelivery as obsolete.
      delivery.returnUnclaimed();
      return;
    }
    this.diagnostics.warn(
      'worker claim deferred',
      'claim was not accepted',
      {
        dispatch_id: notification.dispatch_id,
        task_id: notification.task_id,
        status: reply.status
      }
    );
    this.settleBrokerDelivery(() => delivery.reject(reply.status !== 400), notification.dispatch_id);
  }

  private async executeAssignment(
    delivery: WorkerDelivery,
    notification: TaskDispatch,
    assignment: Assignment,
    sent_at_ms: number,
    executor: AssignmentExecutor
  ): Promise<void> {
    try {
      await executor.execute(this.settings.worker_id, delivery.subscription, assignment, sent_at_ms);
    } finally {
      // The unacknowledged delivery held this slot's credit during execution. The
      // committed claim owns the attempt whatever its outcome, so retries come
      // from the engine and never from broker redelivery.
      this.settleBrokerDelivery(() => delivery.acknowledge(), notification.dispatch_id);
    }
  }

  private settleBrokerDelivery(operation: () => void, dispatch_id?: string): void {
    try {
      operation();
    } catch {
      this.diagnostics.warn(
        'worker delivery settlement interrupted',
        'AMQP settlement failed',
        dispatch_id === undefined ? {} : { dispatch_id }
      );
    }
  }

  private static awaitSessionEnd(session_signal: AbortSignal): Promise<void> {
    if (session_signal.aborted) {
      return Promise.resolve();
    }
    return new Promise(resolve => session_signal.addEventListener('abort', () => resolve(), { once: true }));
  }
}
