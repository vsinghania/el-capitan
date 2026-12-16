import { OperationId } from '../common/operation_id.js';
import { ConfigurationError, WorkflowSdkError } from '../common/errors.js';
import { AssignmentExecutor } from './assignment_executor.js';
import { AssignmentLease } from './assignment_lease.js';
import type { BrokerInterface, BrokerSession, WorkerDelivery, WorkerSubscription } from './broker/broker_interface.js';
import { RabbitBroker } from './broker/rabbit_broker.js';
import { ExecutionPool } from './execution_pool.js';
import type { WorkerOptions } from './types/worker.types.js';
import { WorkerApiClient } from './worker_api_client.js';
import type { Assignment, WorkerApiInterface, WorkerReply } from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerConfig } from './worker_config.js';
import type { WorkerSettings } from './worker_config.js';
import { WorkerDiagnostics } from './worker_diagnostics.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';
import { WorkerNotification } from './worker_notification.js';
import { WorkerRegistry } from './worker_registry.js';
import type { TaskDispatch } from './worker_notification.js';
import type { RegistrationResult } from './worker_registry.js';

const BROKER_RECONNECT_DELAY_MS = 1000;
const CLAIM_TIMEOUT_MS = 15_000;

interface RegisteredWorker {
  readonly tenant_id: string;
  readonly subscriptions: readonly WorkerSubscription[];
}

interface DeliveryContext {
  readonly tenant_id: string;
  readonly intake: AbortSignal;
  readonly executor: AssignmentExecutor;
}

class WorkerRun {
  private readonly stop_intake = new AbortController();
  private readonly stop_assignments = new AbortController();
  private terminal: WorkflowSdkError | undefined;
  readonly intake: AbortSignal;
  readonly lifecycle = this.stop_assignments.signal;

  constructor(shutdown: AbortSignal, private readonly diagnostics: WorkerDiagnostics) {
    this.intake = AbortSignal.any([shutdown, this.stop_intake.signal]);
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
    this.stop_intake.abort();
    this.stop_assignments.abort();
  }

  async drainAssignments(pool: ExecutionPool, drain_ms: number): Promise<void> {
    this.stop_intake.abort();
    this.diagnostics.event('worker intake stopped');
    const timer = setTimeout(() => this.stop_assignments.abort(), drain_ms);
    try {
      await pool.drain();
    } finally {
      clearTimeout(timer);
      this.stop_assignments.abort();
    }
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
    private readonly clock: WorkerClock,
    private readonly diagnostics: WorkerDiagnostics
  ) {}

  static create(options: WorkerOptions): WorkflowWorker {
    const settings = WorkerConfig.fromOptions(options);
    const clock = new WorkerClock();
    const { endpoint, api_key, broker_url } = options;
    const registry = WorkerRegistry.create(settings.worker_id, options.handlers);
    const api = WorkerApiClient.create(endpoint, api_key, clock);
    const broker = RabbitBroker.create(broker_url);
    const diagnostics = new WorkerDiagnostics(settings.worker_id, options.logger);
    return new WorkflowWorker(settings, registry, api, broker, clock, diagnostics);
  }

  /** Stop intake on cancellation and drain already claimed assignments. */
  async run(shutdown: AbortSignal = new AbortController().signal): Promise<void> {
    this.beginRun(shutdown);
    if (shutdown.aborted) {
      return;
    }

    this.diagnostics.event('worker started');
    const registration = await this.registerWorkerCapabilities(shutdown);
    if (registration === undefined) {
      return;
    }
    this.diagnostics.event('worker registered');

    const run = new WorkerRun(shutdown, this.diagnostics);
    const pool = this.createExecutionPool(registration.tenant_id, run);
    try {
      await this.consumeTaskNotifications(registration, run.intake, pool);
    } finally {
      await run.drainAssignments(pool, this.settings.shutdown_drain_ms);
    }
    run.requireSuccessfulRun();
    this.diagnostics.event('worker stopped');
  }

  private beginRun(shutdown: AbortSignal): void {
    if (!(shutdown instanceof AbortSignal)) {
      throw new ConfigurationError('A worker shutdown signal must be an AbortSignal');
    }
    if (this.#started) {
      throw new WorkflowSdkError('The worker has already started');
    }
    this.#started = true;
  }

  private createExecutionPool(tenant_id: string, run: WorkerRun): ExecutionPool {
    const fail = (error: unknown) => run.fail(error);
    const executor = new AssignmentExecutor(
      this.api,
      this.clock,
      this.diagnostics,
      {
        signal: run.lifecycle,
        on_authentication: fail
      }
    );
    const context = { tenant_id, intake: run.intake, executor };
    return new ExecutionPool(
      this.settings.concurrency,
      run.intake,
      delivery => this.processTaskDelivery(delivery, context),
      fail
    );
  }

  private async registerWorkerCapabilities(signal: AbortSignal): Promise<RegisteredWorker | undefined> {
    const request = this.api.prepare(
      'registerWorker',
      {
        worker_id: this.settings.worker_id,
        capabilities: this.registry.capabilities()
      }
    );
    const budget = new WorkerBudget(this.clock, signal);
    const reply = await this.api.send<RegistrationResult>(request, budget);
    if (signal.aborted) {
      return undefined;
    }
    if (reply.status !== 200 || reply.value === undefined) {
      throw new WorkerProtocolError('Worker registration returned HTTP ' + reply.status);
    }
    return {
      tenant_id: reply.value.tenant_id,
      subscriptions: this.registry.resolveWorkerSubscriptions(reply.value)
    };
  }

  private async consumeTaskNotifications(
    registration: RegisteredWorker,
    intake: AbortSignal,
    pool: ExecutionPool
  ): Promise<void> {
    while (!intake.aborted) {
      await this.monitorBrokerSession(registration, intake, pool);
      if (!intake.aborted) {
        this.diagnostics.warn('worker subscription interrupted', 'AMQP subscriptions unavailable');
        await this.clock.pause(BROKER_RECONNECT_DELAY_MS, intake);
      }
    }
  }

  private async monitorBrokerSession(
    registration: RegisteredWorker,
    intake: AbortSignal,
    pool: ExecutionPool
  ): Promise<void> {
    let session: BrokerSession | undefined;
    try {
      session = await this.broker.open({
        ...registration,
        signal: intake,
        prefetch: this.settings.concurrency,
        on_delivery: delivery => pool.offer(delivery)
      });
      this.diagnostics.event('worker subscriptions opened');
      await WorkflowWorker.awaitSessionEnd(AbortSignal.any([intake, session.signal]));
    } catch {
      // All subscriptions are rebuilt together after bounded broker failures.
    } finally {
      if (session !== undefined) {
        await session.close(intake.aborted, this.settings.shutdown_drain_ms);
      }
      // A failed open closes its own session and can leave deliveries in the pool.
      pool.discardClosed();
    }
  }

  private async processTaskDelivery(delivery: WorkerDelivery, context: DeliveryContext): Promise<void> {
    const notification = this.decodeTaskDelivery(delivery, context.tenant_id);
    if (notification === undefined || !this.isDeliveryActive(delivery, context.intake)) {
      return;
    }

    const claim = this.prepareDeliveryClaim(notification);
    if (!this.isDeliveryActive(delivery, context.intake)) {
      return;
    }
    // A sent claim can outlive its broker session. Settlement stays on its delivery.
    const budget = new WorkerBudget(this.clock, context.intake, CLAIM_TIMEOUT_MS);
    let reply: WorkerReply<Assignment>;
    try {
      reply = await this.sendDeliveryClaim(claim, notification, budget);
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

  private isDeliveryActive(delivery: WorkerDelivery, intake: AbortSignal): boolean {
    return !intake.aborted && !delivery.session.aborted;
  }

  private prepareDeliveryClaim(notification: TaskDispatch) {
    return this.api.prepare(
      'claimDispatch',
      {
        worker_id: this.settings.worker_id,
        request_id: OperationId.generate(),
        task_id: notification.task_id,
        definition_version_id: notification.definition_version_id,
        dispatch_id: notification.dispatch_id
      }
    );
  }

  private sendDeliveryClaim(
    claim: ReturnType<WorkerApiInterface['prepare']>,
    notification: TaskDispatch,
    budget: WorkerBudget
  ): Promise<WorkerReply<Assignment>> {
    return this.api.send<Assignment>(
      claim,
      budget,
      assignment => AssignmentLease.validateAssignment(
        assignment,
        notification.task_id,
        notification.definition_version_id
      )
    );
  }

  private async handleClaimOutcome(
    delivery: WorkerDelivery,
    notification: TaskDispatch,
    reply: WorkerReply<Assignment>,
    context: DeliveryContext
  ): Promise<void> {
    if (reply.status === 204 || (reply.status === 200 && reply.value !== undefined)) {
      this.settleBrokerDelivery(() => delivery.acknowledge(), notification.dispatch_id);
      if (reply.value !== undefined) {
        await context.executor.execute(
          this.settings.worker_id,
          delivery.subscription,
          reply.value,
          reply.sent_at_ms
        );
      }
      return;
    }
    if (this.isDeliveryActive(delivery, context.intake)) {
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

  private static awaitSessionEnd(signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      return Promise.resolve();
    }
    return new Promise(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
  }
}
