import { randomUUID } from 'node:crypto';
import { ConfigurationError, WorkflowSdkError } from '../common/errors.js';
import { AssignmentExecutor } from './assignment_executor.js';
import { AssignmentLease } from './assignment_lease.js';
import type { BrokerInterface, BrokerSession, WorkerDelivery, WorkerSubscription } from './broker/broker_interface.js';
import { RabbitBroker } from './broker/rabbit_broker.js';
import { ExecutionPool } from './execution_pool.js';
import type { WorkerOptions } from './types/worker.types.js';
import { WorkerApiClient } from './worker_api_client.js';
import type { Assignment, WorkerApiInterface } from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerDiagnostics } from './worker_diagnostics.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';
import { WorkerNotification } from './worker_notification.js';
import { WorkerRegistry } from './worker_registry.js';
import type { RegistrationResult } from './worker_registry.js';

interface WorkerSettings {
  readonly worker_id: string;
  readonly concurrency: number;
  readonly shutdown_drain_ms: number;
}

/** One tenant's exact capabilities and worker lifecycle. A worker runs once. */
export class WorkflowWorker {
  #started = false;

  private constructor(
    private readonly settings: WorkerSettings, private readonly registry: WorkerRegistry,
    private readonly api: WorkerApiInterface, private readonly broker: BrokerInterface,
    private readonly clock: WorkerClock, private readonly diagnostics: WorkerDiagnostics
  ) {}

  static create(options: WorkerOptions): WorkflowWorker {
    if (options === null || typeof options !== 'object') throw new ConfigurationError('Worker options are required');
    const concurrency = options.concurrency === undefined ? 1 : options.concurrency;
    const shutdown_drain_ms = options.shutdown_drain_ms === undefined ? 5000 : options.shutdown_drain_ms;
    if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > 64 ||
        !Number.isInteger(shutdown_drain_ms) || shutdown_drain_ms < 1 || shutdown_drain_ms > 300_000 ||
        options.logger !== undefined && typeof options.logger?.warn !== 'function') {
      throw new ConfigurationError('Invalid worker concurrency, drain interval, or logger');
    }
    const clock = new WorkerClock();
    const { worker_id, endpoint, api_key, broker_url } = options;
    return new WorkflowWorker(
      { worker_id, concurrency, shutdown_drain_ms }, WorkerRegistry.create(worker_id, options.handlers),
      WorkerApiClient.create(endpoint, api_key, clock), RabbitBroker.create(broker_url),
      clock, new WorkerDiagnostics(worker_id, options.logger)
    );
  }

  /** Stop intake on cancellation and drain already claimed assignments. */
  async run(shutdown: AbortSignal = new AbortController().signal): Promise<void> {
    if (!(shutdown instanceof AbortSignal)) throw new ConfigurationError('A worker shutdown signal must be an AbortSignal');
    if (this.#started) throw new WorkflowSdkError('The worker has already started');
    this.#started = true;
    if (shutdown.aborted) return;

    this.diagnostics.event('worker started');
    const registration = await this.register(shutdown);
    if (registration === undefined) return;
    this.diagnostics.event('worker registered');

    const stop_intake = new AbortController();
    const intake = AbortSignal.any([shutdown, stop_intake.signal]);
    const lifecycle = new AbortController();
    let terminal: WorkflowSdkError | undefined;
    const fail = (cause: unknown) => {
      if (cause instanceof WorkerAuthenticationError) {
        if (!(terminal instanceof WorkerAuthenticationError)) {
          this.diagnostics.warn('worker authentication rejected', 'the engine rejected the worker API key');
        }
        terminal = cause;
      } else {
        terminal ??= new WorkflowSdkError('The worker assignment lifecycle failed');
      }
      stop_intake.abort();
      lifecycle.abort();
    };
    const executor = new AssignmentExecutor(this.api, this.clock, this.diagnostics, lifecycle.signal, fail);
    const pool = new ExecutionPool(this.settings.concurrency, intake,
      delivery => this.process(delivery, registration.tenant_id, intake, executor), fail);
    try {
      await this.consume(registration.tenant_id, registration.subscriptions, intake, pool);
    } finally {
      stop_intake.abort();
      this.diagnostics.event('worker intake stopped');
      const timer = setTimeout(() => lifecycle.abort(), this.settings.shutdown_drain_ms);
      try {
        await pool.drain();
      } finally {
        clearTimeout(timer);
        lifecycle.abort();
      }
    }
    if (terminal !== undefined) throw terminal;
    this.diagnostics.event('worker stopped');
  }

  private async register(signal: AbortSignal): Promise<{
    tenant_id: string; subscriptions: readonly WorkerSubscription[];
  } | undefined> {
    const request = this.api.prepare('registerWorker', {
      worker_id: this.settings.worker_id, capabilities: this.registry.capabilities()
    });
    const budget = new WorkerBudget(this.clock, signal);
    const reply = await this.api.send<RegistrationResult>(request, budget);
    if (signal.aborted) return undefined;
    if (reply.status !== 200 || reply.value === undefined) {
      throw new WorkerProtocolError('Worker registration returned HTTP ' + reply.status);
    }
    return { tenant_id: reply.value.tenant_id, subscriptions: this.registry.resolve(reply.value) };
  }

  private async consume(
    tenant_id: string, subscriptions: readonly WorkerSubscription[], intake: AbortSignal, pool: ExecutionPool
  ): Promise<void> {
    while (!intake.aborted) {
      let session: BrokerSession | undefined;
      try {
        session = await this.broker.open({
          tenant_id, subscriptions, signal: intake, prefetch: this.settings.concurrency,
          onDelivery: delivery => pool.offer(delivery)
        });
        this.diagnostics.event('worker subscriptions opened');
        await WorkflowWorker.awaitSessionEnd(AbortSignal.any([intake, session.signal]));
      } catch {
        // All subscriptions are rebuilt together after bounded broker failures.
      } finally {
        if (session !== undefined) await session.close(intake.aborted, this.settings.shutdown_drain_ms);
        pool.discardClosed();
      }
      if (!intake.aborted) {
        this.diagnostics.warn('worker subscription interrupted', 'AMQP subscriptions unavailable');
        await this.clock.pause(1000, intake);
      }
    }
  }

  private async process(
    delivery: WorkerDelivery, tenant_id: string, intake: AbortSignal, executor: AssignmentExecutor
  ): Promise<void> {
    let notification;
    try {
      notification = WorkerNotification.decode(delivery, tenant_id);
    } catch {
      this.diagnostics.warn('worker delivery quarantined', 'invalid dispatch notification');
      this.settle(() => delivery.reject(false));
      return;
    }

    if (intake.aborted || delivery.session.aborted) return;
    const claim = this.api.prepare('claimDispatch', {
      worker_id: this.settings.worker_id, request_id: randomUUID(), task_id: notification.task_id,
      definition_version_id: notification.definition_version_id, dispatch_id: notification.dispatch_id
    });
    // Once the claim is sent, its HTTP identity can survive the broker
    // session. Settlement remains bound to the original delivery.
    if (intake.aborted || delivery.session.aborted) return;
    const budget = new WorkerBudget(this.clock, intake, 15_000);
    let reply;
    try {
      reply = await this.api.send<Assignment>(claim, budget, assignment =>
        AssignmentLease.validateAssignment(assignment, notification.task_id, notification.definition_version_id));
    } finally {
      budget.close();
    }
    if (reply.status === 204 || reply.status === 200 && reply.value !== undefined) {
      this.settle(() => delivery.acknowledge(), notification.dispatch_id);
      if (reply.value !== undefined) {
        await executor.execute(this.settings.worker_id, delivery.subscription, reply.value, reply.sent_at_ms);
      }
    } else if (!intake.aborted && !delivery.session.aborted) {
      this.diagnostics.warn('worker claim deferred', 'claim was not accepted', {
        dispatch_id: notification.dispatch_id, task_id: notification.task_id, status: reply.status
      });
      this.settle(() => delivery.reject(reply.status !== 400), notification.dispatch_id);
    }
  }

  private settle(operation: () => void, dispatch_id?: string): void {
    try {
      operation();
    } catch {
      this.diagnostics.warn('worker delivery settlement interrupted', 'AMQP settlement failed',
        dispatch_id === undefined ? {} : { dispatch_id });
    }
  }

  private static awaitSessionEnd(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return Promise.resolve();
    return new Promise(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
  }
}
