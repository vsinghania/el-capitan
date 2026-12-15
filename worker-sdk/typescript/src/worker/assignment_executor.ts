import { randomUUID } from 'node:crypto';
import { workerLimits } from '../protocol/worker-contracts.gen.js';
import { WireJson } from '../protocol/wire_json.js';
import type { WorkerSubscription } from './broker/broker_interface.js';
import { AssignmentLease } from './assignment_lease.js';
import { CheckpointManager } from './checkpoint_manager.js';
import type { WorkerTask } from './types/worker.types.js';
import type {
  Assignment, AttemptOwner, CompletionCode, PreparedWorkerRequest, WorkerApiInterface
} from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerDiagnostics } from './worker_diagnostics.js';
import { PermanentTaskError, WorkerAuthenticationError } from './worker_errors.js';
import { WorkerDocuments } from './worker_documents.js';

type HandlerResult =
  | { readonly value: unknown }
  | { readonly failure: CompletionCode }
  | { readonly detached: true };

export class AssignmentExecutor {
  constructor(
    private readonly api: WorkerApiInterface, private readonly clock: WorkerClock,
    private readonly diagnostics: WorkerDiagnostics, private readonly lifecycle: AbortSignal,
    private readonly onAuthentication: (error: WorkerAuthenticationError) => void
  ) {}

  async execute(worker_id: string, subscription: WorkerSubscription, assignment: Assignment, sent_at_ms: number): Promise<void> {
    const lease = new AssignmentLease(this.clock, this.api, assignment, sent_at_ms, this.lifecycle);
    if (!lease.valid()) return;
    const owner = {
      worker_id, task_id: assignment.task_id, attempt_id: assignment.attempt_id, fencing_token: assignment.fencing_token
    };
    const identity = {
      task_id: owner.task_id, attempt_id: owner.attempt_id, correlation_id: assignment.correlation_id
    };
    const checkpoints = new CheckpointManager(this.api, lease, owner, assignment.checkpoint_revision, this.onAuthentication,
      () => this.diagnostics.warn('worker checkpoint uncertain', 'checkpoint revision could not be reconciled', identity), this.clock);
    const task = this.publicTask(assignment, subscription, checkpoints);
    const heartbeat = lease.renew(owner, assignment.heartbeat_interval_ms, this.onAuthentication);
    try {
      const result = await this.awaitHandler(subscription, task, lease);
      const revision = await checkpoints.finish();
      if ('detached' in result) {
        this.diagnostics.warn('worker handler detached', 'worker shutdown interrupted a running handler', identity);
        return;
      }
      if (!lease.valid()) {
        this.diagnostics.warn('worker ownership lost', 'assignment no longer owns execution', identity);
        return;
      }
      await this.commit(owner, result, revision, lease);
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) this.onAuthentication(error);
      else throw error;
    } finally {
      lease.close();
      await heartbeat;
    }
  }

  private publicTask(assignment: Assignment, subscription: WorkerSubscription, checkpoints: CheckpointManager): WorkerTask {
    const {
      lease_remaining_ms, deadline_remaining_ms, heartbeat_interval_ms, checkpoint, ...fields
    } = assignment;
    return Object.freeze({
      ...fields, definition: subscription.definition,
      ...(checkpoint === undefined ? {} : { checkpoint_state: checkpoint }),
      checkpoint: checkpoints.checkpoint.bind(checkpoints)
    });
  }

  private awaitHandler(subscription: WorkerSubscription, task: WorkerTask, lease: AssignmentLease): Promise<HandlerResult> {
    return new Promise(resolve => {
      const done = (result: HandlerResult) => {
        this.lifecycle.removeEventListener('abort', detach);
        resolve(result);
      };
      const detach = () => done({ detached: true });
      if (this.lifecycle.aborted) return detach();
      this.lifecycle.addEventListener('abort', detach, { once: true });
      // Only final worker cancellation can detach a consumer promise. The
      // promise is still observed and the SDK separately closes its resources.
      void this.invokeHandler(subscription, task, lease).then(done, () => {
        // Inspecting a rejection can itself throw, for example with a Proxy.
        done({ failure: 'retryable_failure' });
      });
    });
  }

  private async invokeHandler(subscription: WorkerSubscription, task: WorkerTask, lease: AssignmentLease): Promise<HandlerResult> {
    try {
      if (!lease.valid()) return { failure: 'retryable_failure' };
      return { value: await subscription.handler(task, lease.signal) };
    } catch (error) {
      return { failure: error instanceof PermanentTaskError ? 'permanent_failure' : 'retryable_failure' };
    }
  }

  private async commit(owner: AttemptOwner, result: HandlerResult, revision: bigint | undefined, lease: AssignmentLease): Promise<void> {
    if ('detached' in result) return;
    let outcome: Record<string, unknown>;
    try {
      outcome = 'value' in result ? WireJson.ownFields(result.value) : {};
    } catch {
      outcome = {};
    }
    if (outcome.kind === 'suspension') {
      if (revision === undefined) return;
      const prepared = this.prepareSuspension(owner, revision, outcome);
      if (!lease.valid()) return;
      const budget = new WorkerBudget(this.clock, this.lifecycle, 15_000);
      try {
        const reply = await this.api.send(prepared, budget);
        if (reply.status !== 200) this.unresolved('suspension', owner, reply.status);
      } finally {
        budget.close();
      }
      return;
    }

    let operation: PreparedWorkerRequest;
    let successful = false;
    const failure = 'failure' in result ? result.failure : 'invalid_result';
    try {
      if (outcome.kind !== 'success' || Object.keys(outcome).length !== 2) throw new TypeError();
      WorkerDocuments.validate(outcome.output, workerLimits.MaxResultBytes);
      operation = this.api.prepare('completeAttempt', { ...owner, result: outcome.output });
      successful = true;
    } catch {
      operation = this.api.prepare('completeAttempt', { ...owner, error_code: failure });
    }
    if (!lease.valid()) return;
    const budget = new WorkerBudget(this.clock, this.lifecycle, 15_000);
    try {
      let reply = await this.api.send(operation, budget);
      if (reply.status === 422 && successful && !reply.ambiguous && lease.valid()) {
        const invalid = this.api.prepare('completeAttempt', { ...owner, error_code: 'invalid_result' });
        reply = await this.api.send(invalid, budget);
      }
      if (reply.status !== 204) this.unresolved('completion', owner, reply.status);
    } finally {
      budget.close();
    }
  }

  private prepareSuspension(owner: AttemptOwner, revision: bigint, outcome: Record<string, unknown>): PreparedWorkerRequest {
    const identity = { ...owner, operation_id: randomUUID(), expected_checkpoint_revision: revision };
    try {
      if (Object.keys(outcome).length !== 2) throw new TypeError();
      const fields = WireJson.ownFields(outcome.suspension);
      const allowed = ['checkpoint', 'request', 'resume_input_schema', 'timeout_ms', 'consume_resume_input'];
      if (Object.keys(fields).some(name => !allowed.includes(name))) throw new TypeError();
      WorkerDocuments.validate(fields.checkpoint, 256 << 10);
      WorkerDocuments.validate(fields.request, 64 << 10);
      if (Object.hasOwn(fields, 'resume_input_schema')) WorkerDocuments.validate(fields.resume_input_schema, 64 << 10);
      return this.api.prepare('suspendWorkerAttempt', { ...fields, ...identity });
    } catch {
      return this.api.prepare('suspendWorkerAttempt', { ...identity, checkpoint: null, request: null, invalid_payload: true });
    }
  }

  private unresolved(operation: string, owner: AttemptOwner, status: number): void {
    this.diagnostics.warn('worker ' + operation + ' unresolved', 'durable outcome was not acknowledged', {
      task_id: owner.task_id, attempt_id: owner.attempt_id, status
    });
  }
}
