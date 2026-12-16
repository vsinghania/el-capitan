import { OperationId } from '../common/operation_id.js';
import { workerLimits } from '../protocol/worker-contracts.gen.js';
import { WireJson } from '../protocol/wire_json.js';
import type { WorkerSubscription } from './broker/broker_interface.js';
import { AssignmentLease } from './assignment_lease.js';
import { CheckpointManager } from './checkpoint_manager.js';
import type { CheckpointAssignment } from './checkpoint_manager.js';
import type { WorkerTask } from './types/worker.types.js';
import type {
  Assignment,
  AttemptOwner,
  CompletionCode,
  PreparedWorkerRequest,
  WorkerApiInterface,
  WorkerReply
} from './worker_api_interface.js';
import type { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import { WorkerDiagnostics } from './worker_diagnostics.js';
import { PermanentTaskError, WorkerAuthenticationError } from './worker_errors.js';
import { WorkerDocuments } from './worker_documents.js';

const OUTCOME_TIMEOUT_MS = 15_000;
const MAX_SUSPENSION_DOCUMENT_BYTES = 64 << 10;
const SUSPENSION_FIELDS: readonly string[] = [
  'checkpoint',
  'request',
  'resume_input_schema',
  'timeout_ms',
  'consume_resume_input'
];

type HandlerResult =
  | { readonly kind: 'returned'; readonly value: unknown }
  | { readonly kind: 'failed'; readonly code: CompletionCode }
  | { readonly kind: 'detached' };

interface AssignmentIdentity {
  readonly task_id: string;
  readonly attempt_id: string;
  readonly correlation_id: string;
}

interface PreparedCompletion {
  readonly request: PreparedWorkerRequest;
  readonly reports_success: boolean;
}

interface AssignmentLifecycle {
  readonly execution_signal: AbortSignal;
  readonly on_authentication: (error: WorkerAuthenticationError) => void;
}

export class AssignmentExecutor {
  constructor(
    private readonly api: WorkerApiInterface,
    private readonly clock: Clock,
    private readonly diagnostics: WorkerDiagnostics,
    private readonly lifecycle: AssignmentLifecycle
  ) {}

  async execute(
    worker_id: string,
    subscription: WorkerSubscription,
    assignment: Assignment,
    sent_at_ms: number
  ): Promise<void> {
    const lease = new AssignmentLease(
      this.clock,
      this.api,
      { timing: assignment, sent_at_ms },
      this.lifecycle.execution_signal
    );
    if (!lease.hasValidOwnership()) {
      return;
    }

    const owner = this.createAttemptOwner(worker_id, assignment);
    const identity = {
      task_id: owner.task_id,
      attempt_id: owner.attempt_id,
      correlation_id: assignment.correlation_id
    };
    const checkpoints = this.createCheckpointManager(
      { owner, lease, initial_revision: assignment.checkpoint_revision },
      identity
    );
    const task = this.createPublicTask(assignment, subscription, checkpoints);
    const heartbeat = lease.renewAssignmentLease(
      owner,
      assignment.heartbeat_interval_ms,
      this.lifecycle.on_authentication
    );
    try {
      const result = await this.awaitHandler(subscription, task, lease);
      const revision = await checkpoints.finalizeCheckpointOperations();
      if (result.kind === 'detached') {
        this.diagnostics.warn(
          'worker handler detached',
          'worker shutdown interrupted a running handler',
          identity
        );
        return;
      }
      if (!lease.hasValidOwnership()) {
        this.diagnostics.warn('worker ownership lost', 'assignment no longer owns execution', identity);
        return;
      }
      await this.commitAssignmentOutcome(owner, result, revision, lease);
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) {
        this.lifecycle.on_authentication(error);
      } else {
        throw error;
      }
    } finally {
      lease.close();
      await heartbeat;
    }
  }

  private createAttemptOwner(worker_id: string, assignment: Assignment): AttemptOwner {
    return {
      worker_id,
      task_id: assignment.task_id,
      attempt_id: assignment.attempt_id,
      fencing_token: assignment.fencing_token
    };
  }

  private createCheckpointManager(
    assignment: CheckpointAssignment,
    identity: AssignmentIdentity
  ): CheckpointManager {
    return new CheckpointManager(
      this.api,
      this.clock,
      assignment,
      {
        on_authentication: this.lifecycle.on_authentication,
        on_uncertainty: () => this.diagnostics.warn(
          'worker checkpoint uncertain',
          'checkpoint revision could not be reconciled',
          identity
        )
      }
    );
  }

  private createPublicTask(
    assignment: Assignment,
    subscription: WorkerSubscription,
    checkpoints: CheckpointManager
  ): WorkerTask {
    const {
      lease_remaining_ms,
      deadline_remaining_ms,
      heartbeat_interval_ms,
      checkpoint,
      ...fields
    } = assignment;
    return Object.freeze({
      ...fields,
      definition: subscription.definition,
      ...(checkpoint === undefined ? {} : { checkpoint_state: checkpoint }),
      checkpoint: checkpoints.checkpoint.bind(checkpoints)
    });
  }

  private awaitHandler(
    subscription: WorkerSubscription,
    task: WorkerTask,
    lease: AssignmentLease
  ): Promise<HandlerResult> {
    return new Promise(resolve => {
      const done = (result: HandlerResult) => {
        this.lifecycle.execution_signal.removeEventListener('abort', detach);
        resolve(result);
      };
      const detach = () => done({ kind: 'detached' });
      if (this.lifecycle.execution_signal.aborted) {
        return detach();
      }
      this.lifecycle.execution_signal.addEventListener('abort', detach, { once: true });
      // Only final worker cancellation can detach a consumer promise. The
      // promise is still observed and the SDK separately closes its resources.
      void this.invokeHandler(subscription, task, lease).then(
        done,
        () => {
          // Inspecting a rejection can itself throw, for example with a Proxy.
          done({ kind: 'failed', code: 'retryable_failure' });
        }
      );
    });
  }

  private async invokeHandler(
    subscription: WorkerSubscription,
    task: WorkerTask,
    lease: AssignmentLease
  ): Promise<HandlerResult> {
    try {
      if (!lease.hasValidOwnership()) {
        return { kind: 'failed', code: 'retryable_failure' };
      }
      return { kind: 'returned', value: await subscription.handler(task, lease.signal) };
    } catch (error) {
      const code = error instanceof PermanentTaskError ? 'permanent_failure' : 'retryable_failure';
      return { kind: 'failed', code };
    }
  }

  private async commitAssignmentOutcome(
    owner: AttemptOwner,
    result: Exclude<HandlerResult, { kind: 'detached' }>,
    revision: bigint | undefined,
    lease: AssignmentLease
  ): Promise<void> {
    const outcome = this.readHandlerOutcome(result);
    if (outcome.kind === 'suspension') {
      if (revision !== undefined) {
        await this.commitSuspension(owner, revision, outcome, lease);
      }
      return;
    }

    const failure = result.kind === 'failed' ? result.code : 'invalid_result';
    const completion = this.prepareCompletion(owner, outcome, failure);
    await this.commitCompletion(owner, completion, lease);
  }

  private readHandlerOutcome(result: Exclude<HandlerResult, { kind: 'detached' }>): Record<string, unknown> {
    try {
      return result.kind === 'returned' ? WireJson.ownFields(result.value) : {};
    } catch {
      return {};
    }
  }

  private prepareCompletion(
    owner: AttemptOwner,
    outcome: Record<string, unknown>,
    failure: CompletionCode
  ): PreparedCompletion {
    try {
      if (outcome.kind !== 'success' || Object.keys(outcome).length !== 2) {
        throw new TypeError();
      }
      WorkerDocuments.validate(outcome.output, workerLimits.MaxResultBytes);
      return {
        reports_success: true,
        request: this.api.prepare('completeAttempt', { ...owner, result: outcome.output })
      };
    } catch {
      return {
        reports_success: false,
        request: this.api.prepare('completeAttempt', { ...owner, error_code: failure })
      };
    }
  }

  private async commitCompletion(
    owner: AttemptOwner,
    completion: PreparedCompletion,
    lease: AssignmentLease
  ): Promise<void> {
    if (!lease.hasValidOwnership()) {
      return;
    }
    // A sent completion may reconcile after the original ownership window.
    const budget = new OperationBudget(this.clock, this.lifecycle.execution_signal, OUTCOME_TIMEOUT_MS);
    try {
      let reply = await this.api.send(completion.request, budget);
      if (this.canReportInvalidResult(reply, completion, lease)) {
        const invalid = this.api.prepare('completeAttempt', { ...owner, error_code: 'invalid_result' });
        reply = await this.api.send(invalid, budget);
      }
      if (reply.status !== 204) {
        this.reportUnresolvedOutcome('completion', owner, reply.status);
      }
    } finally {
      budget.close();
    }
  }

  private canReportInvalidResult(
    reply: WorkerReply<unknown>,
    completion: PreparedCompletion,
    lease: AssignmentLease
  ): boolean {
    return reply.status === 422 && completion.reports_success && !reply.ambiguous && lease.hasValidOwnership();
  }

  private async commitSuspension(
    owner: AttemptOwner,
    revision: bigint,
    outcome: Record<string, unknown>,
    lease: AssignmentLease
  ): Promise<void> {
    const prepared = this.prepareSuspension(owner, revision, outcome);
    if (!lease.hasValidOwnership()) {
      return;
    }
    const budget = new OperationBudget(this.clock, this.lifecycle.execution_signal, OUTCOME_TIMEOUT_MS);
    try {
      const reply = await this.api.send(prepared, budget);
      if (reply.status !== 200) {
        this.reportUnresolvedOutcome('suspension', owner, reply.status);
      }
    } finally {
      budget.close();
    }
  }

  private prepareSuspension(
    owner: AttemptOwner,
    revision: bigint,
    outcome: Record<string, unknown>
  ): PreparedWorkerRequest {
    const identity = {
      ...owner,
      operation_id: OperationId.generate(),
      expected_checkpoint_revision: revision
    };
    try {
      const fields = this.validateSuspensionFields(outcome);
      return this.api.prepare('suspendWorkerAttempt', { ...fields, ...identity });
    } catch {
      return this.api.prepare(
        'suspendWorkerAttempt',
        {
          ...identity,
          checkpoint: null,
          request: null,
          invalid_payload: true
        }
      );
    }
  }

  private validateSuspensionFields(outcome: Record<string, unknown>): Record<string, unknown> {
    if (Object.keys(outcome).length !== 2) {
      throw new TypeError();
    }
    const fields = WireJson.ownFields(outcome.suspension);
    for (const name of Object.keys(fields)) {
      if (!SUSPENSION_FIELDS.includes(name)) {
        throw new TypeError();
      }
    }
    WorkerDocuments.validateCheckpointState(fields.checkpoint);
    WorkerDocuments.validate(fields.request, MAX_SUSPENSION_DOCUMENT_BYTES);
    if (Object.hasOwn(fields, 'resume_input_schema')) {
      WorkerDocuments.validate(fields.resume_input_schema, MAX_SUSPENSION_DOCUMENT_BYTES);
    }
    return fields;
  }

  private reportUnresolvedOutcome(operation: string, owner: AttemptOwner, status: number): void {
    this.diagnostics.warn(
      'worker ' + operation + ' unresolved',
      'durable outcome was not acknowledged',
      {
        task_id: owner.task_id,
        attempt_id: owner.attempt_id,
        status
      }
    );
  }
}
